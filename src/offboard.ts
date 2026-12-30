import type { OAuthHelpers } from "@cloudflare/workers-oauth-provider";
import type { Env } from "./types";
import { whoop, RateLimitedError, UnauthorizedError, WhoopApiError } from "./whoop/client";
import { deleteUserData } from "./db/upserts";

// Offboarding is one path for every trigger — the dashboard button, the MCP
// tool, an allowlist rejection, or WHOOP telling us the token is dead. WHOOP's
// API Terms (§4.2(b), §7.1) forbid keeping copies once access ends, so the
// purge is immediate and total: upstream grant, token DO, every D1 row, and
// the MCP grants that would otherwise keep pointing at a user who is gone.
export interface OffboardOptions {
  // False when WHOOP already rejected the token: there is nothing to revoke.
  revokeUpstream: boolean;
  // Present only on HTTP paths — the provider injects it into env for fetch
  // handlers, not for queue or cron invocations.
  oauth?: OAuthHelpers;
}

export type UpstreamRevocationStatus = "confirmed" | "not_attempted" | "attempted_unconfirmed";

export type UpstreamRevocationReason =
  | "skipped"
  | "no_stored_token"
  | "token_revoked"
  | "token_fetch_failed"
  | "rate_budget_exhausted"
  | "rate_budget_failed"
  | "upstream_accepted"
  | "upstream_not_found"
  | "token_rejected"
  | "upstream_rate_limited"
  | "upstream_error"
  | "request_failed";

export interface UpstreamRevocationOutcome {
  status: UpstreamRevocationStatus;
  reason?: UpstreamRevocationReason;
  http_status?: number;
}

export interface OffboardResult {
  localPurged: true;
  mcpGrantsRevoked: boolean;
  upstreamRevocation: UpstreamRevocationOutcome;
}

export async function offboardUser(
  env: Env,
  whoopUserId: number,
  opts: OffboardOptions
): Promise<OffboardResult> {
  const tokens = env.TOKEN_MANAGER.get(env.TOKEN_MANAGER.idFromName(String(whoopUserId)));
  let upstreamRevocation: UpstreamRevocationOutcome = {
    status: "not_attempted",
    reason: "skipped"
  };

  if (opts.revokeUpstream) {
    let accessToken: string | null = null;
    try {
      const tokenRes = await tokens.getAccessToken();
      if (tokenRes.ok) {
        accessToken = tokenRes.token;
      } else {
        upstreamRevocation = {
          status: "not_attempted",
          reason: tokenRes.reason === "revoked" ? "token_revoked" : "no_stored_token"
        };
      }
    } catch (err) {
      console.warn(`offboard: failed to obtain access token for user ${whoopUserId}`, err);
      upstreamRevocation = { status: "not_attempted", reason: "token_fetch_failed" };
    }

    if (accessToken !== null) {
      try {
        upstreamRevocation = await revokeUpstream(env, accessToken, whoopUserId);
      } catch (err) {
        console.warn(`offboard: rate budget check failed before upstream revoke for user ${whoopUserId}`, err);
        upstreamRevocation = { status: "not_attempted", reason: "rate_budget_failed" };
      }
    }
  }

  await tokens.disconnect();
  await deleteUserData(env.DB, whoopUserId);

  let mcpGrantsRevoked = false;
  if (opts.oauth) {
    await revokeMcpGrants(opts.oauth, whoopUserId);
    mcpGrantsRevoked = true;
  }
  console.log(
    JSON.stringify({
      event: "user_offboarded",
      user_id: whoopUserId,
      upstream_revoke_attempted: upstreamRevocation.status !== "not_attempted",
      upstream_revocation_status: upstreamRevocation.status,
      upstream_revocation_reason: upstreamRevocation.reason ?? null
    })
  );
  return {
    localPurged: true,
    mcpGrantsRevoked,
    upstreamRevocation
  };
}

// Revoking an access token WHOOP just issued (allowlist rejection) uses the
// same call, before any TokenManager exists for the user.
export async function revokeUpstream(
  env: Env,
  accessToken: string,
  whoopUserId: number
): Promise<UpstreamRevocationOutcome> {
  const budget = await env.RATE_BUDGET.get(env.RATE_BUDGET.idFromName("global")).draw(1, "interactive");
  if (!budget.ok) {
    console.warn(`offboard: budget exhausted, skipping upstream revoke for user ${whoopUserId}`);
    return { status: "not_attempted", reason: "rate_budget_exhausted" };
  }
  try {
    const res = await whoop.revokeAccess(accessToken);
    // whoop.revokeAccess returns null on HTTP 404 — do not report 404 as confirmed.
    if (res === null) {
      console.warn(`offboard: upstream revoke returned 404 for user ${whoopUserId}`);
      return { status: "attempted_unconfirmed", reason: "upstream_not_found", http_status: 404 };
    }
    if (res.status === "accepted") {
      console.warn(`offboard: upstream revoke returned 202 accepted for user ${whoopUserId}`);
      return { status: "attempted_unconfirmed", reason: "upstream_accepted", http_status: res.httpStatus };
    }
    return { status: "confirmed" };
  } catch (err) {
    // Upstream failure (including 401/403 token rejection) does not prove the
    // grant was revoked upstream — report unconfirmed and still run local purge.
    console.warn(`offboard: upstream revoke failed for user ${whoopUserId}`, err);
    if (err instanceof UnauthorizedError) {
      return { status: "attempted_unconfirmed", reason: "token_rejected", http_status: err.status };
    }
    if (err instanceof RateLimitedError) {
      return { status: "attempted_unconfirmed", reason: "upstream_rate_limited", http_status: 429 };
    }
    if (err instanceof WhoopApiError) {
      return { status: "attempted_unconfirmed", reason: "upstream_error", http_status: err.status };
    }
    return { status: "attempted_unconfirmed", reason: "request_failed" };
  }
}

async function revokeMcpGrants(oauth: OAuthHelpers, whoopUserId: number): Promise<void> {
  const userId = String(whoopUserId);
  let cursor: string | undefined;
  do {
    const page = await oauth.listUserGrants(userId, cursor ? { cursor } : undefined);
    for (const grant of page.items) await oauth.revokeGrant(grant.id, userId);
    cursor = page.cursor;
  } while (cursor);
}
