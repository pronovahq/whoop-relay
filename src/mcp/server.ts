import { McpServer, inputRequired, acceptedContent } from "@modelcontextprotocol/server";
import { z } from "zod";
import type { OAuthHelpers } from "@cloudflare/workers-oauth-provider";
import type { Env, SessionProps } from "../types";
import { whoop } from "../whoop/client";
import { upsertRecovery, upsertCycle, upsertSleep, upsertWorkout } from "../db/upserts";
import { drawBudget, getToken } from "../consumer";
import { offboardUser, type OffboardResult, type UpstreamRevocationOutcome } from "../offboard";
import { registerDashboard } from "./dashboard";

// D1-first is the payoff of the whole pipeline: trend questions become SQL
// instead of N paginated WHOOP calls, and answers cost zero API quota.
// Only sync_now touches the live API, through the interactive budget lane.

type Row = Record<string, unknown>;

const READ_ONLY_LOCAL = {
  readOnlyHint: true,
  destructiveHint: false,
  idempotentHint: true,
  openWorldHint: false
} as const;

const MAX_PAGED_LIMIT = 100;
const DEFAULT_PAGED_LIMIT = 50;
const DEFAULT_SUMMARY_LIMIT = 100;
const MAX_PAGED_TEXT_BYTES = 24_000;

const TREND_METRICS = ["hrv", "rhr", "recovery_score", "sleep_performance", "strain"] as const;
type TrendMetric = (typeof TREND_METRICS)[number];
const trendMetricEnum = z.enum(TREND_METRICS);

const textEncoder = new TextEncoder();
const utf8Bytes = (s: string) => textEncoder.encode(s).byteLength;

function json(data: unknown) {
  return { content: [{ type: "text" as const, text: JSON.stringify(data, null, 2) }] };
}

function compactJson(data: unknown) {
  return { content: [{ type: "text" as const, text: JSON.stringify(data) }] };
}

function errorJson(data: unknown) {
  return { isError: true, content: [{ type: "text" as const, text: JSON.stringify(data, null, 2) }] };
}

function defaultRange(): { start: string; end: string } {
  const end = new Date();
  const start = new Date(end.getTime() - 7 * 86_400_000);
  return { start: start.toISOString().slice(0, 10), end: end.toISOString().slice(0, 10) };
}

const rangeSchema = z.object({
  start: z.string().optional().describe("Start date, YYYY-MM-DD (inclusive). Default: 7 days ago."),
  end: z.string().optional().describe("End date, YYYY-MM-DD (inclusive). Default: today.")
});

const pagedRangeSchema = rangeSchema.extend({
  limit: z
    .number()
    .int()
    .min(1)
    .max(MAX_PAGED_LIMIT)
    .optional()
    .describe("Opt-in page size (1-100); enables bounded paging."),
  cursor: z
    .string()
    .optional()
    .describe("Next-page cursor from pagination.next_cursor. Reuse the same explicit start, end, and filters when continuing."),
  detail: z
    .enum(["full", "summary"])
    .optional()
    .describe("Opt-in projection ('summary' or 'full'); enables bounded paging.")
});

interface RangeCursor {
  v: 1;
  s: string;
  id: string | number;
}

function encodeCursor(c: RangeCursor): string {
  const bytes = textEncoder.encode(JSON.stringify(c));
  let bin = "";
  for (const b of bytes) bin += String.fromCharCode(b);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function decodeCursor(raw: string, idType: "string" | "number"): RangeCursor | null {
  if (!raw) return null;
  try {
    const pad = raw.length % 4 === 0 ? "" : "=".repeat(4 - (raw.length % 4));
    const bin = atob(raw.replace(/-/g, "+").replace(/_/g, "/") + pad);
    const bytes = Uint8Array.from(bin, (ch) => ch.charCodeAt(0));
    const parsed = JSON.parse(new TextDecoder().decode(bytes)) as Partial<RangeCursor>;
    if (parsed?.v !== 1 || typeof parsed.s !== "string") return null;
    if (idType === "number") {
      if (typeof parsed.id !== "number" || !Number.isInteger(parsed.id)) return null;
      return { v: 1, s: parsed.s, id: parsed.id };
    }
    if (typeof parsed.id !== "string") return null;
    return { v: 1, s: parsed.s, id: parsed.id };
  } catch {
    return null;
  }
}

interface PagedRowMeta {
  sort: string;
  id: string | number;
  day: string;
}

const stripPagedMeta = ({ __sort: _s, __id: _i, __day: _d, ...rest }: Row): Row => rest;

function cursorCondition(sortExpr: string, idCol: string, cursor: RangeCursor | null): string {
  return cursor ? `AND (${sortExpr} < ? OR (${sortExpr} = ? AND ${idCol} < ?))` : "";
}

function computeCoveredDates(days: Iterable<string | null | undefined>): { earliest: string; latest: string } | null {
  let earliest: string | null = null;
  let latest: string | null = null;
  for (const d of days) {
    if (!d) continue;
    if (earliest === null || d < earliest) earliest = d;
    if (latest === null || d > latest) latest = d;
  }
  return earliest !== null && latest !== null ? { earliest, latest } : null;
}

const RECOVERY_SORT_EXPR = `COALESCE(s."end", r.updated_at)`;
const RECOVERY_FULL_COLS = `r.score, r.hrv_rmssd_ms, r.resting_heart_rate, r.spo2_pct, r.skin_temp_c,
                    r.score_state, r.cycle_id, s.start AS sleep_start, s."end" AS sleep_end`;
const RECOVERY_SUMMARY_COLS = `r.score, r.hrv_rmssd_ms, r.resting_heart_rate, s."end" AS sleep_end`;
const RECOVERY_FROM_WHERE = `FROM recoveries r LEFT JOIN sleeps s ON s.id = r.sleep_id
             WHERE r.user_id = ? AND r.deleted = 0
               AND date(${RECOVERY_SORT_EXPR}) BETWEEN date(?) AND date(?)`;

const SLEEP_SORT_EXPR = `COALESCE(start, '')`;
const SLEEP_FULL_COLS = `id, start, "end", nap, performance_pct, respiratory_rate,
                    stage_light_ms, stage_sws_ms, stage_rem_ms, stage_awake_ms, score_state`;
const SLEEP_SUMMARY_COLS = `id, start, "end", nap, performance_pct, respiratory_rate`;
const SLEEP_FROM_WHERE = `FROM sleeps
             WHERE user_id = ? AND deleted = 0 AND date("end") BETWEEN date(?) AND date(?)`;

const WORKOUT_SORT_EXPR = `COALESCE(start, '')`;
const WORKOUT_FULL_COLS = `id, start, "end", sport_name, strain, kilojoule, avg_heart_rate, max_heart_rate,
                    zone_zero_ms, zone_one_ms, zone_two_ms, zone_three_ms, zone_four_ms, zone_five_ms`;
const WORKOUT_SUMMARY_COLS = `id, start, "end", sport_name, strain, kilojoule, avg_heart_rate`;
const WORKOUT_FROM_WHERE = `FROM workouts
             WHERE user_id = ? AND deleted = 0 AND date(start) BETWEEN date(?) AND date(?)
               AND (? IS NULL OR lower(sport_name) = lower(?))`;

const STRAIN_SORT_EXPR = `COALESCE(start, '')`;
const STRAIN_FULL_COLS = `id, start, "end", strain, kilojoule, avg_heart_rate, max_heart_rate, score_state, updated_at`;
const STRAIN_SUMMARY_COLS = `id, start, "end", strain, kilojoule, avg_heart_rate`;
const STRAIN_FROM_WHERE = `FROM cycles
             WHERE user_id = ? AND deleted = 0 AND date(start) BETWEEN date(?) AND date(?)`;

function buildBoundedPage(opts: {
  start: string;
  end: string;
  listKey: string;
  detail: "full" | "summary";
  limit: number;
  totalInRange: number;
  candidates: Row[];
  extractMeta: (row: Row) => PagedRowMeta;
  stripMeta: (row: Row) => Row;
}) {
  const hasExtraRow = opts.candidates.length > opts.limit;
  const pool = hasExtraRow ? opts.candidates.slice(0, opts.limit) : opts.candidates;

  // Reserve space for pagination metadata including worst-case cursor + dates.
  const skeleton = {
    start: opts.start,
    end: opts.end,
    [opts.listKey]: [] as Row[],
    detail: opts.detail,
    pagination: {
      limit: opts.limit,
      returned: opts.limit,
      total_in_range: opts.totalInRange,
      has_more: true,
      next_cursor: "x".repeat(160),
      bounded_by_size: true,
      covered_dates: { earliest: "0000-00-00", latest: "0000-00-00" }
    }
  };
  let usedBytes = utf8Bytes(JSON.stringify(skeleton));

  const kept: Row[] = [];
  const keptMeta: PagedRowMeta[] = [];
  let boundedBySize = false;

  for (const rawRow of pool) {
    const clean = opts.stripMeta(rawRow);
    const itemBytes = utf8Bytes(JSON.stringify(clean)) + (kept.length > 0 ? 1 : 0);
    // Always keep at least one row so keyset pagination guarantees forward progress.
    if (kept.length > 0 && usedBytes + itemBytes > MAX_PAGED_TEXT_BYTES) {
      boundedBySize = true;
      break;
    }
    usedBytes += itemBytes;
    kept.push(clean);
    keptMeta.push(opts.extractMeta(rawRow));
  }

  const hasMore = hasExtraRow || boundedBySize;
  const lastMeta = keptMeta.length > 0 ? keptMeta[keptMeta.length - 1]! : null;
  const nextCursor = hasMore && lastMeta ? encodeCursor({ v: 1, s: lastMeta.sort, id: lastMeta.id }) : null;
  const coveredDates = computeCoveredDates(keptMeta.map((m) => m.day));

  return compactJson({
    start: opts.start,
    end: opts.end,
    [opts.listKey]: kept,
    detail: opts.detail,
    pagination: {
      limit: opts.limit,
      returned: kept.length,
      total_in_range: opts.totalInRange,
      has_more: hasMore,
      next_cursor: nextCursor,
      bounded_by_size: boundedBySize,
      covered_dates: coveredDates
    }
  });
}

function summarizeTrendSeries(series: { day: string; value: number }[]) {
  const avg = (xs: number[]) => (xs.length ? xs.reduce((a, b) => a + b, 0) / xs.length : null);
  const values = series.map((r) => r.value);
  const half = Math.floor(values.length / 2);
  const firstHalf = avg(values.slice(0, half));
  const secondHalf = avg(values.slice(half));
  return {
    days_with_data: series.length,
    average: avg(values),
    first_half_avg: firstHalf,
    second_half_avg: secondHalf,
    delta: firstHalf != null && secondHalf != null ? secondHalf - firstHalf : null
  };
}

function revocationReasonText(outcome: UpstreamRevocationOutcome): string {
  switch (outcome.reason) {
    case "rate_budget_exhausted":
      return "the shared WHOOP API rate budget was exhausted";
    case "rate_budget_failed":
      return "checking the shared WHOOP API rate budget failed";
    case "no_stored_token":
      return "no stored WHOOP access token was found";
    case "token_revoked":
      return "the stored WHOOP token was already rejected during refresh";
    case "token_fetch_failed":
      return "loading or refreshing the stored WHOOP token failed";
    case "upstream_accepted":
      return `WHOOP accepted the revocation request (HTTP ${outcome.http_status ?? 202}) without confirming completion`;
    case "upstream_not_found":
      return "WHOOP returned HTTP 404";
    case "token_rejected":
      return `WHOOP rejected the token (HTTP ${outcome.http_status ?? "401/403"})`;
    case "upstream_rate_limited":
      return "WHOOP returned HTTP 429 rate limit";
    case "upstream_error":
      return `WHOOP returned HTTP ${outcome.http_status ?? "error"}`;
    case "request_failed":
      return "the upstream revocation request failed";
    case "skipped":
      return "upstream revocation was skipped";
    default:
      return "upstream status could not be verified";
  }
}

function formatDisconnectMessage(result: OffboardResult): string {
  const grantsNote = result.mcpGrantsRevoked ? " This connector's authorization was revoked too." : "";
  if (result.upstreamRevocation.status === "confirmed") {
    return (
      `All stored WHOOP data deleted, local tokens cleared, and upstream WHOOP access revocation confirmed.${grantsNote} ` +
      `Remove this connector from your client if needed, and reconnect any time to start over.`
    );
  }
  const detail = revocationReasonText(result.upstreamRevocation);
  if (result.upstreamRevocation.status === "not_attempted") {
    return (
      `All stored WHOOP data deleted and local tokens cleared.${grantsNote} ` +
      `Upstream WHOOP access revocation was not attempted (${detail}). ` +
      `Check connected apps in the WHOOP app and revoke "WHOOP Relay" manually if it is still listed.`
    );
  }
  return (
    `All stored WHOOP data deleted and local tokens cleared.${grantsNote} ` +
    `Upstream WHOOP access revocation was attempted but could not be confirmed (${detail}). ` +
    `Check connected apps in the WHOOP app and revoke "WHOOP Relay" manually if it is still listed.`
  );
}

const DISCONNECT_PHRASE = "DELETE MY WHOOP DATA";

export function buildServer(env: Env, props: SessionProps, origin: string, oauth?: OAuthHelpers): McpServer {
  const server = new McpServer(
    { name: "whoop-relay", version: "0.1.0" },
    {
      // 2026-07-28 list caching: the tool list is static and identical for
      // every user — cache it aggressively, publicly, in deterministic order.
      // Resources too: the only resource is the dashboard UI template, which
      // carries zero user data (per-user data arrives via tool results).
      cacheHints: {
        "tools/list": { ttlMs: 3_600_000, cacheScope: "public" },
        "resources/list": { ttlMs: 3_600_000, cacheScope: "public" },
        "resources/read": { ttlMs: 3_600_000, cacheScope: "public" }
      }
    }
  );

  const uid = props.whoopUserId;
  const db = env.DB;

  // show_dashboard tool + ui:// resource (MCP Apps, SEP-1865)
  registerDashboard(server, env, uid, origin);

  server.registerTool(
    "get_recovery",
    {
      title: "Get recovery scores",
      description:
        "Daily recovery scores (0-100), HRV, resting heart rate, SpO2 and skin temperature for a date range. Served from the local datastore, updated within seconds of WHOOP processing each night's sleep. Supports optional limit, cursor, and detail='summary' for bounded paging.",
      inputSchema: pagedRangeSchema,
      annotations: READ_ONLY_LOCAL
    },
    async (args) => {
      const { start, end } = { ...defaultRange(), ...args };
      const optIn = args.limit !== undefined || args.cursor !== undefined || args.detail !== undefined;
      if (!optIn) {
        const rows = await db
          .prepare(
            `SELECT ${RECOVERY_FULL_COLS}
             ${RECOVERY_FROM_WHERE}
             ORDER BY ${RECOVERY_SORT_EXPR} DESC`
          )
          .bind(uid, start, end)
          .all<Row>();
        return json({ start, end, recoveries: rows.results });
      }

      const detail = args.detail ?? "full";
      const limit = args.limit ?? (detail === "summary" ? DEFAULT_SUMMARY_LIMIT : DEFAULT_PAGED_LIMIT);
      const cursor = args.cursor !== undefined ? decodeCursor(args.cursor, "string") : null;
      if (args.cursor !== undefined && !cursor) {
        return errorJson({ error: "invalid_cursor", message: "Invalid continuation cursor for get_recovery." });
      }

      const cols = detail === "summary" ? RECOVERY_SUMMARY_COLS : RECOVERY_FULL_COLS;
      const cursorClause = cursorCondition(RECOVERY_SORT_EXPR, "r.sleep_id", cursor);
      const pageBindings = cursor ? [uid, start, end, cursor.s, cursor.s, cursor.id, limit + 1] : [uid, start, end, limit + 1];

      const [pageRes, countRes] = await db.batch([
        db
          .prepare(
            `SELECT ${cols}, ${RECOVERY_SORT_EXPR} AS __sort, r.sleep_id AS __id, date(${RECOVERY_SORT_EXPR}) AS __day
             ${RECOVERY_FROM_WHERE}
               ${cursorClause}
             ORDER BY ${RECOVERY_SORT_EXPR} DESC, r.sleep_id DESC
             LIMIT ?`
          )
          .bind(...pageBindings),
        db
          .prepare(`SELECT COUNT(*) AS n ${RECOVERY_FROM_WHERE}`)
          .bind(uid, start, end)
      ]);

      return buildBoundedPage({
        start,
        end,
        listKey: "recoveries",
        detail,
        limit,
        totalInRange: Number((countRes?.results?.[0] as { n?: number } | undefined)?.n ?? 0),
        candidates: (pageRes?.results ?? []) as Row[],
        extractMeta: (row) => ({ sort: String(row.__sort ?? ""), id: String(row.__id ?? ""), day: String(row.__day ?? "") }),
        stripMeta: stripPagedMeta
      });
    }
  );

  server.registerTool(
    "get_sleep",
    {
      title: "Get sleep data",
      description:
        "Sleep sessions with stage breakdown (light/SWS/REM/awake, milliseconds), performance percentage and respiratory rate for a date range. Supports optional limit, cursor, and detail='summary' for bounded paging.",
      inputSchema: pagedRangeSchema,
      annotations: READ_ONLY_LOCAL
    },
    async (args) => {
      const { start, end } = { ...defaultRange(), ...args };
      const optIn = args.limit !== undefined || args.cursor !== undefined || args.detail !== undefined;
      if (!optIn) {
        const rows = await db
          .prepare(
            `SELECT ${SLEEP_FULL_COLS}
             ${SLEEP_FROM_WHERE}
             ORDER BY start DESC`
          )
          .bind(uid, start, end)
          .all<Row>();
        return json({ start, end, sleeps: rows.results });
      }

      const detail = args.detail ?? "full";
      const limit = args.limit ?? (detail === "summary" ? DEFAULT_SUMMARY_LIMIT : DEFAULT_PAGED_LIMIT);
      const cursor = args.cursor !== undefined ? decodeCursor(args.cursor, "string") : null;
      if (args.cursor !== undefined && !cursor) {
        return errorJson({ error: "invalid_cursor", message: "Invalid continuation cursor for get_sleep." });
      }

      const cols = detail === "summary" ? SLEEP_SUMMARY_COLS : SLEEP_FULL_COLS;
      const cursorClause = cursorCondition(SLEEP_SORT_EXPR, "id", cursor);
      const pageBindings = cursor ? [uid, start, end, cursor.s, cursor.s, cursor.id, limit + 1] : [uid, start, end, limit + 1];

      const [pageRes, countRes] = await db.batch([
        db
          .prepare(
            `SELECT ${cols}, ${SLEEP_SORT_EXPR} AS __sort, id AS __id, date("end") AS __day
             ${SLEEP_FROM_WHERE}
               ${cursorClause}
             ORDER BY ${SLEEP_SORT_EXPR} DESC, id DESC
             LIMIT ?`
          )
          .bind(...pageBindings),
        db
          .prepare(`SELECT COUNT(*) AS n ${SLEEP_FROM_WHERE}`)
          .bind(uid, start, end)
      ]);

      return buildBoundedPage({
        start,
        end,
        listKey: "sleeps",
        detail,
        limit,
        totalInRange: Number((countRes?.results?.[0] as { n?: number } | undefined)?.n ?? 0),
        candidates: (pageRes?.results ?? []) as Row[],
        extractMeta: (row) => ({ sort: String(row.__sort ?? ""), id: String(row.__id ?? ""), day: String(row.__day ?? "") }),
        stripMeta: stripPagedMeta
      });
    }
  );

  server.registerTool(
    "get_workouts",
    {
      title: "Get workouts",
      description:
        "Workouts with sport, strain, energy (kJ) and heart-rate zone durations for a date range. Optionally filter by sport name. Supports optional limit, cursor, and detail='summary' for bounded paging.",
      inputSchema: pagedRangeSchema.extend({
        sport: z.string().optional().describe("Filter by sport name (e.g. 'running').")
      }),
      annotations: READ_ONLY_LOCAL
    },
    async (args) => {
      const { start, end } = { ...defaultRange(), ...args };
      const sport = args.sport ?? null;
      const optIn = args.limit !== undefined || args.cursor !== undefined || args.detail !== undefined;
      if (!optIn) {
        const rows = await db
          .prepare(
            `SELECT ${WORKOUT_FULL_COLS}
             ${WORKOUT_FROM_WHERE}
             ORDER BY start DESC`
          )
          .bind(uid, start, end, sport, sport)
          .all<Row>();
        return json({ start, end, workouts: rows.results });
      }

      const detail = args.detail ?? "full";
      const limit = args.limit ?? (detail === "summary" ? DEFAULT_SUMMARY_LIMIT : DEFAULT_PAGED_LIMIT);
      const cursor = args.cursor !== undefined ? decodeCursor(args.cursor, "string") : null;
      if (args.cursor !== undefined && !cursor) {
        return errorJson({ error: "invalid_cursor", message: "Invalid continuation cursor for get_workouts." });
      }

      const cols = detail === "summary" ? WORKOUT_SUMMARY_COLS : WORKOUT_FULL_COLS;
      const cursorClause = cursorCondition(WORKOUT_SORT_EXPR, "id", cursor);
      const pageBindings = cursor
        ? [uid, start, end, sport, sport, cursor.s, cursor.s, cursor.id, limit + 1]
        : [uid, start, end, sport, sport, limit + 1];

      const [pageRes, countRes] = await db.batch([
        db
          .prepare(
            `SELECT ${cols}, ${WORKOUT_SORT_EXPR} AS __sort, id AS __id, date(start) AS __day
             ${WORKOUT_FROM_WHERE}
               ${cursorClause}
             ORDER BY ${WORKOUT_SORT_EXPR} DESC, id DESC
             LIMIT ?`
          )
          .bind(...pageBindings),
        db
          .prepare(`SELECT COUNT(*) AS n ${WORKOUT_FROM_WHERE}`)
          .bind(uid, start, end, sport, sport)
      ]);

      return buildBoundedPage({
        start,
        end,
        listKey: "workouts",
        detail,
        limit,
        totalInRange: Number((countRes?.results?.[0] as { n?: number } | undefined)?.n ?? 0),
        candidates: (pageRes?.results ?? []) as Row[],
        extractMeta: (row) => ({ sort: String(row.__sort ?? ""), id: String(row.__id ?? ""), day: String(row.__day ?? "") }),
        stripMeta: stripPagedMeta
      });
    }
  );

  server.registerTool(
    "get_strain",
    {
      title: "Get day strain",
      description:
        "Daily cycle strain (0-21) and energy expenditure for a date range. Note: WHOOP sends no webhooks for cycles, so strain lags real time — it refreshes when a recovery arrives, on the 6-hour reconciliation, or via sync_now. Treat intraday strain as approximate. Supports optional limit, cursor, and detail='summary' for bounded paging.",
      inputSchema: pagedRangeSchema,
      annotations: READ_ONLY_LOCAL
    },
    async (args) => {
      const { start, end } = { ...defaultRange(), ...args };
      const optIn = args.limit !== undefined || args.cursor !== undefined || args.detail !== undefined;
      if (!optIn) {
        const rows = await db
          .prepare(
            `SELECT ${STRAIN_FULL_COLS}
             ${STRAIN_FROM_WHERE}
             ORDER BY start DESC`
          )
          .bind(uid, start, end)
          .all<Row>();
        return json({ start, end, cycles: rows.results });
      }

      const detail = args.detail ?? "full";
      const limit = args.limit ?? (detail === "summary" ? DEFAULT_SUMMARY_LIMIT : DEFAULT_PAGED_LIMIT);
      const cursor = args.cursor !== undefined ? decodeCursor(args.cursor, "number") : null;
      if (args.cursor !== undefined && !cursor) {
        return errorJson({ error: "invalid_cursor", message: "Invalid continuation cursor for get_strain." });
      }

      const cols = detail === "summary" ? STRAIN_SUMMARY_COLS : STRAIN_FULL_COLS;
      const cursorClause = cursorCondition(STRAIN_SORT_EXPR, "id", cursor);
      const pageBindings = cursor ? [uid, start, end, cursor.s, cursor.s, cursor.id, limit + 1] : [uid, start, end, limit + 1];

      const [pageRes, countRes] = await db.batch([
        db
          .prepare(
            `SELECT ${cols}, ${STRAIN_SORT_EXPR} AS __sort, id AS __id, date(start) AS __day
             ${STRAIN_FROM_WHERE}
               ${cursorClause}
             ORDER BY ${STRAIN_SORT_EXPR} DESC, id DESC
             LIMIT ?`
          )
          .bind(...pageBindings),
        db
          .prepare(`SELECT COUNT(*) AS n ${STRAIN_FROM_WHERE}`)
          .bind(uid, start, end)
      ]);

      return buildBoundedPage({
        start,
        end,
        listKey: "cycles",
        detail,
        limit,
        totalInRange: Number((countRes?.results?.[0] as { n?: number } | undefined)?.n ?? 0),
        candidates: (pageRes?.results ?? []) as Row[],
        extractMeta: (row) => ({ sort: String(row.__sort ?? ""), id: Number(row.__id), day: String(row.__day ?? "") }),
        stripMeta: stripPagedMeta
      });
    }
  );

  server.registerTool(
    "get_profile",
    {
      title: "Get user profile",
      description: "The connected WHOOP user's name, email and body measurements.",
      inputSchema: z.object({}),
      annotations: READ_ONLY_LOCAL
    },
    async () => {
      const user = await db
        .prepare(`SELECT whoop_user_id, name, email, status, connected_at FROM users WHERE whoop_user_id = ?`)
        .bind(uid)
        .first<Row>();
      const body = await db
        .prepare(`SELECT height_m, weight_kg, max_heart_rate FROM body_measurements WHERE user_id = ?`)
        .bind(uid)
        .first<Row>();
      return json({ user, body_measurements: body });
    }
  );

  server.registerTool(
    "daily_report",
    {
      title: "Daily report",
      description:
        "Composed report for one day: recovery, sleep, day strain and workouts. Recovery and sleep are near-real-time; strain refreshes on recovery events, 6-hour reconciliation or sync_now, so intraday strain may lag.",
      inputSchema: z.object({
        date: z.string().optional().describe("The day, YYYY-MM-DD. Default: today (UTC).")
      }),
      annotations: READ_ONLY_LOCAL
    },
    async (args) => {
      const date = args.date ?? new Date().toISOString().slice(0, 10);
      const recovery = await db
        .prepare(
          `SELECT r.score, r.hrv_rmssd_ms, r.resting_heart_rate, r.spo2_pct, r.skin_temp_c, r.score_state
           FROM recoveries r LEFT JOIN sleeps s ON s.id = r.sleep_id
           WHERE r.user_id = ? AND r.deleted = 0 AND date(COALESCE(s."end", r.updated_at)) = date(?)
           ORDER BY r.updated_at DESC LIMIT 1`
        )
        .bind(uid, date)
        .first<Row>();
      const sleep = await db
        .prepare(
          `SELECT start, "end", performance_pct, respiratory_rate,
                  stage_light_ms, stage_sws_ms, stage_rem_ms, stage_awake_ms
           FROM sleeps
           WHERE user_id = ? AND deleted = 0 AND nap = 0 AND date("end") = date(?)
           ORDER BY "end" DESC LIMIT 1`
        )
        .bind(uid, date)
        .first<Row>();
      const cycle = await db
        .prepare(
          `SELECT strain, kilojoule, avg_heart_rate, max_heart_rate, updated_at
           FROM cycles WHERE user_id = ? AND deleted = 0 AND date(start) = date(?)
           ORDER BY start DESC LIMIT 1`
        )
        .bind(uid, date)
        .first<Row>();
      const workouts = await db
        .prepare(
          `SELECT sport_name, start, "end", strain, kilojoule FROM workouts
           WHERE user_id = ? AND deleted = 0 AND date(start) = date(?) ORDER BY start`
        )
        .bind(uid, date)
        .all<Row>();
      return json({
        date,
        recovery,
        sleep,
        strain: cycle,
        workouts: workouts.results,
        note: "Strain data may lag real time; call sync_now for the freshest cycle data."
      });
    }
  );

  server.registerTool(
    "trend",
    {
      title: "Metric trend",
      description:
        "Rolling trend for one metric (`metric`) or multiple metrics (`metrics`) over a window of days: daily values, window averages, and half-window deltas. Computed in SQL from D1 — zero WHOOP API quota.",
      inputSchema: z.object({
        metric: trendMetricEnum
          .optional()
          .describe("Single metric: hrv, rhr, recovery_score, sleep_performance, or strain. Pass metric or metrics."),
        metrics: z
          .array(trendMetricEnum)
          .min(1)
          .max(TREND_METRICS.length)
          .optional()
          .describe("Opt-in 1-5 metrics in one call with per-metric summaries and aligned daily series."),
        window_days: z.number().int().min(3).max(180).default(30),
        include_series: z
          .boolean()
          .optional()
          .describe("With metrics, set false for summaries only (default: true).")
      }),
      annotations: READ_ONLY_LOCAL
    },
    async (args) => {
      if (args.metric && args.metrics) {
        return errorJson({
          error: "invalid_arguments",
          message: "Provide either 'metric' or 'metrics', not both."
        });
      }
      if (!args.metric && !args.metrics) {
        return errorJson({
          error: "invalid_arguments",
          message: "Provide either 'metric' (single metric) or 'metrics' (one or more metrics)."
        });
      }

      const since = new Date(Date.now() - args.window_days * 86_400_000).toISOString();
      const queries: Record<TrendMetric, string> = {
        hrv: `SELECT date(COALESCE(s."end", r.updated_at)) AS day, avg(r.hrv_rmssd_ms) AS value
              FROM recoveries r LEFT JOIN sleeps s ON s.id = r.sleep_id
              WHERE r.user_id = ?1 AND r.deleted = 0 AND r.updated_at >= ?2 GROUP BY day ORDER BY day`,
        rhr: `SELECT date(COALESCE(s."end", r.updated_at)) AS day, avg(r.resting_heart_rate) AS value
              FROM recoveries r LEFT JOIN sleeps s ON s.id = r.sleep_id
              WHERE r.user_id = ?1 AND r.deleted = 0 AND r.updated_at >= ?2 GROUP BY day ORDER BY day`,
        recovery_score: `SELECT date(COALESCE(s."end", r.updated_at)) AS day, avg(r.score) AS value
              FROM recoveries r LEFT JOIN sleeps s ON s.id = r.sleep_id
              WHERE r.user_id = ?1 AND r.deleted = 0 AND r.updated_at >= ?2 GROUP BY day ORDER BY day`,
        sleep_performance: `SELECT date("end") AS day, avg(performance_pct) AS value
              FROM sleeps WHERE user_id = ?1 AND deleted = 0 AND nap = 0 AND "end" >= ?2
              GROUP BY day ORDER BY day`,
        strain: `SELECT date(start) AS day, avg(strain) AS value
              FROM cycles WHERE user_id = ?1 AND deleted = 0 AND start >= ?2 GROUP BY day ORDER BY day`
      };

      if (args.metric) {
        const rows = await db
          .prepare(queries[args.metric])
          .bind(uid, since)
          .all<{ day: string; value: number | null }>();
        const series = rows.results.filter((r): r is { day: string; value: number } => r.value != null);
        const summary = summarizeTrendSeries(series);
        return json({
          metric: args.metric,
          window_days: args.window_days,
          ...summary,
          series
        });
      }

      const metrics: TrendMetric[] = [...new Set(args.metrics!)];
      const batchResults = await db.batch(metrics.map((m) => db.prepare(queries[m]).bind(uid, since)));

      const summaries: Record<string, ReturnType<typeof summarizeTrendSeries>> = {};
      const perMetricMaps: Record<string, Map<string, number>> = {};
      const allDays = new Set<string>();

      metrics.forEach((m, idx) => {
        const rows = (batchResults[idx]?.results ?? []) as unknown as { day: string; value: number | null }[];
        const filtered = rows.filter((r): r is { day: string; value: number } => r.value != null);
        summaries[m] = summarizeTrendSeries(filtered);
        const byDay = new Map<string, number>();
        for (const r of filtered) {
          byDay.set(r.day, r.value);
          allDays.add(r.day);
        }
        perMetricMaps[m] = byDay;
      });

      if (args.include_series === false) {
        return compactJson({
          metrics,
          window_days: args.window_days,
          summaries,
          series_omitted: true
        });
      }

      const sortedDays = [...allDays].sort();
      const series = sortedDays.map((day) => {
        const row: Record<string, string | number | null> = { day };
        for (const m of metrics) row[m] = perMetricMaps[m]!.get(day) ?? null;
        return row;
      });

      return compactJson({
        metrics,
        window_days: args.window_days,
        summaries,
        series
      });
    }
  );

  server.registerTool(
    "sync_now",
    {
      title: "Sync now",
      description:
        "Force a live fetch from the WHOOP API (recovery, cycles, sleep or workouts) and refresh the local datastore. Budget-limited: WHOOP quota is shared across all users of this app. Use only when freshness genuinely matters — the other tools are near-real-time already.",
      inputSchema: z.object({
        resource: z.enum(["recovery", "cycle", "sleep", "workout", "all"]).default("all")
      }),
      annotations: { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true }
    },
    async (args, ctx) => {
      const user = await db.prepare(`SELECT 1 AS x FROM users WHERE whoop_user_id = ?`).bind(uid).first();
      if (!user) {
        return json({
          error: "whoop_disconnected",
          message: "This WHOOP account is not connected (disconnected or never finished onboarding). Re-run the connect flow to resume syncing."
        });
      }

      const wanted = args.resource === "all" ? ["recovery", "cycle", "sleep", "workout"] : [args.resource];
      const calls = wanted.length;

      const budget = await drawBudget(env, calls, "interactive");
      if (!budget.ok) {
        // MRTR (spec 2026-07-28): instead of failing, ask the client whether
        // cached data is acceptable; it retries this call with the answer.
        const proceed = acceptedContent<{ proceed: boolean }>(
          (ctx as { mcpReq?: { inputResponses?: Record<string, unknown> } }).mcpReq?.inputResponses,
          "budget"
        );
        if (proceed?.proceed) {
          return json({
            stale: true,
            message: `WHOOP API budget exhausted (resets in ~${budget.retryAfterSeconds}s). Serving the latest cached data instead — use the read tools (get_recovery, get_strain, ...) as usual.`
          });
        }
        return inputRequired({
          inputRequests: {
            budget: inputRequired.elicit({
              message: `The shared WHOOP API budget is exhausted; it resets in ~${Math.ceil(
                budget.retryAfterSeconds / 60
              )} minutes. Proceed with the latest cached data instead?`,
              requestedSchema: {
                type: "object",
                properties: { proceed: { type: "boolean", description: "true = use cached data now" } },
                required: ["proceed"]
              }
            })
          }
        });
      }

      const tokenRes = await getToken(env, uid);
      if (!tokenRes.ok) {
        return json({
          error: "whoop_token_revoked",
          message: "WHOOP rejected this account's token — the user likely revoked access. Re-connect to resume."
        });
      }
      const token = tokenRes.token;
      const synced: Record<string, number> = {};

      for (const resource of wanted) {
        const params = { limit: 5 };
        if (resource === "recovery") {
          const page = await whoop.recoveries(token, params);
          for (const r of page?.records ?? []) await upsertRecovery(db, uid, r);
          synced.recovery = page?.records.length ?? 0;
        } else if (resource === "cycle") {
          const page = await whoop.cycles(token, params);
          for (const r of page?.records ?? []) await upsertCycle(db, uid, r);
          synced.cycle = page?.records.length ?? 0;
        } else if (resource === "sleep") {
          const page = await whoop.sleeps(token, params);
          for (const r of page?.records ?? []) await upsertSleep(db, uid, r);
          synced.sleep = page?.records.length ?? 0;
        } else {
          const page = await whoop.workouts(token, params);
          for (const r of page?.records ?? []) await upsertWorkout(db, uid, r);
          synced.workout = page?.records.length ?? 0;
        }
      }

      return json({ synced, message: "Datastore refreshed from the live WHOOP API." });
    }
  );

  server.registerTool(
    "disconnect_whoop",
    {
      title: "Disconnect WHOOP and delete my data",
      description:
        "Destructive, irreversible: deletes every stored WHOOP record (recovery, sleep, strain, workouts, body measurements, profile), clears local tokens, revokes connector grants, and attempts to revoke this app's access upstream at WHOOP (reporting whether upstream revocation was confirmed). " +
        "Ask the user for explicit confirmation first, then pass confirm=\"DELETE MY WHOOP DATA\". Reconnecting later starts a fresh 6-month backfill.",
      inputSchema: z.object({
        confirm: z.string().describe('Must be exactly "DELETE MY WHOOP DATA".')
      }),
      annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: true, openWorldHint: true }
    },
    async (args) => {
      if (args.confirm !== DISCONNECT_PHRASE) {
        return json({
          error: "confirmation_required",
          message: `Nothing was deleted. Call again with confirm="${DISCONNECT_PHRASE}" once the user has agreed.`
        });
      }
      const result = await offboardUser(env, uid, { revokeUpstream: true, oauth });
      return json({
        deleted: true,
        local_purge: {
          completed: result.localPurged,
          mcp_grants_revoked: result.mcpGrantsRevoked
        },
        upstream_revocation: result.upstreamRevocation,
        message: formatDisconnectMessage(result)
      });
    }
  );

  return server;
}
