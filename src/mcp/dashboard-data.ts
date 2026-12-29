import { z } from "zod";
import type {
  DashboardCoverage,
  DashboardPayload,
  DashboardPayloadScope,
  DashboardSeriesKey,
  DashboardWorkoutCoverage,
  FreshnessRow,
  PanelId,
  RecoveryDay,
  SleepDay,
  StrainDay,
  WindowStats,
  WorkoutRow
} from "./dashboard-types";
import { DASHBOARD_SERIES_KEYS, PANEL_IDS } from "./dashboard-types";

// All dashboard reads come from D1 (zero WHOOP API quota), one db.batch()
// round trip. Same conventions as the other tools: user_id + deleted = 0 on
// every statement, "end" stays double-quoted, recoveries are dated via
// date(COALESCE(s."end", r.updated_at)).

const MAX_RANGE_DAYS = 366;
const DEFAULT_RANGE_DAYS = 30;

export interface DashboardArgs {
  start?: string;
  end?: string;
  granularity?: "day" | "week";
  panels?: PanelId[];
  payload_scope?: DashboardPayloadScope;
  workouts_limit?: number;
}

const day = (d: Date) => d.toISOString().slice(0, 10);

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

export function requiredSeriesForPanels(panels: readonly PanelId[]): Set<DashboardSeriesKey> {
  const needed = new Set<DashboardSeriesKey>();
  for (const panel of panels) {
    if (panel === "recovery" || panel === "hrv_rhr") {
      needed.add("recovery");
    } else if (panel === "sleep") {
      needed.add("sleep");
    } else if (panel === "strain_vs_recovery") {
      // Strain vs recovery plots day strain against next-morning recovery.
      needed.add("strain");
      needed.add("recovery");
    } else if (panel === "workouts") {
      needed.add("workouts");
    }
    // "stats" reads stats.current/previous, computed via SQL even when series arrays are omitted.
  }
  return needed;
}

export function resolveRange(args: DashboardArgs): { start: string; end: string } {
  const end = args.end ?? day(new Date());
  const start = args.start ?? day(new Date(new Date(`${end}T00:00:00Z`).getTime() - (DEFAULT_RANGE_DAYS - 1) * 86_400_000));
  const clampedStart =
    new Date(`${end}T00:00:00Z`).getTime() - new Date(`${start}T00:00:00Z`).getTime() >
    MAX_RANGE_DAYS * 86_400_000
      ? day(new Date(new Date(`${end}T00:00:00Z`).getTime() - MAX_RANGE_DAYS * 86_400_000))
      : start;
  return { start: clampedStart, end };
}

function prevWindow(start: string, end: string): { start: string; end: string } {
  const s = new Date(`${start}T00:00:00Z`).getTime();
  const e = new Date(`${end}T00:00:00Z`).getTime();
  const len = e - s + 86_400_000;
  return { start: day(new Date(s - len)), end: day(new Date(s - 86_400_000)) };
}

export async function loadDashboardData(
  db: D1Database,
  uid: number,
  args: DashboardArgs
): Promise<Omit<DashboardPayload, "panels">> {
  const { start, end } = resolveRange(args);
  const granularity = args.granularity ?? "day";
  const panels: PanelId[] = args.panels?.length ? args.panels : [...PANEL_IDS];
  const payloadScope: DashboardPayloadScope = args.payload_scope ?? "all";
  const workoutsLimit = args.workouts_limit;
  const optInActive = args.payload_scope !== undefined || workoutsLimit !== undefined;

  const needed =
    payloadScope === "panels"
      ? requiredSeriesForPanels(panels)
      : new Set<DashboardSeriesKey>(DASHBOARD_SERIES_KEYS);
  const needRecovery = needed.has("recovery");
  const needSleep = needed.has("sleep");
  const needStrain = needed.has("strain");
  const needWorkouts = needed.has("workouts");

  // Weekly granularity groups server-side so the UI never aggregates.
  const dayExprRecovery =
    granularity === "week"
      ? `strftime('%Y-W%W', COALESCE(s."end", r.updated_at))`
      : `date(COALESCE(s."end", r.updated_at))`;
  const dayExprSleep = granularity === "week" ? `strftime('%Y-W%W', "end")` : `date("end")`;
  const dayExprCycle = granularity === "week" ? `strftime('%Y-W%W', start)` : `date(start)`;
  const prev = prevWindow(start, end);

  const stmts: D1PreparedStatement[] = [];
  const slots: Record<string, number> = {};
  const add = (name: string, stmt: D1PreparedStatement) => {
    slots[name] = stmts.length;
    stmts.push(stmt);
  };

  if (needRecovery) {
    add(
      "recovery",
      db
        .prepare(
          `SELECT ${dayExprRecovery} AS day, avg(r.score) AS recovery,
                  avg(r.hrv_rmssd_ms) AS hrv, avg(r.resting_heart_rate) AS rhr
           FROM recoveries r LEFT JOIN sleeps s ON s.id = r.sleep_id
           WHERE r.user_id = ?1 AND r.deleted = 0
             AND date(COALESCE(s."end", r.updated_at)) BETWEEN date(?2) AND date(?3)
           GROUP BY day ORDER BY day`
        )
        .bind(uid, start, end)
    );
  } else {
    add(
      "curRec",
      db
        .prepare(
          `SELECT avg(recovery) AS recovery, avg(hrv) AS hrv, avg(rhr) AS rhr
           FROM (
             SELECT ${dayExprRecovery} AS day, avg(r.score) AS recovery,
                    avg(r.hrv_rmssd_ms) AS hrv, avg(r.resting_heart_rate) AS rhr
             FROM recoveries r LEFT JOIN sleeps s ON s.id = r.sleep_id
             WHERE r.user_id = ?1 AND r.deleted = 0
               AND date(COALESCE(s."end", r.updated_at)) BETWEEN date(?2) AND date(?3)
             GROUP BY day
           )`
        )
        .bind(uid, start, end)
    );
  }

  if (needSleep) {
    add(
      "sleep",
      db
        .prepare(
          `SELECT ${dayExprSleep} AS day, avg(performance_pct) AS performance,
                  sum(stage_light_ms) AS light_ms, sum(stage_sws_ms) AS sws_ms,
                  sum(stage_rem_ms) AS rem_ms, sum(stage_awake_ms) AS awake_ms
           FROM sleeps
           WHERE user_id = ?1 AND deleted = 0 AND nap = 0
             AND date("end") BETWEEN date(?2) AND date(?3)
           GROUP BY day ORDER BY day`
        )
        .bind(uid, start, end)
    );
  } else {
    add(
      "curSleep",
      db
        .prepare(
          `SELECT avg(performance) AS sleep_performance
           FROM (
             SELECT ${dayExprSleep} AS day, avg(performance_pct) AS performance
             FROM sleeps
             WHERE user_id = ?1 AND deleted = 0 AND nap = 0
               AND date("end") BETWEEN date(?2) AND date(?3)
             GROUP BY day
           )`
        )
        .bind(uid, start, end)
    );
  }

  if (needStrain) {
    add(
      "strain",
      db
        .prepare(
          `SELECT ${dayExprCycle} AS day, avg(strain) AS strain, sum(kilojoule) AS kilojoule
           FROM cycles
           WHERE user_id = ?1 AND deleted = 0 AND date(start) BETWEEN date(?2) AND date(?3)
           GROUP BY day ORDER BY day`
        )
        .bind(uid, start, end)
    );
  } else {
    add(
      "curStrain",
      db
        .prepare(
          `SELECT avg(strain) AS strain
           FROM (
             SELECT ${dayExprCycle} AS day, avg(strain) AS strain
             FROM cycles
             WHERE user_id = ?1 AND deleted = 0 AND date(start) BETWEEN date(?2) AND date(?3)
             GROUP BY day
           )`
        )
        .bind(uid, start, end)
    );
  }

  if (needWorkouts) {
    const workoutCols = `start, "end", sport_name AS sport, strain, kilojoule, avg_heart_rate AS avg_hr`;
    const workoutFromWhere = `FROM workouts
             WHERE user_id = ?1 AND deleted = 0 AND date(start) BETWEEN date(?2) AND date(?3)`;
    if (workoutsLimit !== undefined) {
      add(
        "workouts",
        db
          .prepare(
            `SELECT ${workoutCols}, date(start) AS __day
             ${workoutFromWhere}
             ORDER BY start DESC, id DESC LIMIT ?4`
          )
          .bind(uid, start, end, workoutsLimit)
      );
      add(
        "workoutsTotal",
        db
          .prepare(`SELECT COUNT(*) AS n ${workoutFromWhere}`)
          .bind(uid, start, end)
      );
    } else {
      add(
        "workouts",
        db
          .prepare(
            `SELECT ${workoutCols}
             ${workoutFromWhere}
             ORDER BY start`
          )
          .bind(uid, start, end)
      );
    }
  }

  add("fresh", db.prepare(`SELECT resource, synced_at FROM sync_state WHERE user_id = ?1`).bind(uid));
  add(
    "prevRec",
    db
      .prepare(
        `SELECT avg(r.score) AS recovery, avg(r.hrv_rmssd_ms) AS hrv, avg(r.resting_heart_rate) AS rhr
         FROM recoveries r LEFT JOIN sleeps s ON s.id = r.sleep_id
         WHERE r.user_id = ?1 AND r.deleted = 0
           AND date(COALESCE(s."end", r.updated_at)) BETWEEN date(?2) AND date(?3)`
      )
      .bind(uid, prev.start, prev.end)
  );
  add(
    "prevSleep",
    db
      .prepare(
        `SELECT avg(performance_pct) AS sleep_performance FROM sleeps
         WHERE user_id = ?1 AND deleted = 0 AND nap = 0 AND date("end") BETWEEN date(?2) AND date(?3)`
      )
      .bind(uid, prev.start, prev.end)
  );
  add(
    "prevStrain",
    db
      .prepare(
        `SELECT avg(strain) AS strain FROM cycles
         WHERE user_id = ?1 AND deleted = 0 AND date(start) BETWEEN date(?2) AND date(?3)`
      )
      .bind(uid, prev.start, prev.end)
  );

  const results = await db.batch(stmts);
  const resAt = (name: string) => results[slots[name]!]?.results ?? [];

  const recovery = needRecovery ? (resAt("recovery") as unknown as RecoveryDay[]) : [];
  const sleep = needSleep ? (resAt("sleep") as unknown as SleepDay[]) : [];
  const strain = needStrain ? (resAt("strain") as unknown as StrainDay[]) : [];
  type BoundedWorkoutRow = WorkoutRow & { __day?: string | null };
  const rawWorkouts = needWorkouts ? (resAt("workouts") as unknown as BoundedWorkoutRow[]) : [];
  const boundedWorkoutDays = workoutsLimit !== undefined ? rawWorkouts.map((w) => w.__day) : [];
  // Keep ascending start order for bounded workouts (fetched newest-first) and strip internal __day.
  const workouts: WorkoutRow[] =
    workoutsLimit !== undefined
      ? [...rawWorkouts].reverse().map(({ __day: _d, ...row }) => row)
      : (rawWorkouts as WorkoutRow[]);
  const freshness = resAt("fresh") as unknown as FreshnessRow[];

  const avg = (xs: (number | null | undefined)[]): number | null => {
    const v = xs.filter((x): x is number => x != null);
    return v.length ? v.reduce((a, b) => a + b, 0) / v.length : null;
  };

  const curRec = needRecovery
    ? {
        recovery: avg(recovery.map((r) => r.recovery)),
        hrv: avg(recovery.map((r) => r.hrv)),
        rhr: avg(recovery.map((r) => r.rhr))
      }
    : ((resAt("curRec")[0] ?? {}) as Partial<WindowStats>);
  const curSleep = needSleep
    ? { sleep_performance: avg(sleep.map((s) => s.performance)) }
    : ((resAt("curSleep")[0] ?? {}) as Partial<WindowStats>);
  const curStrain = needStrain
    ? { strain: avg(strain.map((s) => s.strain)) }
    : ((resAt("curStrain")[0] ?? {}) as Partial<WindowStats>);

  const current: WindowStats = {
    recovery: curRec.recovery ?? null,
    hrv: curRec.hrv ?? null,
    rhr: curRec.rhr ?? null,
    sleep_performance: curSleep.sleep_performance ?? null,
    strain: curStrain.strain ?? null
  };
  const prevRec = (resAt("prevRec")[0] ?? {}) as Partial<WindowStats>;
  const prevSleep = (resAt("prevSleep")[0] ?? {}) as Partial<WindowStats>;
  const prevStrain = (resAt("prevStrain")[0] ?? {}) as Partial<WindowStats>;
  const previous: WindowStats = {
    recovery: prevRec.recovery ?? null,
    hrv: prevRec.hrv ?? null,
    rhr: prevRec.rhr ?? null,
    sleep_performance: prevSleep.sleep_performance ?? null,
    strain: prevStrain.strain ?? null
  };

  const base: Omit<DashboardPayload, "panels"> = {
    range: { start, end, granularity },
    recovery,
    sleep,
    strain,
    workouts,
    stats: { current, previous },
    freshness
  };

  if (optInActive) {
    const includedSeries = DASHBOARD_SERIES_KEYS.filter((k) => needed.has(k));
    const omittedSeries = DASHBOARD_SERIES_KEYS.filter((k) => !needed.has(k));
    let workoutCoverage: DashboardWorkoutCoverage | undefined;
    if (needWorkouts && workoutsLimit !== undefined) {
      const totalInRange = Number((resAt("workoutsTotal")[0] as { n?: number } | undefined)?.n ?? workouts.length);
      const hasMore = totalInRange > workouts.length;
      workoutCoverage = {
        returned: workouts.length,
        total_in_range: totalInRange,
        has_more: hasMore,
        limit: workoutsLimit,
        covered_dates: computeCoveredDates(boundedWorkoutDays),
        continuation: hasMore
          ? `Showing the ${workouts.length} most recent of ${totalInRange} workouts in ${start}..${end}. Call get_workouts with the same explicit start (${start}), end (${end}), filters, limit, and pagination.next_cursor (or narrow the date range) for full workout history.`
          : `All ${totalInRange} workouts in ${start}..${end} are included.`
      };
    }
    const coverage: DashboardCoverage = {
      payload_scope: payloadScope,
      included_series: includedSeries,
      omitted_series: omittedSeries,
      ...(workoutCoverage ? { workouts: workoutCoverage } : {})
    };
    base.coverage = coverage;
  }

  return base;
}

// The v2 SDK validates structuredContent against outputSchema — every metric
// that can be absent in D1 must be nullable here or tool calls fail.
const num = z.number().nullable();
const seriesKeySchema = z.enum(DASHBOARD_SERIES_KEYS);

const workoutCoverageSchema = z.object({
  returned: z.number().int(),
  total_in_range: z.number().int(),
  has_more: z.boolean(),
  limit: z.number().int(),
  covered_dates: z.object({ earliest: z.string(), latest: z.string() }).nullable(),
  continuation: z.string()
});

export const dashboardPayloadSchema = z.object({
  range: z.object({ start: z.string(), end: z.string(), granularity: z.enum(["day", "week"]) }),
  panels: z.array(z.enum(PANEL_IDS)),
  recovery: z.array(z.object({ day: z.string(), recovery: num, hrv: num, rhr: num })),
  sleep: z.array(
    z.object({
      day: z.string(),
      performance: num,
      light_ms: num,
      sws_ms: num,
      rem_ms: num,
      awake_ms: num
    })
  ),
  strain: z.array(z.object({ day: z.string(), strain: num, kilojoule: num })),
  workouts: z.array(
    z.object({
      start: z.string(),
      end: z.string().nullable(),
      sport: z.string().nullable(),
      strain: num,
      kilojoule: num,
      avg_hr: num
    })
  ),
  stats: z.object({
    current: z.object({ recovery: num, hrv: num, rhr: num, sleep_performance: num, strain: num }),
    previous: z.object({ recovery: num, hrv: num, rhr: num, sleep_performance: num, strain: num })
  }),
  freshness: z.array(z.object({ resource: z.string(), synced_at: z.string().nullable() })),
  coverage: z
    .object({
      payload_scope: z.enum(["all", "panels"]),
      included_series: z.array(seriesKeySchema),
      omitted_series: z.array(seriesKeySchema),
      workouts: workoutCoverageSchema.optional()
    })
    .optional()
});

const round = (n: number | null, d = 0): string =>
  n == null ? "n/a" : n.toFixed(d);

// Fallback for hosts that don't render MCP Apps (e.g. terminal clients):
// the text content must stand on its own.
export function summarize(p: DashboardPayload, origin?: string): string {
  const { current, previous } = p.stats;
  const delta = (c: number | null, pv: number | null, d = 0) =>
    c != null && pv != null ? ` (${c - pv >= 0 ? "+" : ""}${(c - pv).toFixed(d)} vs previous window)` : "";
  const lines = [
    `WHOOP dashboard ${p.range.start} → ${p.range.end} (${p.range.granularity} granularity), panels: ${p.panels.join(", ")}.`,
    `Avg recovery ${round(current.recovery)}%${delta(current.recovery, previous.recovery)}; ` +
      `HRV ${round(current.hrv, 1)} ms${delta(current.hrv, previous.hrv, 1)}; ` +
      `RHR ${round(current.rhr)} bpm${delta(current.rhr, previous.rhr)}; ` +
      `sleep performance ${round(current.sleep_performance)}%${delta(current.sleep_performance, previous.sleep_performance)}; ` +
      `day strain ${round(current.strain, 1)}${delta(current.strain, previous.strain, 1)}.`
  ];
  if (p.coverage) {
    const included = new Set(p.coverage.included_series);
    const counts: string[] = [];
    if (included.has("recovery")) counts.push(`${p.recovery.length} recovery ${p.range.granularity === "week" ? "weeks" : "days"}`);
    if (included.has("sleep")) counts.push(`${p.sleep.length} sleep ${p.range.granularity === "week" ? "weeks" : "days"}`);
    if (included.has("strain")) counts.push(`${p.strain.length} strain ${p.range.granularity === "week" ? "weeks" : "days"}`);
    if (included.has("workouts")) {
      const wc = p.coverage.workouts;
      counts.push(wc ? `${wc.returned} of ${wc.total_in_range} workouts` : `${p.workouts.length} workouts`);
    }
    const parts: string[] = [];
    if (counts.length) parts.push(`${counts.join(", ")} loaded`);
    if (p.coverage.omitted_series.length) {
      parts.push(`omitted unselected series: ${p.coverage.omitted_series.join(", ")}`);
    }
    if (parts.length) lines.push(`Payload (${p.coverage.payload_scope}): ${parts.join("; ")}.`);
    if (p.coverage.workouts?.has_more) lines.push(p.coverage.workouts.continuation);
  } else {
    lines.push(`${p.recovery.length} recovery days, ${p.sleep.length} sleep days, ${p.workouts.length} workouts in range.`);
  }
  if (origin) {
    lines.push(
      `Live dashboard in a browser: ${origin}/dashboard — per-user, behind WHOOP login; nothing is published.`
    );
  }
  lines.push(
    "Hosts that support MCP Apps render this as an interactive dashboard; elsewhere, structuredContent carries chart-ready daily series."
  );
  return lines.join("\n");
}
