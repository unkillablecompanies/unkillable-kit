import { type SQL, sql } from 'drizzle-orm'
import { describe, expect, it } from 'vitest'
import { otelEvents, otelIngestKeys, otelMetrics } from './drizzle-schema'
import {
  createOtelTestDb,
  logsRequest,
  metricsRequest,
  nanos,
  ORG_A,
  ORG_B,
  str,
} from './otel.fixture'
import { parseOtlpMetricsRequest } from './otlp-metrics'
import { parseOtlpLogsRequest } from './otlp-parser'
import {
  createOtelIngestKey,
  insertOtelEvents,
  insertOtelMetrics,
  purgeExpiredMetricLosses,
  purgeExpiredTelemetry,
  purgeExpiredTraces,
  upsertOtelOrgSettings,
} from './repos'
import { runBatch } from './repos/d1-batch'
import { purgeScope, purgeStatement } from './repos/purge'

const NOW = Date.UTC(2026, 11, 10, 10, 0, 0)
const DAY = 86_400_000

async function setup() {
  const d1 = await createOtelTestDb()
  const run = (statement: SQL) => runBatch(d1, [statement])
  const keyIds = new Map<string, string>()
  for (const orgId of [ORG_A, ORG_B]) {
    const { key } = await createOtelIngestKey(d1, { orgId, name: 'k', nowMs: 0 })
    keyIds.set(orgId, key.id)
  }
  const authOf = (orgId: string) => ({ keyId: keyIds.get(orgId) ?? '', orgId })
  return {
    d1,
    run,
    /** Store metric points by id, received (and by default recorded) at the given times. */
    async metrics(orgId: string, receivedAt: Record<string, number>, recordedAt?: number) {
      for (const [id, at] of Object.entries(receivedAt)) {
        const dataPoints = [{ asInt: 1, timeUnixNano: nanos(recordedAt ?? at) }]
        const { metrics } = parseOtlpMetricsRequest(
          metricsRequest([{ name: 'tokens', sum: { dataPoints } }]),
          { orgId, receivedAt: at, captureContent: false },
        )
        const rows = metrics.map((metric) => ({ ...metric, id }))
        expect(await insertOtelMetrics(d1, authOf(orgId), rows)).toBe(1)
      }
    },
    async event(orgId: string, id: string, receivedAt: number) {
      const { events } = parseOtlpLogsRequest(
        logsRequest([{ timeUnixNano: nanos(receivedAt), attributes: [str('event.name', 'tick')] }]),
        { orgId, receivedAt, captureContent: false },
      )
      const rows = events.map((event) => ({ ...event, id }))
      expect(await insertOtelEvents(d1, authOf(orgId), rows)).toBe(1)
    },
    async ids(table: typeof otelEvents | typeof otelMetrics = otelMetrics) {
      const [result] = await run(sql`SELECT id FROM ${table} ORDER BY id`)
      return (result?.results ?? []).map((row) => String(row.id))
    },
  }
}

describe('purgeExpiredTelemetry metricRetentionDays', () => {
  it('changes nothing when omitted', async () => {
    const { d1, metrics, ids } = await setup()
    await metrics(ORG_A, { old: NOW - 90 * DAY - 1, recent: NOW - 90 * DAY })

    expect(await purgeExpiredTelemetry(d1, { nowMs: NOW })).toEqual({
      deletedEvents: 0,
      deletedMetrics: 1,
      hasMore: false,
    })
    await purgeExpiredTelemetry(d1, { nowMs: NOW, metricRetentionDays: undefined })
    expect(await ids()).toEqual(['recent'])
  })

  // Organization A keeps 30 days; Organization B has no settings row, so the default 90.
  it.each([
    { days: 1, a: 1, b: 1 },
    { days: 7, a: 7, b: 7 },
    { days: 30, a: 30, b: 30 },
    { days: 60, a: 30, b: 60 },
    { days: 90, a: 30, b: 90 },
    { days: 3650, a: 30, b: 90 },
  ])('with $days days, expires strictly after $a and $b days', async ({ days, a, b }) => {
    const { d1, metrics, ids } = await setup()
    await upsertOtelOrgSettings(d1, { orgId: ORG_A, retentionDays: 30, nowMs: 0 })
    await metrics(ORG_A, { aBoundary: NOW - a * DAY, aPast: NOW - a * DAY - 1 })
    await metrics(ORG_B, { bBoundary: NOW - b * DAY, bPast: NOW - b * DAY - 1 })

    const input = { nowMs: NOW, metricRetentionDays: days }
    expect((await purgeExpiredTelemetry(d1, { ...input, orgId: ORG_A })).deletedMetrics).toBe(1)
    expect(await ids()).toEqual(['aBoundary', 'bBoundary', 'bPast'])
    expect((await purgeExpiredTelemetry(d1, input)).deletedMetrics).toBe(1)
    expect(await ids()).toEqual(['aBoundary', 'bBoundary'])
  })

  it('leaves an Organization without an ingest key out of the global scope', async () => {
    const { d1, run, metrics, ids } = await setup()
    await metrics(ORG_A, { a1: NOW - 5 * DAY })
    await metrics(ORG_B, { b1: NOW - 5 * DAY })
    await run(sql`DELETE FROM ${otelIngestKeys} WHERE org_id = ${ORG_B}`)

    await purgeExpiredTelemetry(d1, { nowMs: NOW, metricRetentionDays: 1 })
    expect(await ids()).toEqual(['b1'])
  })

  it('rejects any other value before deleting anything', async () => {
    const { d1, metrics, event, ids } = await setup()
    await metrics(ORG_A, { m1: NOW - 91 * DAY })
    await event(ORG_A, 'e1', NOW - 91 * DAY)

    const invalid: unknown[] = [0, -1, 1.5, 3651, Number.NaN, Number.POSITIVE_INFINITY, '7', null]
    for (const days of invalid) {
      const metricRetentionDays = days as number
      await expect(purgeExpiredTelemetry(d1, { nowMs: NOW, metricRetentionDays })).rejects.toThrow(
        'metricRetentionDays must be an integer between 1 and 3650',
      )
    }
    expect(await ids()).toEqual(['m1'])
    expect(await ids(otelEvents)).toEqual(['e1'])
  })

  it('measures age from receipt, never from the recorded time', async () => {
    const { d1, metrics, ids } = await setup()
    await metrics(ORG_A, { late: NOW - 1 }, NOW - 60 * DAY)
    await metrics(ORG_A, { ahead: NOW - 8 * DAY }, NOW)

    await purgeExpiredTelemetry(d1, { nowMs: NOW, metricRetentionDays: 7 })
    expect(await ids()).toEqual(['late'])
  })

  it('progresses past protected points, batch by batch', async () => {
    const { d1, metrics, ids } = await setup()
    await upsertOtelOrgSettings(d1, { orgId: ORG_A, retentionDays: 30, nowMs: 0 })
    const fresh = NOW - 6 * DAY
    const expired = NOW - 8 * DAY
    await metrics(ORG_A, { a1: fresh, a2: fresh, a3: fresh, a4: expired, a5: expired })
    await metrics(ORG_B, { b1: fresh, b2: expired, b3: expired, b4: NOW - 91 * DAY })

    const batches: [number, boolean][] = []
    for (let more = true; more; ) {
      const result = await purgeExpiredTelemetry(d1, {
        nowMs: NOW,
        limit: 2,
        metricRetentionDays: 7,
      })
      batches.push([result.deletedMetrics, result.hasMore])
      more = result.hasMore
    }
    expect(batches).toEqual([
      [2, true],
      [2, true],
      [1, false],
    ])
    expect(await ids()).toEqual(['a1', 'a2', 'a3', 'b1'])
  })

  it('combines with earlyEvents and leaves every other signal alone', async () => {
    const { d1, run, metrics, event, ids } = await setup()
    const at = NOW - 5 * DAY
    await metrics(ORG_A, { m1: at })
    await event(ORG_A, 'named', at)
    await event(ORG_A, 'other', at)
    await run(sql`INSERT INTO otel_spans (id, org_id, trace_id, span_id, start_time_us, end_time_us,
        received_at, kind, status_code, operation_category)
      VALUES ('s1', ${ORG_A}, ${'a'.repeat(32)}, ${'b'.repeat(16)}, 1, 2, ${at}, 'server', 'ok',
        'http')`)
    await run(sql`INSERT INTO otel_metric_losses (org_id, service_name, environment, metric_name,
        bucket_start, first_at, last_at, rejected_points, received_at)
      VALUES (${ORG_A}, 'svc', 'test', 'tokens', 0, 0, 0, 1, ${at})`)
    const earlyFor = (days: number) =>
      sql`SELECT ${ORG_A} AS org_id, 'named' AS event_id, ${days} AS retention_days`

    // Each duration applies to its own signal only.
    const input = { nowMs: NOW, metricRetentionDays: 1, earlyEvents: earlyFor(6) }
    expect(await purgeExpiredTelemetry(d1, input)).toEqual({
      deletedEvents: 0,
      deletedMetrics: 1,
      hasMore: false,
    })
    await metrics(ORG_A, { m2: at })
    const reversed = { nowMs: NOW, metricRetentionDays: 6, earlyEvents: earlyFor(1) }
    expect(await purgeExpiredTelemetry(d1, reversed)).toEqual({
      deletedEvents: 1,
      deletedMetrics: 0,
      hasMore: false,
    })
    expect(await ids(otelEvents)).toEqual(['other'])
    expect(await ids()).toEqual(['m2'])
    // A widened object shortens nothing in the other purges.
    expect((await purgeExpiredTraces(d1, input)).deletedSpans).toBe(0)
    expect((await purgeExpiredMetricLosses(d1, input)).deletedLosses).toBe(0)
  })

  it('deletes events and metric points together or not at all', async () => {
    const { d1, run, metrics, event, ids } = await setup()
    await event(ORG_A, 'old', NOW - 91 * DAY)
    await metrics(ORG_A, { m1: NOW - 5 * DAY })
    const input = { nowMs: NOW, metricRetentionDays: 1 }

    const earlyEvents = sql`SELECT * FROM absent`
    await expect(purgeExpiredTelemetry(d1, { ...input, earlyEvents })).rejects.toThrow()
    expect(await ids()).toEqual(['m1'])

    await run(sql`CREATE TRIGGER refuse BEFORE DELETE ON otel_metrics
      BEGIN SELECT RAISE(ABORT, 'refused'); END`)
    await expect(purgeExpiredTelemetry(d1, input)).rejects.toThrow()
    expect(await ids(otelEvents)).toEqual(['old'])
  })

  it('keeps the receipt cutoff inside the index', async () => {
    const { run } = await setup()
    for (const query of [{ nowMs: NOW }, { nowMs: NOW, orgId: ORG_A }]) {
      const { orgScope, nowMs, limit } = purgeScope(query)
      const purge = purgeStatement(otelMetrics, orgScope, nowMs, limit, 7)
      const [plan] = await run(sql`EXPLAIN QUERY PLAN ${purge}`)
      const details = (plan?.results ?? []).map((row) => String(row.detail))
      expect(details).toContainEqual(
        expect.stringMatching(
          /^SEARCH t USING .*idx_otel_metrics_org_received \(org_id=\? AND received_at<\?\)/,
        ),
      )
      expect(details.filter((detail) => /^SCAN (t|otel_metrics)\b/.test(detail))).toEqual([])
    }
  })
})
