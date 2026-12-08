/**
 * The S3 half of the pipeline's StorageEventSource (adapter.ts plugs in R2;
 * this is "S3 via SQS"): one SQS message body from an S3 event notification
 * becomes zero or more normalized `ObjectLanded`s.
 *
 * S3 sends `{"Records":[...]}` (usually one record) and, once when a
 * notification is configured, `{"Event":"s3:TestEvent",...}`, which is
 * ignored. Keys arrive URL-encoded with `+` for a space. Puts are any
 * `ObjectCreated:*`; a delete is `ObjectRemoved:Delete` (a version deleted by
 * id, which is what the erasure job does) or `ObjectRemoved:DeleteMarkerCreated`
 * (a plain delete on a versioned bucket). Lifecycle expiry of noncurrent
 * versions is not notified and needs nothing: the current version is unchanged.
 *
 * The scheduled reconcile puts `{"reconcile":{"key","etag","version"}}` bodies
 * on the same queue, so its work takes the same path, retries and DLQ. A pass
 * requeued by the consumer (search busy, debounced or stream deferred, pointer liveness
 * changed after pre-read, buffered stage pending) puts
 * `{"reconcile":{"key","requeued":true,"oldest_event_time"?|"no_uploads"?,"debounced_at"?}}` (`requeueBody`;
 * `debounced_at` only on a search debounce requeue, see DEBOUNCE_AT_PATTERN).
 * The extra fields are telemetry only and never part of the event a stage reads:
 * `requeued` marks the message as the consumer's own requeue (`queue_origin`), the
 * optional `oldest_event_time` carries the oldest upload event time the requeued
 * pass stands for (`s3_event_age_ms`), and `no_uploads: true` (written only without
 * a time) says the pass covered no upload at all (deletes only), so the retry adds
 * nothing to the age rather than an unknown upload. An older build reads only `key`,
 * `etag` and `version` and ignores them. A reconcile body without any of them (the
 * sweep, or a requeue written by an older build) parses as before, origin `sweep`.
 * The self-host consumer (consumer-service.ts) writes the same body from its requeue
 * callback but parks the consumed (old-shaped) body for the retry, so the origin and
 * the carried fields are guaranteed only on the hosted SQS round trip.
 *
 * `provider` is the Locker the consumer reads the manifest from (its
 * ManifestReader's provider), stamped on every event and from there on the
 * session_index row's storage_provider. It defaults to "s3", the AWS Lambda
 * behaviour; the self-host consumer passes the Locker's provider (gcs on a GCS
 * install), so the read API, which refuses a row whose provider is not its own
 * Locker's, can serve what the consumer indexed.
 */
import type { ObjectLanded, StorageProvider } from "@rhc/lib/pipeline/adapter.ts";

export const RECONCILE_BODY_KEY = "reconcile";
/** Optional field of a requeued reconcile body: the oldest upload event time (ISO 8601) it stands for. */
export const OLDEST_EVENT_TIME_FIELD = "oldest_event_time";
/** Field of a requeued reconcile body (`true`): the message is the consumer's own requeue. */
export const REQUEUED_FIELD = "requeued";
/** Optional field of a requeued reconcile body (`true`, only without a time): the requeued pass covered no upload. */
export const NO_UPLOADS_FIELD = "no_uploads";

/**
 * The earliest upload or enqueue time the latency fields accept (2006-03-14, Amazon S3's launch): an
 * earlier time, the epoch included, is not a real upload and would report a decades-long age.
 */
export const MIN_USABLE_EVENT_TIME_MS = Date.UTC(2006, 2, 14);

/** An event time (ISO 8601) as epoch ms when it parses to a time at or after MIN_USABLE_EVENT_TIME_MS, else undefined. */
export function usableEventTimeMs(at: string | undefined): number | undefined {
  const ms = at === undefined ? NaN : Date.parse(at);
  return Number.isFinite(ms) && ms >= MIN_USABLE_EVENT_TIME_MS ? ms : undefined;
}

/**
 * Where an SQS message came from, for the `queue_origin` log field: an S3 event
 * notification, a search pass this consumer requeued, or a reconcile body from
 * the sweep (or any producer that marks neither).
 */
export const QUEUE_ORIGINS = ["s3", "requeue", "sweep"] as const;
export type QueueOrigin = (typeof QUEUE_ORIGINS)[number];

/**
 * A search debounce check instant as the database renders it (UTC, microseconds). The consumer's debounced requeue
 * (SEARCH_INDEX_DEBOUNCE_SECONDS) carries it as the reconcile body's `debounced_at`; anything that is not a real UTC
 * calendar instant in exactly this shape (validDebounceMark) is ignored, so the event counts as a fresh one.
 */
export const DEBOUNCE_AT_PATTERN = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})\.\d{6}Z$/;

/** The shape AND a real UTC calendar date and time (no Feb 30, hour 24, second 60): an invalid one counts as absent. */
export function validDebounceMark(value: string): boolean {
  const m = DEBOUNCE_AT_PATTERN.exec(value);
  if (!m) return false;
  const [y, mo, d, h, mi, sec] = m.slice(1).map(Number) as [number, number, number, number, number, number];
  if (y < 1 || mo < 1 || mo > 12 || d < 1 || h > 23 || mi > 59 || sec > 59) return false;
  const t = new Date(0);
  t.setUTCFullYear(y, mo - 1, d);
  return t.getUTCFullYear() === y && t.getUTCMonth() === mo - 1 && t.getUTCDate() === d;
}

interface S3Record {
  eventSource?: unknown;
  eventName?: unknown;
  eventTime?: unknown;
  s3?: {
    bucket?: { name?: unknown };
    object?: { key?: unknown; size?: unknown; eTag?: unknown; versionId?: unknown; sequencer?: unknown };
  };
}

export interface LandedEvent extends ObjectLanded {
  /** S3's per-key ordering token (hex, compare by length then value). */
  sequencer?: string;
  /**
   * A requeued reconcile body's carried upload event time (ISO 8601): telemetry only.
   * The consumer strips it before any stage sees the event.
   */
  oldestEventTime?: string;
  /** A requeued reconcile body's `no_uploads` marker: the pass it stands for covered no upload. Telemetry only, stripped likewise. */
  noUploads?: true;
  /** A reconcile body the search debounce requeued: its check instant (validDebounceMark). Absent on every other event. */
  debouncedAt?: string;
}

export type ParsedBody =
  | { kind: "events"; events: LandedEvent[]; origin: QueueOrigin }
  | { kind: "test" }
  | { kind: "invalid" };

/** S3 encodes keys like form values: `+` is a space, everything else percent-encoded. */
export function decodeS3Key(raw: string): string | null {
  try {
    return decodeURIComponent(raw.replace(/\+/g, " "));
  } catch {
    return null;
  }
}

function fromRecord(record: S3Record, provider: StorageProvider): LandedEvent | null {
  if (record.eventSource !== "aws:s3" || typeof record.eventName !== "string") return null;
  const name = record.eventName;
  const created = name.startsWith("ObjectCreated:");
  const deleted = name === "ObjectRemoved:Delete" || name === "ObjectRemoved:DeleteMarkerCreated";
  if (!created && !deleted) return null;
  const object = record.s3?.object;
  if (typeof object?.key !== "string" || !object.key) return null;
  const key = decodeS3Key(object.key);
  if (!key) return null;
  const bucket = record.s3?.bucket?.name;
  return {
    provider,
    key,
    ...(typeof bucket === "string" ? { bucket } : {}),
    ...(created && typeof object.eTag === "string" && object.eTag ? { etag: object.eTag.replace(/^"|"$/g, "") } : {}),
    ...(created && typeof object.versionId === "string" && object.versionId ? { version: object.versionId } : {}),
    ...(created && typeof object.size === "number" ? { size: object.size } : {}),
    ...(typeof record.eventTime === "string" ? { eventTime: record.eventTime } : {}),
    ...(typeof object.sequencer === "string" && object.sequencer ? { sequencer: object.sequencer } : {}),
    ...(deleted ? { deleted: true } : {}),
  };
}

/** Parse one SQS message body. Never throws. */
export function parseQueueBody(body: string, provider: StorageProvider = "s3"): ParsedBody {
  let value: unknown;
  try {
    value = JSON.parse(body);
  } catch {
    return { kind: "invalid" };
  }
  if (!value || typeof value !== "object" || Array.isArray(value)) return { kind: "invalid" };
  const v = value as Record<string, unknown>;
  if (v.Event === "s3:TestEvent") return { kind: "test" };
  const reconcile = v[RECONCILE_BODY_KEY] as
    | { key?: unknown; etag?: unknown; version?: unknown; [OLDEST_EVENT_TIME_FIELD]?: unknown; [REQUEUED_FIELD]?: unknown; [NO_UPLOADS_FIELD]?: unknown; debounced_at?: unknown }
    | undefined;
  if (reconcile && typeof reconcile === "object") {
    if (typeof reconcile.key !== "string" || !reconcile.key) return { kind: "invalid" };
    const carried = reconcile[OLDEST_EVENT_TIME_FIELD];
    const oldestEventTime = typeof carried === "string" && carried ? carried : undefined;
    // A carried time wins: the marker counts only on a body without one.
    const noUploads = !oldestEventTime && reconcile[NO_UPLOADS_FIELD] === true;
    return {
      kind: "events",
      events: [
        {
          provider,
          key: reconcile.key,
          ...(typeof reconcile.etag === "string" && reconcile.etag ? { etag: reconcile.etag } : {}),
          ...(typeof reconcile.version === "string" && reconcile.version ? { version: reconcile.version } : {}),
          ...(oldestEventTime ? { oldestEventTime } : {}),
          ...(noUploads ? { noUploads: true as const } : {}),
          ...(typeof reconcile.debounced_at === "string" && validDebounceMark(reconcile.debounced_at) ? { debouncedAt: reconcile.debounced_at } : {}),
        },
      ],
      // A requeue written before the marker existed is still a requeue when it carries a time.
      origin: reconcile[REQUEUED_FIELD] === true || oldestEventTime || noUploads ? "requeue" : "sweep",
    };
  }
  if (!Array.isArray(v.Records)) return { kind: "invalid" };
  const events: LandedEvent[] = [];
  for (const record of v.Records as S3Record[]) {
    const event = record && typeof record === "object" ? fromRecord(record, provider) : null;
    if (event) events.push(event);
  }
  return { kind: "events", events, origin: "s3" };
}

/**
 * The body of a requeued pass: the manifest key (all a stage reads), the `requeued` marker, and
 * `oldest_event_time` when the carried time is known, else `no_uploads` when the pass covered no upload;
 * then the search debounce's `debounced_at` mark when given (validDebounceMark).
 */
export function requeueBody(manifestKey: string, oldestEventTime?: string, noUploads?: boolean, debouncedAt?: string): string {
  const carry = oldestEventTime ? { [OLDEST_EVENT_TIME_FIELD]: oldestEventTime } : noUploads === true ? { [NO_UPLOADS_FIELD]: true } : {};
  return JSON.stringify({ [RECONCILE_BODY_KEY]: { key: manifestKey, [REQUEUED_FIELD]: true, ...carry, ...(debouncedAt ? { debounced_at: debouncedAt } : {}) } });
}

/** S3 sequencers order events for one key: longer is later, then lexical. */
export function sequencerAfter(a: string | undefined, b: string | undefined): boolean {
  if (a === undefined) return false;
  if (b === undefined) return true;
  const len = Math.max(a.length, b.length);
  return a.padEnd(len, "0") > b.padEnd(len, "0");
}
