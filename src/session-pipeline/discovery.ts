/**
 * How the self-host consumer finds work in the object store (consumer-service.ts createServiceTick). The hosted
 * Lambda is told about new objects and keeps reconcileRecent's flat listing; this service has only listings, and one
 * listing of a large bucket spans many ticks. So each tick first runs two quick passes, then a slice of the sweep:
 *
 * - `recentSessions`: manifests without a live pointer, under the day folders around today;
 * - `checkPointers`: indexed manifests that changed or are gone, whatever day their folder names;
 * - `sweepSessions`: every manifest, a slice per tick. Only this one decides the high-water mark, because the quick
 *   passes are bounded and may stop early.
 *
 * `d=` in a key is the UTC date of the session's first record (layout.ts), not of an upload. A session that keeps
 * getting messages keeps its folder, so the day folders alone cannot find an update; a session first uploaded long
 * after it started is found by the sweep.
 */
import { normalizeEtag, RETENTION_BUCKET_HARNESS } from "@rhc/lib/pipeline/adapter.ts";
import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import { objectKey, parseSessionKey, type ObjectMeta, type ObjectStore } from "../shared/vendor.ts";
import { errorFields, log } from "../shared/log.ts";
import { listedManifest, livePointerEtags, reconcileRecent, type ListedManifest } from "./lambda.ts";

export type FolderStore = Pick<ObjectStore, "head" | "list"> & Required<Pick<ObjectStore, "listFolder">>;

/** Object-store requests one quick pass has in flight. */
export const QUICK_CONCURRENCY = 16;
/** Folder listings one `recentSessions` pass may make. */
export const MAX_FOLDER_LISTINGS = 5_000;
/** Day folders read around the current UTC day. One ahead: a machine's clock may run fast. */
export const DAYS_AHEAD = 1;
export const DAYS_BACK = 7;
/** Pointers checked per tick: the most recently indexed ones, then the next ones of a round over all of them. */
export const HOT_POINTERS = 1_000;
export const ROUND_POINTERS = 4_000;

/** Work through `items` in order, `QUICK_CONCURRENCY` at a time, until `stop`. */
async function each<T>(items: readonly T[], stop: () => boolean, work: (item: T) => Promise<void>): Promise<void> {
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(QUICK_CONCURRENCY, items.length) }, async () => {
    while (next < items.length && !stop()) await work(items[next++]!);
  }));
}

/**
 * The folders of the key prefix that can hold a session, sorted. A folder starting with `.` cannot: the pointer stage
 * indexes only keys of exactly `<keyPrefix>/<org>/v1/…` (prefixAllowed), and every writer refuses an org id with a
 * leading dot (writer.ts assertTenantSegment, export-session.ts orgPrefix). The ingest's own state lives in them.
 */
async function orgFolders(store: FolderStore, keyPrefix: string): Promise<string[]> {
  const out: string[] = [];
  let cursor: string | undefined;
  do {
    const page = await store.listFolder(objectKey(keyPrefix), cursor);
    out.push(...page.folders.filter((name) => !name.startsWith(".")));
    cursor = page.nextCursor;
  } while (cursor);
  return out.sort();
}

/** The `yyyy/mm/dd` day folders the quick pass reads at `at`, newest first. */
export function recentDays(at: number): string[] {
  const days: string[] = [];
  for (let d = DAYS_AHEAD; d >= -DAYS_BACK; d--) days.push(new Date(at + d * 86_400_000).toISOString().slice(0, 10).replaceAll("-", "/"));
  return days;
}

export interface RecentSessions {
  manifests: ListedManifest[];
  listings: number;
  /** The pass stopped at its time or listing bound; the sweep still covers what it left. */
  bounded: boolean;
}

/**
 * Manifests in the recent day folders, written since `since`, that no live pointer names. The bound on the write time
 * is the sweep's: an older manifest whose pointer is tombstoned was erased, and must not be offered again. Folder
 * listings only, so its cost follows the number of machine and harness folders and recent sessions, not the number of
 * objects. `turn` rotates which machines go first, so a pass that keeps hitting its bound does not keep missing the
 * same ones. A folder the store fails on is counted and left out, so one bad folder does not hide the others.
 */
export async function recentSessions(deps: {
  store: FolderStore; db: SqlExecutor; keyPrefix: string; since: Date; deadline: number; now: () => number; turn?: number; maxListings?: number;
}): Promise<RecentSessions> {
  const { store, keyPrefix, now } = deps;
  const max = deps.maxListings ?? MAX_FOLDER_LISTINGS;
  let listings = 0;
  let bounded = false;
  let errors = 0;
  let failure: unknown;
  const stop = () => {
    if (listings >= max || now() >= deps.deadline) bounded = true;
    return bounded;
  };
  const read = async (path: string): Promise<{ folders: string[]; items: ObjectMeta[] }> => {
    const out: { folders: string[]; items: ObjectMeta[] } = { folders: [], items: [] };
    let cursor: string | undefined;
    do {
      if (stop()) break;
      listings += 1;
      const page = await store.listFolder(objectKey(path), cursor).catch((error) => {
        errors += 1;
        failure = error;
        return undefined;
      });
      if (!page) break;
      out.folders.push(...page.folders);
      out.items.push(...page.items);
      cursor = page.nextCursor;
    } while (cursor);
    return out;
  };
  /** The sub-folders of every parent that `keep` accepts, in parent order. */
  const descend = async (parents: readonly string[], keep: (name: string, parent: string) => boolean): Promise<string[]> => {
    const found = new Map<string, string[]>();
    await each(parents, stop, async (parent) => {
      found.set(parent, (await read(parent)).folders.filter((name) => keep(name, parent)).map((name) => `${parent}/${name}`));
    });
    return parents.flatMap((parent) => found.get(parent) ?? []);
  };

  const orgs = (await orgFolders(store, keyPrefix)).map((org) => `${keyPrefix}/${org}/v1`);
  const machines = await descend(await descend(orgs, (n) => n.startsWith("ws=")), (n) => n.startsWith("m="));
  const first = machines.length ? (deps.turn ?? 0) % machines.length : 0;
  const harnesses = await descend([...machines.slice(first), ...machines.slice(0, first)], (n) => n.startsWith("h=") && n !== `h=${RETENTION_BUCKET_HARNESS}`);
  // A month folder names its days in one listing, so a harness idle all month costs one, not one per day.
  const days = recentDays(now());
  const months = [...new Set(days.map((day) => day.slice(0, 7)))];
  const wanted = new Set(days);
  const dayFolders = await descend(months.flatMap((month) => harnesses.map((h) => `${h}/d=${month}`)), (dd, parent) => wanted.has(`${parent.slice(-7)}/${dd}`));
  // Newest day first across all machines: a bound cuts the oldest days.
  const byDay = days.flatMap((day) => dayFolders.filter((folder) => folder.endsWith(`d=${day}`)));
  const sessions = (await descend(byDay, (n) => n.startsWith("s="))).flatMap((folder) => {
    const key = `${folder}/manifest.json`, loc = parseSessionKey(key);
    return loc?.prefix ? [{ folder, key, loc }] : [];
  });
  const unknown: typeof sessions = [];
  for (let i = 0; i < sessions.length; i += 1_000) {
    const slice = sessions.slice(i, i + 1_000);
    const live = await livePointerEtags(deps.db, slice);
    unknown.push(...slice.filter((s) => !live.has(s.key)));
  }
  const manifests: ListedManifest[] = [];
  await each(unknown, stop, async ({ folder }) => {
    for (const item of (await read(folder)).items) {
      const manifest = item.lastModified >= deps.since ? listedManifest(item) : undefined;
      if (manifest) manifests.push(manifest);
    }
  });
  if (errors) log.warn("pipeline consumer recent-day pass: folders not read; the sweep covers them", { ...errorFields(failure), failed: errors, count: manifests.length });
  if (bounded) log.warn("pipeline consumer recent-day pass stopped at its bound; the sweep covers the rest", { listed: listings, count: manifests.length });
  return { manifests, listings, bounded };
}

export interface PointerCheck {
  /** Manifests whose ETag is not the pointer's, as the store lists them. */
  changed: ListedManifest[];
  gone: string[];
  checked: number;
  /** Manifests the store did not answer for. Nothing is known about them: they are in neither list. */
  errors: number;
  /** Where the round over all pointers continues; undefined: from the start. */
  after?: string;
}

const LIVE = `deleted_at IS NULL AND manifest_key LIKE $1 ESCAPE '\\' AND manifest_key NOT LIKE '%/upload-generations/%'`;

/**
 * One HEAD per indexed manifest: the most recently indexed `HOT_POINTERS` every tick, because an active session is
 * indexed again after each update, and the next `ROUND_POINTERS` in key order, so an old session that gets a message
 * after a long pause, or loses its manifest, is noticed within one round. A manifest that is new altogether has no
 * pointer: recentSessions and the sweep find it.
 *
 * A manifest the store fails on is counted and passed over, so one that always fails cannot stop the others from being
 * checked; the next round tries it again. When nothing could be checked the store is down, and the round stays put.
 */
export async function checkPointers(deps: {
  store: FolderStore; db: SqlExecutor; keyPrefix: string; deadline: number; now: () => number; after?: string; hot?: number; round?: number;
}): Promise<PointerCheck> {
  const { store, db } = deps;
  const under = `${deps.keyPrefix.replace(/[\\%_]/g, (c) => `\\${c}`)}/%`;
  const roundSize = deps.round ?? ROUND_POINTERS;
  type Row = { manifest_key: string; manifest_etag: string | null };
  const hot = (await db.query<Row>(
    `SELECT manifest_key, manifest_etag FROM sessions.session_index WHERE ${LIVE} ORDER BY indexed_at DESC, manifest_key LIMIT $2::int`,
    [under, deps.hot ?? HOT_POINTERS])).rows;
  const round = (await db.query<Row>(
    `SELECT manifest_key, manifest_etag FROM sessions.session_index WHERE ${LIVE} AND ($3::text IS NULL OR manifest_key > $3) ORDER BY manifest_key LIMIT $2::int`,
    [under, roundSize, deps.after ?? null])).rows;
  const out: PointerCheck = { changed: [], gone: [], checked: 0, errors: 0 };
  let failure: unknown;
  const stop = () => deps.now() >= deps.deadline;
  const read = async (row: Row) => {
    const head = await store.head(objectKey(row.manifest_key));
    if (!head) out.gone.push(row.manifest_key);
    else if (!row.manifest_etag || normalizeEtag(head.version.eTag) !== row.manifest_etag) {
      // The queue compares revisions as listings report them, and a HEAD can differ (S3 adds a version id, GCS has
      // another ETag form). Take the listed form, so one revision never looks like two and resets a failure count.
      const page = await store.listFolder(objectKey(row.manifest_key.slice(0, row.manifest_key.lastIndexOf("/"))));
      out.changed.push(...page.items.flatMap((item) => listedManifest(item) ?? []));
    }
    out.checked += 1;
  };
  const check = (row: Row) => read(row).catch((error) => {
    out.errors += 1;
    failure = error;
  });
  await each(hot, stop, check);
  const seen = new Set(hot.map((row) => row.manifest_key));
  // In slices, so the round continues after the last one that was checked whole.
  let after = deps.after;
  let reached = 0;
  while (reached < round.length && !stop()) {
    const slice = round.slice(reached, reached + 256);
    await each(slice.filter((row) => !seen.has(row.manifest_key)), () => false, check);
    reached += slice.length;
    after = slice.at(-1)!.manifest_key;
  }
  if (out.errors) log.warn("pipeline consumer pointer check: manifests not read; a later tick tries them again", { ...errorFields(failure), failed: out.errors, count: out.checked });
  if (out.errors && !out.checked) after = deps.after;
  else if (reached === round.length && round.length < roundSize) after = undefined;
  if (after !== undefined) out.after = after;
  if (reached < round.length) log.warn("pipeline consumer pointer check stopped at its bound; the next tick continues", { count: out.checked });
  return out;
}

/**
 * The stored form of the sweep's position. It is saved under this key prefix instead of the plain one ("#" cannot be
 * part of a key), so a version that lists the whole prefix with one token never replays it: it sees another namespace
 * and starts its listing over. The same holds the other way round (consumer-service.ts resumeSweep).
 */
export const sweepNamespace = (keyPrefix: string) => `${keyPrefix}#orgs`;

/** An unreadable position starts the sweep over: slower, and it skips nothing. */
function parseSweepCursor(cursor: string | undefined): { org: string; token?: string } | undefined {
  let value: { org?: unknown; token?: unknown } | null = null;
  try {
    value = JSON.parse(cursor ?? "null");
  } catch {}
  if (typeof value?.org !== "string") return undefined;
  return { org: value.org, ...(typeof value.token === "string" ? { token: value.token } : {}) };
}

/**
 * The full listing: every object under `<keyPrefix>/<org>/v1/` of every org, from `cursor`, until the deadline. The
 * other folders of an org (buffered batches, upload generations, …) and the dot folders hold nothing the pointer
 * stage would index. `complete` means the listing reached the end of the last org.
 */
export async function sweepSessions(deps: {
  store: FolderStore; db: SqlExecutor; keyPrefix: string; send(body: string): Promise<void>; since: Date; cursor?: string; deadlineMs: number; now: () => number;
}): Promise<{ enqueued: number; complete: boolean; nextCursor?: string }> {
  const { store, db, keyPrefix, send, since, now } = deps;
  const deadline = now() + deps.deadlineMs;
  const from = parseSweepCursor(deps.cursor);
  const orgs = (await orgFolders(store, keyPrefix)).filter((org) => from === undefined || org >= from.org);
  let enqueued = 0;
  for (const [i, org] of orgs.entries()) {
    if (i > 0 && now() >= deadline) return { enqueued, complete: false, nextCursor: JSON.stringify({ org }) };
    const link = await reconcileRecent({
      store, db, keyPrefix, send, since, now, listOnly: `${keyPrefix}/${org}/v1`, deadlineMs: deadline - now(),
      ...(org === from?.org && from.token !== undefined ? { cursor: from.token } : {}),
    });
    enqueued += link.enqueued;
    if (!link.complete) return { enqueued, complete: false, nextCursor: JSON.stringify({ org, token: link.nextCursor }) };
  }
  return { enqueued, complete: true };
}
