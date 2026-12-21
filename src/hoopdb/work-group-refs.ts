/**
 * Work-group references: the task IDs and pull requests a session's events
 * name, each with the earliest canonical event that names it. The work-groups
 * producer joins sessions on them (sessions.work_groups_ref_rows_v1) without
 * reading any transcript text itself.
 *
 * Only deterministic identifiers are taken from an event's already-scrubbed
 * `content`: a UUID labelled as a task (`task 1b2c…`, `task_id: 1b2c…`,
 * `"task_id":"1b2c…"`), a GitHub pull request URL and an `owner/repo#123`
 * reference. A short reference can name an issue, which GitHub numbers in the
 * same sequence as pull requests, so the identity is still exact for the
 * repository. Nothing else of the content is kept.
 *
 * Relay references come from the headers Agent Relay puts on a message it
 * injects into a session (`[Agent Relay … from @<agent> … message <id> …]`),
 * from a reply that names its parent (`--reply-to <id>`) and, in content that
 * mentions Relay, from a send result (`"message_id":"<id>"`): `relay_from` is
 * the sending agent's name in lower case, `relay_msg` the numeric message id.
 * Two sessions that hold the same message id exchanged it; a `relay_from`
 * names the agent that wrote to this session.
 *
 * Like DirectoryEventsBuilder, rows may arrive in any order and repeat: each
 * reference keeps the row first in `(ts, event_id bytes, order)` order, and
 * the set is capped per kind by reference key, so the result never depends on arrival
 * order. A row whose locator is unusable names nothing; it never fails the
 * directory pass.
 */
import { canonicalTimestamp } from "@rhc/lib/pipeline/relayhistory-projection.ts";
import {
  comparePosition,
  locator,
  locatorFields,
  type EventLocator,
  type Position,
} from "./session-directory-events.ts";

/** The consumer flag: exactly "true" collects and writes references (default off). */
export const WORK_GROUP_REFS_VAR = "WORK_GROUP_REFS_ENABLED";

export type WorkGroupRefKind = "task" | "pr" | "relay_from" | "relay_msg";

export interface WorkGroupRef {
  kind: WorkGroupRefKind;
  /** A lower-case task UUID, `owner/repo#123` in lower case, a lower-case agent name or a message id. */
  value: string;
  /** The earliest canonical event that names the reference. */
  event: EventLocator;
}

/** References kept per session; the migration's CHECK holds the same bound. */
export const WORK_GROUP_REFS_MAX = 256;
/**
 * Per-kind share of that bound. Each kind keeps its own smallest keys, so a
 * session full of relay traffic never pushes out its task or pull-request
 * references. The shares sum to WORK_GROUP_REFS_MAX.
 */
export const WORK_GROUP_REFS_PER_KIND: Readonly<Record<WorkGroupRefKind, number>> = Object.freeze({
  task: 64,
  pr: 96,
  relay_from: 16,
  relay_msg: 80,
});
/** Characters of one event's content that are scanned. */
export const WORK_GROUP_REFS_SCAN_CHARS = 65_536;

const UUID = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}";
const TASK = new RegExp(`\\btask(?:[ _-]?id)?["'\`]?\\s*[:=#]?\\s*["'\`]?(${UUID})(?![0-9a-fA-F-])`, "giu");
const OWNER = "[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?";
const REPO = "[A-Za-z0-9._-]{1,100}";
const PR_URL = new RegExp(`https?://github\\.com/(${OWNER})/(${REPO})/pull/([1-9][0-9]{0,8})(?![0-9])`, "gu");
const PR_SHORT = new RegExp(`(?<![A-Za-z0-9._/@-])(${OWNER})/(${REPO})#([1-9][0-9]{0,8})(?![0-9A-Za-z_])`, "gu");
const RELAY_HEADER = /\[(?:via )?Agent Relay\b[^\]\n]{0,800}\]/gu;
const RELAY_FROM = /(?:^|[\s·(—-])from @([A-Za-z0-9][A-Za-z0-9_-]{0,62})(?![A-Za-z0-9_-])/u;
const RELAY_HEADER_MESSAGE = /(?:^|[\s·])message ([0-9]{15,20})(?![0-9])/u;
const RELAY_REPLY_TO = /--reply-to[= ]+["']?([0-9]{15,20})(?![0-9])/gu;
const RELAY_SEND_RESULT = /"message_id"\s*:\s*"([0-9]{15,20})"/gu;

/** The distinct references `content` names, sorted by key. */
export function extractWorkGroupRefs(content: string): Array<{ kind: WorkGroupRefKind; value: string }> {
  const text = content.length > WORK_GROUP_REFS_SCAN_CHARS ? content.slice(0, WORK_GROUP_REFS_SCAN_CHARS) : content;
  const found = new Map<string, { kind: WorkGroupRefKind; value: string }>();
  const add = (kind: WorkGroupRefKind, value: string) => found.set(refKey(kind, value), { kind, value });
  for (const match of text.matchAll(TASK)) add("task", match[1]!.toLowerCase());
  for (const pattern of [PR_URL, PR_SHORT])
    for (const match of text.matchAll(pattern)) {
      const repo = match[2]!.replace(/\.git$/u, "");
      if (!repo || repo === "." || repo === "..") continue;
      add("pr", `${match[1]}/${repo}#${match[3]}`.toLowerCase());
    }
  for (const header of text.matchAll(RELAY_HEADER)) {
    const from = RELAY_FROM.exec(header[0]);
    if (from) add("relay_from", from[1]!.toLowerCase());
    const message = RELAY_HEADER_MESSAGE.exec(header[0]);
    if (message) add("relay_msg", message[1]!);
  }
  for (const match of text.matchAll(RELAY_REPLY_TO)) add("relay_msg", match[1]!);
  if (/agent[ -]?relay|relay\.sock|\brelay\b/iu.test(text))
    for (const match of text.matchAll(RELAY_SEND_RESULT)) add("relay_msg", match[1]!);
  return [...found.entries()].sort(([a], [b]) => compareKeys(a, b)).map(([, ref]) => ref);
}

/**
 * The locator bounds the migration's guard (session_directory_work_group_refs_guard) enforces. The guard clears
 * the whole column for one bad element, so a reference whose locator falls outside them is dropped here instead.
 */
const TS = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z$/u;
const within = (value: string, max: number) => value.length >= 1 && value.length <= max;
function fitsGuard(event: EventLocator): boolean {
  return within(event.session_id, 255) && within(event.event_id, 2048) && !/[\u0000-\u001f\u007f]/u.test(event.event_id) &&
    within(event.machine_id, 1024) && within(event.kind, 128) && within(event.source, 255) && TS.test(event.ts);
}

const refKey = (kind: WorkGroupRefKind, value: string) => `${kind}\u0000${value}`;
const compareKeys = (a: string, b: string) => Buffer.compare(Buffer.from(a), Buffer.from(b));

/** Order-independent references of one session's convergence rows. */
export class WorkGroupRefsBuilder {
  readonly #refs = new Map<string, { kind: WorkGroupRefKind; value: string; at: Position; event: EventLocator }>();
  #count = 0;
  #finished = false;

  add(row: Record<string, unknown>, order?: number): void {
    if (this.#finished) throw new Error("work_group_refs_builder_finished");
    const ordinal = order ?? this.#count;
    this.#count += 1;
    if (typeof row.content !== "string" || !row.content) return;
    const refs = extractWorkGroupRefs(row.content);
    if (!refs.length) return;
    let at: Position;
    let event: EventLocator;
    try {
      const ts = canonicalTimestamp(String(row.ts));
      at = { ts, eventId: Buffer.from(String(row.event_id)), ordinal };
      event = locator(locatorFields(row, ts));
    } catch {
      return;
    }
    if (!fitsGuard(event)) return;
    for (const ref of refs) {
      const key = refKey(ref.kind, ref.value);
      const prior = this.#refs.get(key);
      if (prior && comparePosition(prior.at, at) <= 0) continue;
      if (!prior) {
        const sameKind = [...this.#refs.entries()].filter(([, kept]) => kept.kind === ref.kind).map(([k]) => k);
        if (sameKind.length >= WORK_GROUP_REFS_PER_KIND[ref.kind]) {
          // Keep each kind's smallest keys: evict its largest only for a smaller
          // key, so which references survive never depends on arrival order.
          const largest = sameKind.reduce((a, b) => (compareKeys(a, b) >= 0 ? a : b));
          if (compareKeys(key, largest) >= 0) continue;
          this.#refs.delete(largest);
        }
      }
      this.#refs.set(key, { ...ref, at, event });
    }
  }

  finish(): WorkGroupRef[] {
    if (this.#finished) throw new Error("work_group_refs_builder_finished");
    this.#finished = true;
    return [...this.#refs.entries()]
      .sort(([a], [b]) => compareKeys(a, b))
      .map(([, { kind, value, event }]) => ({ kind, value, event }));
  }
}

/** The references of rows in list order (the whole-scope read). */
export function workGroupRefsFromProjection(rows: readonly Record<string, unknown>[]): WorkGroupRef[] {
  const builder = new WorkGroupRefsBuilder();
  for (const row of rows) builder.add(row);
  return builder.finish();
}
