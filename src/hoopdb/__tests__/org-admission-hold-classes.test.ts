import { expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { ORG_ADMISSION_HOLD_CLASSES, ORG_ADMISSION_HOLD_OWNER_CHECKED } from "../org-admission-hold-classes.ts";
import { HOLD_HISTORY_SHAPE } from "../../../scripts/sessions-function-boundary/lanes/ingest-org-admission-hold.ts";

const ACL = JSON.parse(readFileSync("src/hoopdb/sessions-function-acl.json", "utf8")).functions as Record<string, string[]>;
// Every role that can write admission content: the ingest roles and the continuous-publication roles (no grants today;
// a future grant to any of them must be classified here, layered-sessions-pipeline 251996174404665344).
const RUNTIME = ["bulls96_session_ingest", "bulls96_session_ingest_seeder", "bulls96_publication_scoped", "bulls96_publication_recovery"];
const MIGRATION = readFileSync("supabase/migrations/20261105062320_ingest_org_admission_fences.sql", "utf8");
const name = (sig: string) => sig.slice(0, sig.indexOf("("));

/** The class each replaced body in the migration checks, from its marked line. */
function checkedBodies(): Map<string, string> {
  const out = new Map<string, string>();
  for (const chunk of MIGRATION.split(/^(?=CREATE OR REPLACE FUNCTION )/mu).slice(1)) {
    const fn = /^CREATE OR REPLACE FUNCTION (sessions\.[a-z_0-9]+)\(/u.exec(chunk)![1]!;
    if (fn.startsWith("sessions.ingest_org_admission_hold_")) continue; // the slot's own functions, not replaced bodies
    const marks = [...chunk.matchAll(/'([a-z]+)'\);(?: END IF;)? -- 062320 org admission hold$/gmu)];
    expect(marks.length).toBe(1);
    out.set(fn, marks[0]![1]!);
  }
  return out;
}

/**
 * The EFFECTIVE body of every function defined from 062320 on (CREATE FUNCTION and CREATE OR REPLACE, later
 * migrations replacing earlier ones, in migration order), mapped to the class its marked hold check names. A body
 * with no marker maps to "none" and one with several to "multiple", so a later replacement that drops or duplicates
 * its guard fails the comparison below. `sources` overrides the migration files (negative tests).
 */
export function effectiveCheckedBodies(sources?: ReadonlyArray<readonly [string, string]>): Map<string, string> {
  const latest = effectiveBodies(sources);
  const out = new Map<string, string>();
  for (const [sig, calls] of effectiveHoldCalls(latest))
    if (calls.length || everMarked.has(sig.slice(0, sig.indexOf("(")))) out.set(sig.slice(0, sig.indexOf("(")) + "|" + sig, calls.length === 1 ? calls[0]!.cls : calls.length ? "multiple" : "none");
  return out;
}

/**
 * The EXECUTABLE hold checks of each body: an uncommented PERFORM sessions.ingest_org_admission_hold_check(<org>,'<class>')
 * on a line carrying the 062320 marker, with no SQL comment ("--") before the call on that line. A commented-out call
 * whose marker text survives does not count. Returns the org argument and class of each.
 */
const HOLD_CALL = /^((?:(?!--)[^\n])*?)\bPERFORM sessions\.ingest_org_admission_hold_check\((.+?),'([a-z]+)'\);(?: END IF;)? -- 062320 org admission hold$/gmu;
function effectiveHoldCalls(latest: Map<string, string>): Map<string, Array<{ org: string; cls: string }>> {
  const out = new Map<string, Array<{ org: string; cls: string }>>();
  for (const [sig, chunk] of latest) out.set(sig, [...withoutBlockComments(chunk).matchAll(HOLD_CALL)].map((m) => ({ org: m[2]!, cls: m[3]! })));
  return out;
}

/**
 * SQL text with every block comment (PostgreSQL nests them: /* a /* b *\/ c *\/) replaced by spaces, newlines kept
 * so line structure (and the marker association) survives. Single-quoted strings ('' escapes) and -- line comments
 * are skipped as text, so a "/*" inside either does not open a comment. An unterminated block comment blanks the rest.
 */
export function withoutBlockComments(sql: string): string {
  let out = "", i = 0, depth = 0;
  while (i < sql.length) {
    const c = sql[i]!, two = sql.slice(i, i + 2);
    if (depth > 0) {
      if (two === "/*") { depth++; out += "  "; i += 2; continue; }
      if (two === "*/") { depth--; out += "  "; i += 2; continue; }
      out += c === "\n" ? "\n" : " "; i++; continue;
    }
    if (two === "/*") { depth = 1; out += "  "; i += 2; continue; }
    if (two === "--") { const end = sql.indexOf("\n", i); const stop = end < 0 ? sql.length : end; out += sql.slice(i, stop); i = stop; continue; }
    if (c === "'") {
      let j = i + 1;
      while (j < sql.length) { if (sql[j] === "'" && sql[j + 1] === "'") { j += 2; continue; } if (sql[j] === "'") break; j++; }
      out += sql.slice(i, j + 1); i = j + 1; continue;
    }
    out += c; i++;
  }
  return out;
}
/** The effective bodies themselves (latest definition per exact signature, migration order from 062320). */
function effectiveBodies(sources?: ReadonlyArray<readonly [string, string]>): Map<string, string> {
  const files = sources ?? readdirSync("supabase/migrations").filter((f) => f.endsWith(".sql") && f >= "20261105062320").sort()
    .map((f) => [f, readFileSync(`supabase/migrations/${f}`, "utf8")] as const);
  const latest = new Map<string, string>();
  for (const [, sql] of files)
    for (const chunk of sql.split(/^(?=CREATE (?:OR REPLACE )?FUNCTION )/mu).slice(1)) {
      const fn = /^CREATE (?:OR REPLACE )?FUNCTION (sessions\.[a-z_0-9]+)\(/u.exec(chunk)?.[1];
      if (fn && !fn.startsWith("sessions.ingest_org_admission_hold_")) latest.set(`${fn}${chunk.slice(chunk.indexOf("("), chunk.indexOf(")") + 1)}`, chunk);
    }
  return latest;
}
/** Every function name that any forward migration from 062320 on ever guarded (so a later unguarded body is caught). */
const everMarked = new Set<string>(readdirSync("supabase/migrations").filter((f) => f.endsWith(".sql") && f >= "20261105062320")
  .flatMap((f) => readFileSync(`supabase/migrations/${f}`, "utf8").split(/^(?=CREATE (?:OR REPLACE )?FUNCTION )/mu).slice(1)
    .filter((c) => /-- 062320 org admission hold$/mu.test(c)).map((c) => /^CREATE (?:OR REPLACE )?FUNCTION (sessions\.[a-z_0-9]+)\(/u.exec(c)?.[1] ?? "")));

test("every runtime-granted function is classified, and nothing else", () => {
  const granted = Object.entries(ACL).filter(([, g]) => g.some((x) => RUNTIME.includes(x.split(":")[0]!))).map(([s]) => s).sort();
  expect(Object.keys(ORG_ADMISSION_HOLD_CLASSES).sort()).toEqual(granted);
  expect(granted.length).toBeGreaterThan(80);
});

/** Checked functions a LATER forward migration introduced; pinned by hand, never derived from parsed bodies.
 *  The historical 062320 contract below excludes exactly these; the effective-body audit covers them. */
const POST_062320_CHECKED = new Set(["sessions.ingest_operator_runtime_begin_azure"]);

test("every checked class carries exactly its check in the migration, once", () => {
  const bodies = checkedBodies();
  const want = new Map<string, string>();
  for (const [sig, c] of Object.entries(ORG_ADMISSION_HOLD_CLASSES)) {
    if (c.class === "unaffected" || POST_062320_CHECKED.has(c.via ?? name(sig))) continue;
    want.set(c.via ?? name(sig), c.class);
  }
  for (const [fn, c] of Object.entries(ORG_ADMISSION_HOLD_OWNER_CHECKED)) want.set(fn, c);
  expect(Object.fromEntries([...bodies].sort())).toEqual(Object.fromEntries([...want].sort()));
  expect((MIGRATION.match(/-- 062320 org admission hold\n/gu) ?? []).length).toBe(bodies.size);
});

/** The class each effective, directly checked function must carry (classification `via` or its own name). */
function wantedEffective(): Map<string, string> {
  const want = new Map<string, string>();
  for (const [sig, c] of Object.entries(ORG_ADMISSION_HOLD_CLASSES)) if (c.class !== "unaffected") want.set(c.via ?? name(sig), c.class);
  for (const [fn, c] of Object.entries(ORG_ADMISSION_HOLD_OWNER_CHECKED)) want.set(fn, c);
  return want;
}
function effectiveByName(sources?: ReadonlyArray<readonly [string, string]>): Map<string, string[]> {
  const out = new Map<string, string[]>();
  for (const [k, c] of effectiveCheckedBodies(sources)) { const fn = k.slice(0, k.indexOf("|")); out.set(fn, [...(out.get(fn) ?? []), c].sort()); }
  return out;
}

test("every checked class carries exactly its check, once, in each EFFECTIVE forward body (later replacements included)", () => {
  const want = wantedEffective();
  const got = effectiveByName();
  // Every guarded effective body is classified with exactly the class its marker names, and every classified checked
  // function has an effective body carrying exactly one marker of that class (all overloads: S3 and Azure begin).
  for (const [fn, classes] of got) expect([fn, classes]).toEqual([fn, classes.map(() => want.get(fn) ?? "unclassified")]);
  for (const [fn, c] of want) expect([fn, got.get(fn)?.every((x) => x === c) && (got.get(fn)?.length ?? 0) > 0]).toEqual([fn, true]);
  // Two distinct functions (not overloads), each pinned by its exact signature: 062550 replaces the generic begin
  // (:418) and defines the Azure begin (:475); both check 'erasure' directly, once.
  const bodies = effectiveCheckedBodies();
  expect(bodies.get("sessions.ingest_operator_runtime_begin|sessions.ingest_operator_runtime_begin(p_org text,p_ws text,p_source text,p_session text,p_request text,p_actor_kind text,p_actor_id text,p_bucket text,p_key_root text,p_store_ref text)")).toBe("erasure");
  expect(bodies.get("sessions.ingest_operator_runtime_begin_azure|sessions.ingest_operator_runtime_begin_azure(p_org text,p_ws text,p_source text,p_session text,p_request text,p_actor_kind text,p_actor_id text,p_bucket text,p_key_root text,p_store_ref text,p_namespace_sha256 text)")).toBe("erasure");
  // Both begin bodies carry exactly one EXECUTABLE call, with the intended org argument p_org and class 'erasure'.
  const calls = effectiveHoldCalls(effectiveBodies());
  for (const [sig, got] of calls)
    if (sig.startsWith("sessions.ingest_operator_runtime_begin(") || sig.startsWith("sessions.ingest_operator_runtime_begin_azure("))
      expect([sig.slice(0, sig.indexOf("(")), got]).toEqual([sig.slice(0, sig.indexOf("(")), [{ org: "p_org", cls: "erasure" }]]);
  // Every pinned post-062320 function is classified (the historical contract excludes only these).
  for (const fn of POST_062320_CHECKED) expect([fn, wantedEffective().get(fn)]).toEqual([fn, "erasure"]);
});

test("negative: dropping or misclassifying a later guard (Azure begin, replaced generic begin) is caught", () => {
  const files = readdirSync("supabase/migrations").filter((f) => f.endsWith(".sql") && f >= "20261105062320").sort()
    .map((f) => [f, readFileSync(`supabase/migrations/${f}`, "utf8")] as const);
  const AZ = "20261105062550_operator_azure_namespace.sql";
  const edit = (from: string, to: string, nth: 0 | 1) => files.map(([f, sql]) => {
    if (f !== AZ) return [f, sql] as const;
    let i = -1; for (let k = 0; k <= nth; k++) i = sql.indexOf(from, i + 1);
    expect(i).toBeGreaterThan(-1);
    return [f, sql.slice(0, i) + to + sql.slice(i + from.length)] as const;
  });
  const MARK = "PERFORM sessions.ingest_org_admission_hold_check(p_org,'erasure'); -- 062320 org admission hold";
  const GENERIC = "sessions.ingest_operator_runtime_begin", AZURE = "sessions.ingest_operator_runtime_begin_azure";
  // Unmutated: both carry exactly their class.
  for (const fn of [GENERIC, AZURE]) expect([fn, effectiveByName(files).get(fn)]).toEqual([fn, [wantedEffective().get(fn)!]]);
  for (const [label, fn, sources] of [
    ["replaced generic begin guard removed", GENERIC, edit(MARK, "NULL;", 0)],
    ["Azure begin guard removed", AZURE, edit(MARK, "NULL;", 1)],
    ["Azure begin guard misclassified", AZURE, edit(MARK, MARK.replace("'erasure'", "'publication'"), 1)],
    // The call commented out while the marker text survives: no executable check, so it must fail too.
    ["replaced generic begin call commented out, marker kept", GENERIC, edit(MARK, "-- " + MARK, 0)],
    ["Azure begin call commented out, marker kept", AZURE, edit(MARK, "-- " + MARK, 1)],
    // Block comments: single-line, multi-line (marker on its own commented line) and nested.
    ["generic begin call in a block comment", GENERIC, edit(MARK, "/* " + MARK + "\n */", 0)],
    ["Azure begin call in a block comment", AZURE, edit(MARK, "/* " + MARK + "\n */", 1)],
    ["Azure begin call in a multi-line block comment", AZURE, edit(MARK, "/*\n" + MARK + "\n*/", 1)],
    ["Azure begin call in a nested block comment", AZURE, edit(MARK, "/* outer /* inner */\n" + MARK + "\n*/", 1)],
  ] as const) {
    const classes = effectiveByName(sources).get(fn);
    expect([label, classes?.every((c) => c === wantedEffective().get(fn))]).toEqual([label, false]);
  }
});

test("withoutBlockComments: nested and multi-line comments blank, strings and line comments are not comment openers", () => {
  expect(withoutBlockComments("a /* x /* y */ z */ b")).toBe("a " + " ".repeat("/* x /* y */ z */".length) + " b");
  expect(withoutBlockComments("a /*\nx\n*/ b").split("\n").length).toBe(3);
  expect(withoutBlockComments("s := '/* not a comment';\nPERFORM f();")).toBe("s := '/* not a comment';\nPERFORM f();");
  expect(withoutBlockComments("x; -- /* not a comment\nPERFORM f();")).toBe("x; -- /* not a comment\nPERFORM f();");
  expect(withoutBlockComments("q := 'it''s /*';\nPERFORM f();")).toBe("q := 'it''s /*';\nPERFORM f();");
  expect(withoutBlockComments("/* never closed\nPERFORM f();").trim()).toBe("");
});

test("a delegating entry's checked body is itself classified or owner-checked", () => {
  for (const c of Object.values(ORG_ADMISSION_HOLD_CLASSES)) {
    if (!c.via) continue;
    const direct = Object.keys(ORG_ADMISSION_HOLD_CLASSES).some((s) => name(s) === c.via);
    expect(direct || c.via in ORG_ADMISSION_HOLD_OWNER_CHECKED).toBe(true);
  }
});

test("the retained-history shape is one predicate, verbatim in the up and in the generated down", () => {
  const down = readFileSync("supabase/rollbacks/20261105062320_ingest_org_admission_fences.down.sql", "utf8");
  expect(MIGRATION).toContain(HOLD_HISTORY_SHAPE);
  expect(down).toContain(HOLD_HISTORY_SHAPE);
  expect(HOLD_HISTORY_SHAPE).toContain("FOREIGN KEY (epoch) REFERENCES sessions.ingest_org_admission_holds(epoch)");
});
