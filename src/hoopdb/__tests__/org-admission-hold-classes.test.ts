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
  for (const [sig, chunk] of latest) out.set(sig, [...executableCode(chunk).matchAll(HOLD_CALL)].map((m) => ({ org: m[2]!, cls: m[3]! })));
  return out;
}

/**
 * The EXECUTABLE code of one CREATE FUNCTION chunk, conservatively: only the function's own body (between its
 * `AS $tag$` and the matching closing `$tag$`) is code; inside it every block comment (PostgreSQL nesting), every
 * nested dollar-quoted literal ($x$...$x$ or $$...$$, e.g. RAISE NOTICE text) and every single-quoted string is
 * blanked, except a plain lowercase literal such as 'erasure' (the class argument), kept verbatim. -- line comments are
 * kept as text (the marker lives there; HOLD_CALL refuses a call after "--"). Text before the body's opening tag and
 * after its closing tag (including anything appended after END $tag$;) is blanked too. Newlines are always kept, so line
 * structure and the marker association survive. E'' escape strings (backslash escapes) are blanked like other strings.
 * An unterminated comment, string, escape string or literal, or a body without its own dollar tag, throws
 * (unsupported form: refuse rather than guess).
 */
export function executableCode(chunk: string): string {
  const open = /\bAS (\$[A-Za-z_]*\$)/u.exec(chunk);
  if (!open) throw new Error("unsupported function form: no dollar-quoted body");
  const tag = open[1]!, from = open.index + open[0].length, to = chunk.indexOf(tag, from);
  if (to < 0) throw new Error("unsupported function form: unterminated body");
  const blank = (t: string) => t.replace(/[^\n]/gu, " ");
  const body = chunk.slice(from, to);
  let out = "", i = 0;
  while (i < body.length) {
    const c = body[i]!, two = body.slice(i, i + 2);
    if (two === "/*") {
      let depth = 1, j = i + 2;
      while (j < body.length && depth > 0) { const t = body.slice(j, j + 2); if (t === "/*") { depth++; j += 2; } else if (t === "*/") { depth--; j += 2; } else j++; }
      if (depth > 0) throw new Error("unsupported function form: unterminated block comment");
      out += blank(body.slice(i, j)); i = j; continue;
    }
    if (two === "--") { const e = body.indexOf("\n", i), stop = e < 0 ? body.length : e; out += body.slice(i, stop); i = stop; continue; }
    const dq = /^\$[A-Za-z_]*\$/u.exec(body.slice(i));
    if (dq) {
      const close = body.indexOf(dq[0], i + dq[0].length);
      if (close < 0) throw new Error("unsupported function form: unterminated dollar-quoted literal");
      out += blank(body.slice(i, close + dq[0].length)); i = close + dq[0].length; continue;
    }
    if ((c === "E" || c === "e") && body[i + 1] === "'" && !/[A-Za-z0-9_]/u.test(body[i - 1] ?? " ")) {
      // An escape string: backslash escapes any next character, '' is a quote; its contents are never code.
      let j = i + 2;
      while (j < body.length) { if (body[j] === "\\") { j += 2; continue; } if (body[j] === "'" && body[j + 1] === "'") { j += 2; continue; } if (body[j] === "'") break; j++; }
      if (j >= body.length) throw new Error("unsupported function form: unterminated escape string");
      out += "E'" + blank(body.slice(i + 2, j)) + "'"; i = j + 1; continue;
    }
    if (c === "'") {
      let j = i + 1;
      while (j < body.length) { if (body[j] === "'" && body[j + 1] === "'") { j += 2; continue; } if (body[j] === "'") break; j++; }
      if (j >= body.length) throw new Error("unsupported function form: unterminated string");
      const lit = body.slice(i, j + 1);
      out += /^'[a-z_]+'$/u.test(lit) ? lit : "'" + blank(lit.slice(1, -1)) + "'"; i = j + 1; continue;
    }
    out += c; i++;
  }
  // Nothing outside the function's own body is code (header, closing tag and anything after it): blank it all.
  return blank(chunk.slice(0, from)) + out + blank(chunk.slice(to));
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
  const edit = (from: string, to: string, nth: 0 | 1, base: ReadonlyArray<readonly [string, string]> = files) => base.map(([f, sql]) => {
    if (f !== AZ) return [f, sql] as const;
    let i = -1; for (let k = 0; k <= nth; k++) i = sql.indexOf(from, i + 1);
    expect(i).toBeGreaterThan(-1);
    return [f, sql.slice(0, i) + to + sql.slice(i + from.length)] as const;
  });
  const MARK = "PERFORM sessions.ingest_org_admission_hold_check(p_org,'erasure'); -- 062320 org admission hold";
  const END_TAG = "END $runtime_begin$;";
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
    // Nested dollar-quoted literals (e.g. RAISE NOTICE text) are not code.
    ["generic begin call inside a dollar-quoted literal", GENERIC, edit(MARK, "RAISE NOTICE $prooftext$\n" + MARK + "\n$prooftext$;", 0)],
    ["Azure begin call inside a dollar-quoted literal", AZURE, edit(MARK, "RAISE NOTICE $prooftext$\n" + MARK + "\n$prooftext$;", 1)],
    ["Azure begin call inside an anonymous dollar-quoted literal", AZURE, edit(MARK, "RAISE NOTICE $$\n" + MARK + "\n$$;", 1)],
    // The guard removed from the body and the call placed AFTER the body's closing tag: outside the function, not code.
    ["generic begin guard moved after END $runtime_begin$", GENERIC, edit(END_TAG, END_TAG + "\n" + MARK, 0, edit(MARK, "NULL;", 0))],
    ["Azure begin guard moved after END $runtime_begin$", AZURE, edit(END_TAG, END_TAG + "\n" + MARK, 1, edit(MARK, "NULL;", 1))],
    ["Azure begin guard moved after END $runtime_begin$ in a block comment", AZURE, edit(END_TAG, END_TAG + "\n/* " + MARK + "\n*/", 1, edit(MARK, "NULL;", 1))],
  ] as const) {
    const classes = effectiveByName(sources).get(fn);
    expect([label, classes?.every((c) => c === wantedEffective().get(fn))]).toEqual([label, false]);
  }
});

test("executableCode: comments, nested dollar literals and non-plain strings are not code; unsupported forms refuse", () => {
  const fn = (body: string) => `CREATE FUNCTION sessions.f() RETURNS void LANGUAGE plpgsql AS $f$\nBEGIN\n${body}\nEND $f$;`;
  const code = (body: string) => executableCode(fn(body));
  expect(code("PERFORM g(p_org,'erasure'); -- m")).toContain("PERFORM g(p_org,'erasure'); -- m");
  expect(code("/* a /* b */ PERFORM x(); */ y();")).not.toContain("PERFORM");
  expect(code("RAISE NOTICE $n$\nPERFORM g(p_org,'erasure'); -- m\n$n$;")).not.toContain("PERFORM");
  expect(code("RAISE NOTICE $$\nPERFORM g(p_org,'erasure');\n$$;")).not.toContain("PERFORM");
  expect(code("RAISE NOTICE 'PERFORM g(p_org,''erasure'')';")).not.toContain("PERFORM");
  expect(code("s := '/* not a comment'; PERFORM f();")).toContain("PERFORM f();");
  expect(code("x; -- /* not a comment\nPERFORM f();")).toContain("PERFORM f();");
  expect(code("a /*\nb\n*/ c").split("\n").length).toBe(fn("a /*\nb\n*/ c").split("\n").length);
  const esc = code("x := concat_ws(E'\\n', a); y := E'\\' PERFORM g()'; PERFORM f();");
  expect([esc.includes("PERFORM f();"), esc.includes("PERFORM g")]).toEqual([true, false]);
  expect(code("y := E'\\' PERFORM g()';")).not.toContain("PERFORM");
  for (const bad of ["/* never closed", "$n$ never closed", "'never closed", "E'never closed"]) expect(() => code(bad)).toThrow("unsupported function form");
  expect(() => executableCode("CREATE FUNCTION sessions.f() RETURNS int LANGUAGE sql AS 'select 1';")).toThrow("no dollar-quoted body");
  // Outside the body is never code: header and anything after the closing tag are blanked, newlines kept.
  const after = executableCode(fn("NULL;") + "\nPERFORM g(p_org,'erasure'); -- m\n");
  expect([after.includes("PERFORM"), after.includes("CREATE FUNCTION"), after.split("\n").length]).toEqual([false, false, (fn("NULL;") + "\nPERFORM g(p_org,'erasure'); -- m\n").split("\n").length]);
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
