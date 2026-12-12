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

/** Blank a span, keeping newlines (offsets and line structure survive). */
const blank = (t: string) => t.replace(/[^\n]/gu, " ");

/** End offset (exclusive) of the comment, string or dollar literal starting at `i`, or -1 when none starts there. Throws on an unterminated one. */
function skipNonCode(sql: string, i: number): { end: number; kind: "comment" | "line" | "string" | "ident" | "dollar"; tag?: string } | undefined {
  const two = sql.slice(i, i + 2), c = sql[i]!;
  if (two === "/*") {
    let depth = 1, j = i + 2;
    while (j < sql.length && depth > 0) { const t = sql.slice(j, j + 2); if (t === "/*") { depth++; j += 2; } else if (t === "*/") { depth--; j += 2; } else j++; }
    if (depth > 0) throw new Error("unsupported SQL form: unterminated block comment");
    return { end: j, kind: "comment" };
  }
  if (two === "--") { const e = sql.indexOf("\n", i); return { end: e < 0 ? sql.length : e, kind: "line" }; }
  // A dollar-quote tag is empty or an identifier ($$, $tag$, $proof1$); a digit cannot start it ($1 is a parameter).
  const dq = /^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/u.exec(sql.slice(i, i + 64));
  if (dq && !/[A-Za-z0-9_]/u.test(sql[i - 1] ?? " ")) {
    const close = sql.indexOf(dq[0], i + dq[0].length);
    if (close < 0) throw new Error("unsupported SQL form: unterminated dollar-quoted literal");
    return { end: close + dq[0].length, kind: "dollar", tag: dq[0] };
  }
  if (c === '"') {
    // A double-quoted identifier ("" is a quote): never code text.
    let j = i + 1;
    while (j < sql.length) { if (sql[j] === '"' && sql[j + 1] === '"') { j += 2; continue; } if (sql[j] === '"') break; j++; }
    if (j >= sql.length) throw new Error("unsupported SQL form: unterminated quoted identifier");
    return { end: j + 1, kind: "ident" };
  }
  const escape = (c === "E" || c === "e") && sql[i + 1] === "'" && !/[A-Za-z0-9_]/u.test(sql[i - 1] ?? " ");
  if (escape || c === "'") {
    let j = i + (escape ? 2 : 1);
    while (j < sql.length) {
      if (escape && sql[j] === "\\") { j += 2; continue; }
      if (sql[j] === "'" && sql[j + 1] === "'") { j += 2; continue; }
      if (sql[j] === "'") break;
      j++;
    }
    if (j >= sql.length) throw new Error("unsupported SQL form: unterminated string");
    return { end: j + 1, kind: "string" };
  }
  return undefined;
}

/**
 * One migration file at TOP LEVEL: `mask` has every comment, string and dollar-quoted literal blanked (offsets kept);
 * `literals` are the top-level dollar-quoted literals (function bodies among them), opaque here.
 */
export function topLevelSql(sql: string): { mask: string; literals: Array<{ start: number; end: number; tag: string }> } {
  let mask = "", i = 0;
  const literals: Array<{ start: number; end: number; tag: string }> = [];
  while (i < sql.length) {
    const s = skipNonCode(sql, i);
    if (s) { if (s.kind === "dollar") literals.push({ start: i, end: s.end, tag: s.tag! }); mask += blank(sql.slice(i, s.end)); i = s.end; continue; }
    mask += sql[i]; i++;
  }
  return { mask, literals };
}

/**
 * The REAL top-level function definitions of one migration file, in order, FAIL-CLOSED: every top-level
 * CREATE [OR REPLACE] FUNCTION occurrence in the masked text (any case, any whitespace or comment between the words;
 * a commented-out or quoted CREATE is not top level) must be exactly the admitted form
 * `CREATE FUNCTION <schema>.<name>(` or `CREATE OR REPLACE FUNCTION <schema>.<name>(` (uppercase, single spaces, no
 * space before the parenthesis), or this throws rather than silently skipping a definition. The signature ends at its
 * balanced ")"; the body is the dollar-quoted literal that starts immediately after the statement's single top-level
 * AS keyword (not merely the first literal, e.g. a SET option value); no AS, more than one, or a non-dollar body throws.
 * This is a conservative admitted-form check for these migrations, not a general SQL parser.
 */
export function functionDefinitions(sql: string): Array<{ fn: string; sig: string; body: string }> {
  const { mask, literals } = topLevelSql(sql);
  const out: Array<{ fn: string; sig: string; body: string }> = [];
  for (const q of mask.matchAll(/(?<![A-Za-z0-9_])create\s+(?:or\s+replace\s+)?function(?![A-Za-z0-9_])/giu)) {
    const at = q.index!;
    const m = /^CREATE (?:OR REPLACE )?FUNCTION ([a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*)\(/u.exec(sql.slice(at));
    if (!m || mask.slice(at, at + m[0].length) !== m[0]) throw new Error("unsupported SQL form: CREATE FUNCTION not in the admitted form");
    const open = at + m[0].length - 1;
    let depth = 0, close = -1;
    for (let j = open; j < mask.length; j++) { if (mask[j] === "(") depth++; else if (mask[j] === ")" && --depth === 0) { close = j; break; } }
    if (close < 0) throw new Error("unsupported SQL form: unbalanced function signature");
    const stmtEnd = mask.indexOf(";", close), header = mask.slice(close + 1, stmtEnd < 0 ? mask.length : stmtEnd);
    const as = [...header.matchAll(/(?<![A-Za-z0-9_])as(?![A-Za-z0-9_])/giu)];
    if (as.length !== 1) throw new Error(`unsupported SQL form: function without exactly one top-level AS (${m[1]})`);
    const after = close + 1 + as[0]!.index! + 2, start = after + /^\s*/u.exec(sql.slice(after))![0].length; // raw text: the literal itself is blank in the mask
    const body = literals.find((l) => l.start === start);
    if (!body) throw new Error(`unsupported SQL form: function without a dollar-quoted body after AS (${m[1]})`);
    // Every definition is parsed (admitted form, body binding); only the sessions schema is audited.
    if (m[1]!.startsWith("sessions.")) out.push({ fn: m[1]!, sig: m[1]! + sql.slice(open, close + 1), body: sql.slice(body.start + body.tag.length, body.end - body.tag.length) });
  }
  return out;
}

/**
 * The EXECUTABLE code of one function BODY (the text inside its own dollar quotes): every block comment (nested),
 * nested dollar-quoted literal ($x$ and $$, e.g. RAISE NOTICE text), single-quoted and E'' escape string is blanked,
 * except a plain lowercase literal such as 'erasure' (the class argument), kept verbatim; -- line comments are kept as
 * text (the marker lives there; HOLD_CALL refuses a call after "--"). Newlines kept. Unterminated forms throw.
 */
export function bodyCode(body: string): string {
  let out = "", i = 0;
  while (i < body.length) {
    const s = skipNonCode(body, i);
    if (!s) { out += body[i]; i++; continue; }
    const text = body.slice(i, s.end);
    out += s.kind === "line" ? text : s.kind === "string" && /^'[a-z_]+'$/u.test(text) ? text : blank(text);
    i = s.end;
  }
  return out;
}

/**
 * The EFFECTIVE body of every function defined from 062320 on (real top-level CREATE FUNCTION and CREATE OR REPLACE
 * statements only, later migrations replacing earlier ones, in migration order), mapped to the class its executable,
 * marked hold check names. A body with no executable check maps to "none" and one with several to "multiple", so a
 * later replacement that drops or duplicates its guard fails the comparison below. `sources` overrides the migration
 * files (negative tests).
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
 * in the body's executable code (bodyCode) on a line carrying the 062320 marker, with no "--" before the call on that
 * line. Returns the org argument and class of each.
 */
const HOLD_CALL = /^((?:(?!--)[^\n])*?)\bPERFORM sessions\.ingest_org_admission_hold_check\((.+?),'([a-z]+)'\);(?: END IF;)? -- 062320 org admission hold$/gmu;
function effectiveHoldCalls(latest: Map<string, string>): Map<string, Array<{ org: string; cls: string }>> {
  const out = new Map<string, Array<{ org: string; cls: string }>>();
  for (const [sig, body] of latest) out.set(sig, [...bodyCode(body).matchAll(HOLD_CALL)].map((m) => ({ org: m[2]!, cls: m[3]! })));
  return out;
}

const FORWARD = () => readdirSync("supabase/migrations").filter((f) => f.endsWith(".sql") && f >= "20261105062320").sort()
  .map((f) => [f, readFileSync(`supabase/migrations/${f}`, "utf8")] as const);
/** The effective bodies (latest real definition per exact signature, migration order from 062320), body text only. */
function effectiveBodies(sources?: ReadonlyArray<readonly [string, string]>): Map<string, string> {
  const latest = new Map<string, string>();
  for (const [, sql] of sources ?? FORWARD())
    for (const d of functionDefinitions(sql)) if (!d.fn.startsWith("sessions.ingest_org_admission_hold_")) latest.set(d.sig, d.body);
  return latest;
}
/** Every function name whose real definition in any forward migration from 062320 on carried the marker text (a later unguarded body stays in scope). */
let everMarkedCache: Set<string> | undefined;
const everMarked = { has: (fn: string) => (everMarkedCache ??= new Set<string>(FORWARD().flatMap(([, sql]) => functionDefinitions(sql))
  .filter((d) => /-- 062320 org admission hold$/mu.test(d.body)).map((d) => d.fn))).has(fn) };

test("every runtime-granted function is classified, and nothing else", () => {
  const granted = Object.entries(ACL).filter(([, g]) => g.some((x) => RUNTIME.includes(x.split(":")[0]!))).map(([s]) => s).sort();
  expect(Object.keys(ORG_ADMISSION_HOLD_CLASSES).sort()).toEqual(granted);
  expect(granted.length).toBeGreaterThan(80);
});

/** Checked functions a LATER forward migration introduced; pinned by hand, never derived from parsed bodies.
 *  The historical 062320 contract below excludes exactly these; the effective-body audit covers them. */
const POST_062320_CHECKED = new Map([["sessions.ingest_operator_runtime_begin_azure", "erasure"], ["sessions.ingest_publication_claim_origin", "publication"],
  ["sessions.ingest_owner_erase_begin_any", "erasure"]]);

test("every checked class carries exactly its check in the migration, once", () => {
  const bodies = checkedBodies();
  const want = new Map<string, string>();
  for (const [sig, c] of Object.entries(ORG_ADMISSION_HOLD_CLASSES)) {
    if (c.class === "unaffected" || POST_062320_CHECKED.has(c.via ?? name(sig))) continue;
    want.set(c.via ?? name(sig), c.class);
  }
  // An owner-checked body a later migration introduced is not in 062320's text either (the effective-body audit below covers it).
  for (const [fn, c] of Object.entries(ORG_ADMISSION_HOLD_OWNER_CHECKED)) if (!POST_062320_CHECKED.has(fn)) want.set(fn, c);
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
  // Two distinct functions (not overloads), each pinned by its exact signature: 174327 replaces the generic begin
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
  for (const [fn, cls] of POST_062320_CHECKED) expect([fn, wantedEffective().get(fn)]).toEqual([fn, cls]);
});

test("negative: dropping or misclassifying a later guard (Azure begin, replaced generic begin) is caught", () => {
  const files = readdirSync("supabase/migrations").filter((f) => f.endsWith(".sql") && f >= "20261105062320").sort()
    .map((f) => [f, readFileSync(`supabase/migrations/${f}`, "utf8")] as const);
  const AZ = "20261205174327_operator_azure_namespace.sql";
  const edit = (from: string, to: string, nth: 0 | 1, base: ReadonlyArray<readonly [string, string]> = files) => base.map(([f, sql]) => {
    if (f !== AZ) return [f, sql] as const;
    let i = -1; for (let k = 0; k <= nth; k++) i = sql.indexOf(from, i + 1);
    expect(i).toBeGreaterThan(-1);
    return [f, sql.slice(0, i) + to + sql.slice(i + from.length)] as const;
  });
  const MARK = "PERFORM sessions.ingest_org_admission_hold_check(p_org,'erasure'); -- 062320 org admission hold";
  const END_TAG = "END $runtime_begin$;";
  /** Remove the nth begin's real guard and put the marked call into a SET option literal just before its AS. */
  const setMeta = (nth: 0 | 1) => edit("SET search_path=pg_catalog,pg_temp AS $runtime_begin$", "SET search_path=pg_catalog,pg_temp SET application_name TO $auditmeta$\n" + MARK + "\n$auditmeta$ AS $runtime_begin$", nth, edit(MARK, "NULL;", nth));
  /** Remove the nth begin's real guard, then append `wrap(original definition)` at the end of 174327. */
  const appendCopy = (nth: 0 | 1, wrap: (definition: string) => string) => {
    const az = files.find(([f]) => f === AZ)![1];
    const starts = [az.indexOf("CREATE OR REPLACE FUNCTION sessions.ingest_operator_runtime_begin("), az.indexOf("CREATE FUNCTION sessions.ingest_operator_runtime_begin_azure(")];
    const start = starts[nth]!, end = az.indexOf(END_TAG, start) + END_TAG.length;
    expect(start).toBeGreaterThan(-1);
    const original = az.slice(start, end);
    return edit(MARK, "NULL;", nth).map(([f, sql]) => (f === AZ ? [f, sql + "\n" + wrap(original) + "\n"] as const : [f, sql] as const));
  };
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
    // The real guard removed and a whole commented-out (or quoted) copy of the original guarded definition appended:
    // not a real definition, so the effective body is the unguarded one.
    ["generic begin guard removed, guarded copy appended in a block comment", GENERIC, appendCopy(0, (d) => "/*\n" + d + "\n*/")],
    ["Azure begin guard removed, guarded copy appended in a block comment", AZURE, appendCopy(1, (d) => "/*\n" + d + "\n*/")],
    ["Azure begin guard removed, guarded copy appended in a dollar literal", AZURE, appendCopy(1, (d) => "SELECT $copy$" + d + "$copy$;")],
    // Digit-bearing dollar tags and double-quoted identifiers are not code either.
    ["generic begin call inside a digit-tag dollar literal", GENERIC, edit(MARK, "RAISE NOTICE $proof1$\n" + MARK + "\n$proof1$;", 0)],
    ["Azure begin call inside a digit-tag dollar literal", AZURE, edit(MARK, "RAISE NOTICE $proof1$\n" + MARK + "\n$proof1$;", 1)],
    ["generic begin call inside a double-quoted identifier", GENERIC, edit(MARK, 'PERFORM "\n' + MARK + '\n";', 0)],
    ["Azure begin call inside a double-quoted identifier", AZURE, edit(MARK, 'PERFORM "\n' + MARK + '\n";', 1)],
    // Body binding: a guarded literal in a SET option before AS, with the real body unguarded, is not the body.
    ["generic begin guard in a SET option literal, body unguarded", GENERIC, setMeta(0)],
    ["Azure begin guard in a SET option literal, body unguarded", AZURE, setMeta(1)],
  ] as const) {
    const classes = effectiveByName(sources).get(fn);
    expect([label, classes?.every((c) => c === wantedEffective().get(fn))]).toEqual([label, false]);
  }
  // A later unguarded replacement in a non-admitted spelling (lowercase, or a space before the parenthesis) must not be
  // silently ignored (which would keep the earlier guarded body effective): the audit refuses the whole input.
  for (const [label, rewrite] of [
    ["lowercase create", (d: string) => d.replace("CREATE OR REPLACE FUNCTION", "create or replace function")],
    ["space before the parenthesis", (d: string) => d.replace("ingest_operator_runtime_begin(", "ingest_operator_runtime_begin (")],
  ] as const) {
    const sources = appendCopy(0, (d) => rewrite(d.replace(MARK, "NULL;"))).map(([f, sql]) => [f, f === AZ ? sql.replace("NULL;", MARK) : sql] as const);
    expect([label, (() => { try { effectiveByName(sources); return "accepted"; } catch (e) { return (e as Error).message; } })()])
      .toEqual([label, "unsupported SQL form: CREATE FUNCTION not in the admitted form"]);
  }
});

test("lexer: only real top-level definitions count; comments, literals and non-plain strings are not code; unsupported forms refuse", () => {
  const fn = (body: string, name = "f") => `CREATE FUNCTION sessions.${name}(p_org text) RETURNS void LANGUAGE plpgsql AS $f$\nBEGIN\n${body}\nEND $f$;\n`;
  const code = (body: string) => bodyCode(functionDefinitions(fn(body))[0]!.body);
  expect(code("PERFORM g(p_org,'erasure'); -- m")).toContain("PERFORM g(p_org,'erasure'); -- m");
  expect(code("/* a /* b */ PERFORM x(); */ y();")).not.toContain("PERFORM");
  expect(code("RAISE NOTICE $n$\nPERFORM g(p_org,'erasure'); -- m\n$n$;")).not.toContain("PERFORM");
  expect(code("RAISE NOTICE $$\nPERFORM g(p_org,'erasure');\n$$;")).not.toContain("PERFORM");
  expect(code("RAISE NOTICE 'PERFORM g(p_org,''erasure'')';")).not.toContain("PERFORM");
  const esc = code("x := concat_ws(E'\\n', a); y := E'\\' PERFORM g()'; PERFORM f();");
  expect([esc.includes("PERFORM f();"), esc.includes("PERFORM g")]).toEqual([true, false]);
  expect(code("s := '/* not a comment'; PERFORM f();")).toContain("PERFORM f();");
  expect(code("x; -- /* not a comment\nPERFORM f();")).toContain("PERFORM f();");
  // Definitions: real ones only, exact signature with nested parentheses, body = the statement's own literal.
  expect(functionDefinitions(fn("NULL;", "a") + fn("NULL;", "b")).map((d) => d.sig)).toEqual(["sessions.a(p_org text)", "sessions.b(p_org text)"]);
  expect(functionDefinitions("CREATE OR REPLACE FUNCTION sessions.n(p numeric(10,2)) RETURNS int LANGUAGE sql AS $q$ select 1 $q$;")[0]!.sig).toBe("sessions.n(p numeric(10,2))");
  for (const hidden of ["/*\n" + fn("PERFORM g();") + "*/\n", "-- " + fn("PERFORM g();").replace(/\n/gu, " ") + "\n",
    "SELECT '" + fn("PERFORM g();").replace(/'/gu, "''") + "';\n", "DO $do$ BEGIN RAISE NOTICE '%', 1; END $do$;\nSELECT $t$" + fn("PERFORM g();") + "$t$;\n"])
    expect(functionDefinitions(hidden)).toEqual([]);
  // Outside the body is never code: the trailer after END $f$; is not part of the body.
  expect(functionDefinitions(fn("NULL;") + "\nPERFORM g(p_org,'erasure'); -- m\n")[0]!.body).not.toContain("PERFORM");
  expect(code("RAISE NOTICE $proof1$\nPERFORM g(p_org,'erasure');\n$proof1$;")).not.toContain("PERFORM");
  expect(code('PERFORM "x""\nPERFORM g(p_org,\'erasure\');\n";')).not.toContain("PERFORM g");
  expect(code("x := $1; PERFORM f();")).toContain("PERFORM f();");
  for (const bad of ["/* never closed", "$n$ never closed", "'never closed", "E'never closed", '"never closed']) expect(() => code(bad)).toThrow("unsupported SQL form");
  for (const quoted of ['CREATE FUNCTION "sessions".f() RETURNS void LANGUAGE sql AS $q$ select 1 $q$;', 'CREATE FUNCTION sessions."f"() RETURNS void LANGUAGE sql AS $q$ select 1 $q$;'])
    expect(() => functionDefinitions(quoted)).toThrow("not in the admitted form");
  for (const odd of ["create function sessions.f() RETURNS void LANGUAGE sql AS $q$ select 1 $q$;", "CREATE FUNCTION sessions.f () RETURNS void LANGUAGE sql AS $q$ select 1 $q$;",
    "CREATE  FUNCTION sessions.f() RETURNS void LANGUAGE sql AS $q$ select 1 $q$;", "CREATE OR\nREPLACE FUNCTION sessions.f() RETURNS void LANGUAGE sql AS $q$ select 1 $q$;",
    "CREATE /* c */ FUNCTION sessions.f() RETURNS void LANGUAGE sql AS $q$ select 1 $q$;"])
    expect(() => functionDefinitions(odd)).toThrow("not in the admitted form");
  // Another schema in the admitted form is parsed (body binding still enforced) but not audited.
  expect(functionDefinitions("CREATE OR REPLACE FUNCTION search_index.f(p text) RETURNS void LANGUAGE sql AS $q$ select 1 $q$;")).toEqual([]);
  expect(() => functionDefinitions("CREATE OR REPLACE FUNCTION search_index.f(p text) RETURNS void LANGUAGE sql AS 'select 1';")).toThrow("without a dollar-quoted body");
  // The body binds to the literal right after AS, not the first literal (a SET option value).
  const meta = functionDefinitions("CREATE FUNCTION sessions.f() RETURNS void LANGUAGE plpgsql SET application_name TO $meta$x$meta$ AS $b$ BODY $b$;");
  expect(meta.map((d) => d.body)).toEqual([" BODY "]);
  for (const noAs of ["CREATE FUNCTION sessions.f() RETURNS void LANGUAGE plpgsql $b$ x $b$;", "CREATE FUNCTION sessions.f() RETURNS void AS $a$ x $a$ AS $b$ y $b$;"])
    expect(() => functionDefinitions(noAs)).toThrow("exactly one top-level AS");
  expect(() => functionDefinitions("CREATE FUNCTION sessions.f() RETURNS int LANGUAGE sql AS 'select 1';")).toThrow("without a dollar-quoted body");
  expect(() => functionDefinitions("CREATE FUNCTION sessions.f(a int RETURNS int")).toThrow("unbalanced");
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
