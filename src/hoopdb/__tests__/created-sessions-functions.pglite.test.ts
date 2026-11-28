/**
 * createdSessionsFunctions against a live catalogue (PGlite). For each CREATE FUNCTION spelling, the parsed key is either
 * exactly the regprocedure key of the function that statement creates, or no catalogue key at all (under-credit, the
 * safe direction). It may never be another existing overload's key (over-credit). Overloads of the same name that
 * already exist are in the catalogue for every case. Plus: the real 062360 migration's parsed keys, after a full
 * migrate, are its live catalogue keys (the reader with its DEFAULTs included).
 */
import { afterAll, describe, expect, setDefaultTimeout, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { PGlite } from "@electric-sql/pglite";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { createdSessionsFunctions, pendingExecuteGrants } from "../migrate-guards.ts";
import { REPO_ROOT, applySupabaseSchema } from "../../session-ingest/__tests__/pglite-schema.ts";

setDefaultTimeout(300_000);
const open: PGlite[] = [];
afterAll(async () => { await Promise.all(open.map((d) => d.close())); });

const catalogue = async (db: PGlite) => new Set((await db.query<{ f: string }>(
  "SELECT p.oid::regprocedure::text f FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='sessions'")).rows.map((r) => r.f));

// Argument lists that PostgreSQL accepts. Every case is created next to existing overloads g(text) and g(text,integer).
const CASES = [
  "a text, b integer DEFAULT 1",
  "text, integer = 1",
  "a text DEFAULT 'x', b integer DEFAULT 1",
  "a text DEFAULT 'x,y', b integer DEFAULT 1",
  "a text DEFAULT '=', b integer DEFAULT 1",
  "a text DEFAULT 'a=b', b integer DEFAULT 1",
  "a text DEFAULT $$q,r$$, b integer DEFAULT 1",
  "a text DEFAULT E'it''s', b integer DEFAULT -1",
  "a text DEFAULT NULL::text, b integer DEFAULT 1",
  "a text = coalesce(null,'d'), b integer = 2",
  "a text DEFAULT '''', b integer DEFAULT 1",
  "a text\n DEFAULT\n NULL, b integer DEFAULT 1",
  "a text DEFAULT current_setting('x'), b integer DEFAULT 5",
  "a text DEFAULT '--', b integer DEFAULT 1",
  // hard-delete-owner's repro at 9db388ec: the balanced-paren scan closes the argument list at the quoted ')', and a
  // stripped DEFAULT then yielded "(text)", another existing overload's key.
  "a text DEFAULT ')', b integer DEFAULT 1",
  "a text DEFAULT '(', b integer DEFAULT 1",
  "a text DEFAULT $$)$$, b integer DEFAULT 1",
  // A double-quoted parameter name holding ')' also ends the balanced-paren scan early; the quotes are removed before
  // normalizing, so the truncated remainder must still name no catalogue signature.
  '"a)" text, b integer DEFAULT 1',
  '"text" text, b integer DEFAULT 1',
  // Pipeline (5a8970329576): both conditions together. The quoted name ends the scan at its ')', and the dequoted
  // prefix is itself a catalogue type ("text", "jsonb"), so a careless parser would credit g(text) or g(jsonb).
  '"text)" integer, b integer DEFAULT 1',
  '"jsonb)" integer, b integer DEFAULT 1',
  '"text," integer, b integer DEFAULT 1',
  "a text DEFAULT '/*', b integer DEFAULT 1",
  "a text DEFAULT 'x', b integer DEFAULT (1)",
  "a text, b integer DEFAULT 1, c jsonb DEFAULT '{}'::jsonb",
  "a text, c jsonb DEFAULT '{\"k\":1,\"j\":2}'::jsonb",
  "org text, workspace text, after_cursor jsonb DEFAULT NULL, page_size integer DEFAULT 512",
];

describe("createdSessionsFunctions, catalogue-backed", () => {
  test("every spelling parses to its own catalogue key or to no catalogue key: never another overload", async () => {
    const db = new PGlite();
    open.push(db);
    await db.exec("CREATE SCHEMA sessions");
    for (const [i, c] of CASES.entries()) {
      const name = `sessions.g${i}`;
      // The overloads an over-credit could name: same name, one and two arguments, created first.
      await db.exec(`CREATE FUNCTION ${name}(a text) RETURNS void LANGUAGE sql AS 'SELECT'; CREATE FUNCTION ${name}(a jsonb) RETURNS void LANGUAGE sql AS 'SELECT';`);
      const sql = `CREATE FUNCTION ${name}(${c}) RETURNS void LANGUAGE sql AS 'SELECT';`;
      const before = await catalogue(db);
      await db.exec(sql);
      const own = [...(await catalogue(db))].filter((k) => !before.has(k));
      expect([c, own.length]).toEqual([c, 1]);
      const all = await catalogue(db);
      for (const k of createdSessionsFunctions([sql])) {
        // Exactly the created function, or nothing the catalogue knows.
        expect([c, k === own[0] || !all.has(k)]).toEqual([c, true]);
      }
    }
  });

  test("GRANT targets too: a quoted parameter name in a GRANT signature credits its own key or nothing, never another overload", async () => {
    const db = new PGlite();
    open.push(db);
    await db.exec("CREATE SCHEMA sessions; CREATE ROLE grant_probe;");
    // hard-delete-owner (ae668e917048): GRANT parsing has the same quoted-name hazard as CREATE.
    const GRANTS = [
      ['k1', '"text)" integer'], ['k2', '"jsonb)" integer'], ['k3', '"text," integer, b integer'],
      ['k4', 'a text'], ['k5', 'a text, b integer'],
    ] as const;
    for (const [name, sig] of GRANTS) {
      // Overloads an over-split or truncated key could name: (text), (jsonb), and (text,integer,integer), which is what a
      // comma inside a quoted name ("text,") splits (integer,integer) into.
      await db.exec(`CREATE FUNCTION sessions.${name}(a text) RETURNS void LANGUAGE sql AS 'SELECT';
        CREATE FUNCTION sessions.${name}(a jsonb) RETURNS void LANGUAGE sql AS 'SELECT';
        CREATE FUNCTION sessions.${name}(a text, b integer, c integer) RETURNS void LANGUAGE sql AS 'SELECT';`);
      await db.exec(`CREATE FUNCTION sessions.${name}(${sig}) RETURNS void LANGUAGE sql AS 'SELECT';`).catch(() => {}); // k4: already exists
      const grant = `GRANT EXECUTE ON FUNCTION sessions.${name}(${sig}) TO grant_probe;`;
      await db.exec(grant);
      // The one function PostgreSQL resolved for that GRANT.
      const granted = (await db.query<{ f: string }>(`SELECT p.oid::regprocedure::text f FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
        WHERE n.nspname='sessions' AND p.proname=$1 AND has_function_privilege('grant_probe', p.oid, 'EXECUTE')
          AND EXISTS(SELECT 1 FROM aclexplode(p.proacl) x WHERE x.grantee='grant_probe'::regrole)`, [name])).rows.map((r) => r.f);
      expect([sig, granted.length]).toEqual([sig, 1]);
      const all = await catalogue(db);
      for (const g of pendingExecuteGrants([grant])) {
        const k = g.slice(0, g.lastIndexOf(" "));
        expect([sig, k === granted[0] || !all.has(k)]).toEqual([sig, true]);
      }
      // Quote-free signatures are still credited exactly.
      if (!/["'$]/u.test(sig)) expect([sig, [...pendingExecuteGrants([grant])]]).toEqual([sig, [`${granted[0]} grant_probe:EXECUTE`]]);
    }
  });

  test("a CREATE head inside SQL data (a literal, a function body, a comment) creates nothing and is never credited", async () => {
    const db = new PGlite();
    open.push(db);
    await db.exec("CREATE SCHEMA sessions");
    // hard-delete-owner (629a97900cac, route B): DEFAULT stripping turned a literal's CREATE into a real-looking key.
    const sqls = [
      "CREATE FUNCTION sessions.literal_container() RETURNS text LANGUAGE sql AS $body$ SELECT 'CREATE FUNCTION sessions.phantom(p text DEFAULT NULL) RETURNS void' $body$;",
      "CREATE FUNCTION sessions.body_container() RETURNS void LANGUAGE plpgsql AS $b$ BEGIN PERFORM 1; END $b$; -- CREATE FUNCTION sessions.phantom2(p text) RETURNS void",
      "/* CREATE FUNCTION sessions.phantom3(p text) */ CREATE FUNCTION sessions.after_comment(p text) RETURNS void LANGUAGE sql AS 'SELECT';",
      "CREATE FUNCTION sessions.e_literal() RETURNS text LANGUAGE sql AS $q$ SELECT E'it\\'s CREATE FUNCTION sessions.phantom4(p text) RETURNS void' $q$;",
    ];
    for (const sql of sqls) {
      const before = await catalogue(db);
      await db.exec(sql);
      const created = [...(await catalogue(db))].filter((k) => !before.has(k));
      // Exactly what PostgreSQL created, nothing more: no phantom key, even one that would be well formed.
      expect([sql.slice(0, 60), [...createdSessionsFunctions([sql])].sort()]).toEqual([sql.slice(0, 60), created.sort()]);
    }
    for (const p of ["phantom", "phantom2", "phantom3", "phantom4"]) expect((await catalogue(db)).has(`sessions.${p}(text)`)).toBe(false);
  });

  test("GRANT route A: a quoted parameter name holding '=' credits its own key or nothing, never the other overload", async () => {
    const db = new PGlite();
    open.push(db);
    await db.exec(`CREATE SCHEMA sessions; CREATE ROLE receiver;
      CREATE FUNCTION sessions.h(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.h("text=label" integer) RETURNS void LANGUAGE sql AS 'SELECT';`);
    const grant = 'GRANT EXECUTE ON FUNCTION sessions.h("text=label" integer) TO receiver;';
    await db.exec(grant);
    const granted = (await db.query<{ f: string }>(`SELECT p.oid::regprocedure::text f FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
      WHERE n.nspname='sessions' AND EXISTS(SELECT 1 FROM aclexplode(p.proacl) x WHERE x.grantee='receiver'::regrole)`)).rows.map((r) => r.f);
    expect(granted).toEqual(["sessions.h(integer)"]);
    const all = await catalogue(db);
    for (const g of pendingExecuteGrants([grant])) { const k = g.slice(0, g.lastIndexOf(" ")); expect([k, k === granted[0] || !all.has(k)]).toEqual([k, true]); }
    expect([...pendingExecuteGrants([grant])].some((g) => g.startsWith("sessions.h(text) "))).toBe(false);
  });

  test("GRANT lexical context: credited only where the migration runs it (top level, a statement in a top-level DO), never from text", async () => {
    const db = new PGlite();
    open.push(db);
    await db.exec(`CREATE SCHEMA sessions; CREATE ROLE gr;
      CREATE FUNCTION sessions.t1(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.t2(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.t3(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.t4(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.t5(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.t6(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.t7(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.t8(a text) RETURNS void LANGUAGE sql AS 'SELECT';`);
    // d5 (299835d8d97e): a GRANT that appears only as text must not become an expected grant.
    const migration = `
      GRANT EXECUTE ON FUNCTION sessions.t1(text) TO gr;
      DO $g$ BEGIN EXECUTE 'GRANT EXECUTE ON FUNCTION sessions.t2(text) TO gr'; END $g$;
      DO $g$ BEGIN GRANT EXECUTE ON FUNCTION sessions.t3(text) TO gr; END $g$;
      CREATE FUNCTION sessions.later() RETURNS void LANGUAGE plpgsql AS $f$ BEGIN GRANT EXECUTE ON FUNCTION sessions.t4(text) TO gr; END $f$;
      CREATE FUNCTION sessions.later2() RETURNS void LANGUAGE plpgsql AS $f$ BEGIN DO $d$ BEGIN EXECUTE 'GRANT EXECUTE ON FUNCTION sessions.t5(text) TO gr'; END $d$; END $f$;
      SELECT 'GRANT EXECUTE ON FUNCTION sessions.t6(text) TO gr;';
      -- GRANT EXECUTE ON FUNCTION sessions.t6(text) TO gr;
      DO $g$ BEGIN
        EXECUTE $c$CREATE FUNCTION sessions.inner_fn() RETURNS void LANGUAGE plpgsql AS $i$ BEGIN GRANT EXECUTE ON FUNCTION sessions.t7(text) TO gr; END $i$$c$;
        RAISE NOTICE 'GRANT EXECUTE ON FUNCTION sessions.t8(text) TO gr;';
      END $g$;`;
    await db.exec(migration);
    const applied = (await db.query<{ f: string }>(`SELECT p.oid::regprocedure::text f FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
      WHERE n.nspname='sessions' AND EXISTS(SELECT 1 FROM aclexplode(p.proacl) x WHERE x.grantee='gr'::regrole) ORDER BY 1`)).rows.map((r) => `${r.f} gr:EXECUTE`);
    expect(applied).toEqual(["sessions.t1(text) gr:EXECUTE", "sessions.t2(text) gr:EXECUTE", "sessions.t3(text) gr:EXECUTE"]);
    // Credited: the top-level GRANT (t1) and the GRANT statement in a top-level DO (t3, the form the real tree uses).
    // t2, a GRANT inside an EXECUTE string, is applied but not parsed (its role reads "gr'"): an under-credit, the safe
    // direction, unchanged from before. t4 (a function body), t5 (a DO nested in a function body), t6 (a literal, a
    // comment), and, inside a top-level DO, t7 (the body of a function the DO creates) and t8 (a RAISE NOTICE string)
    // are text only and never credited (d5 6689ef84780c).
    const credited = [...pendingExecuteGrants([migration])].sort();
    expect(credited).toEqual(["sessions.t1(text) gr:EXECUTE", "sessions.t3(text) gr:EXECUTE"]);
    for (const g of credited) expect(applied).toContain(g);
  });

  test("real migrations keep their executed grants: a top-level DO-block GRANT (043900) and a top-level GRANT", () => {
    const g = pendingExecuteGrants([readFileSync(join(REPO_ROOT, "supabase/migrations/20261105043900_session_consumer_function_grants.sql"), "utf8")]);
    expect(g.has("sessions.canonical_remote(text) search_consumer_runtime:EXECUTE")).toBe(true);
    expect(g.has("sessions.lock_repo_catalog(text) search_consumer_runtime:EXECUTE")).toBe(true);
    const top = pendingExecuteGrants([readFileSync(join(REPO_ROOT, "supabase/migrations/20261105050000_operator_session_erase.sql"), "utf8")]);
    expect(top.has("sessions.ingest_operator_erase_receipt(text,text,text,text) bulls96_session_ingest:EXECUTE")).toBe(true);
  });

  test("DO grants are credited only in the straight-line form; untaken branches, loops, handlers and Unicode-tagged data are not", async () => {
    const db = new PGlite();
    open.push(db);
    await db.exec("CREATE SCHEMA sessions; CREATE ROLE dg;");
    for (let i = 1; i <= 9; i++) await db.exec(`CREATE FUNCTION sessions.d${i}(a text) RETURNS void LANGUAGE sql AS 'SELECT';`);
    // Pipeline (c20cdfd198c4): only provably executed forms; d5 (6689ef84780c): data inside a DO.
    const migration = `
      DO $g$ BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dg') THEN RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'absent'; END IF;
        GRANT EXECUTE ON FUNCTION sessions.d1(text) TO dg;
      END $g$;
      DO $g$ BEGIN IF false THEN GRANT EXECUTE ON FUNCTION sessions.d2(text) TO dg; END IF; END $g$;
      DO $g$ BEGIN IF true THEN GRANT EXECUTE ON FUNCTION sessions.d3(text) TO dg; END IF; END $g$;
      DO $g$ BEGIN FOR i IN 1..0 LOOP GRANT EXECUTE ON FUNCTION sessions.d4(text) TO dg; END LOOP; END $g$;
      DO $g$ BEGIN GRANT EXECUTE ON FUNCTION sessions.d5(text) TO dg; RAISE EXCEPTION 'undo'; EXCEPTION WHEN others THEN NULL; END $g$;
      DO $g$ BEGIN RETURN; GRANT EXECUTE ON FUNCTION sessions.d6(text) TO dg; END $g$;
      DO $g$ BEGIN RAISE NOTICE 'GRANT EXECUTE ON FUNCTION sessions.d7(text) TO dg;'; END $g$;
      DO $block$ BEGIN PERFORM 'GRANT EXECUTE ON FUNCTION sessions.d7(p text DEFAULT NULL) TO dg;'; END $block$;
      DO $é$ BEGIN PERFORM 1; END $é$;
      CREATE FUNCTION sessions.ret() RETURNS text LANGUAGE sql AS $r$ SELECT 'GRANT EXECUTE ON FUNCTION sessions.d8(text) TO dg;' $r$;
      DO $g$ DECLARE n int := 1; BEGIN GRANT EXECUTE ON FUNCTION sessions.d9(text) TO dg; END $g$;`;
    await db.exec(migration);
    const applied = (await db.query<{ f: string }>(`SELECT p.oid::regprocedure::text f FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
      WHERE n.nspname='sessions' AND EXISTS(SELECT 1 FROM aclexplode(p.proacl) x WHERE x.grantee='dg'::regrole) ORDER BY 1`)).rows.map((r) => `${r.f} dg:EXECUTE`);
    // d1 (a guard then a GRANT), d3 (a taken IF) and d9 (DECLARE then a GRANT) changed the ACL.
    expect(applied).toEqual(["sessions.d1(text) dg:EXECUTE", "sessions.d3(text) dg:EXECUTE", "sessions.d9(text) dg:EXECUTE"]);
    // Credited: only the straight-line forms d1 and d9, each applied. d3 is applied but in an IF: conservatively not
    // credited (under-credit). d2/d4/d6 never ran, d5 was rolled back by its handler, d7/d8 are data: never credited.
    const credited = [...pendingExecuteGrants([migration])].sort();
    expect(credited).toEqual(["sessions.d1(text) dg:EXECUTE", "sessions.d9(text) dg:EXECUTE"]);
    for (const g of credited) expect(applied).toContain(g);
  });

  test("a Unicode dollar tag is a dollar quote: a CREATE inside it creates nothing and is never credited", async () => {
    const db = new PGlite();
    open.push(db);
    await db.exec("CREATE SCHEMA sessions");
    // hard-delete-owner (336cd53d89fd): $é$ is a valid tag; the ASCII-only lexer let the body through.
    const sql = "CREATE FUNCTION sessions.unicode_container() RETURNS void LANGUAGE plpgsql AS $é$ BEGIN CREATE FUNCTION sessions.phantom_unicode(p text DEFAULT NULL) RETURNS void LANGUAGE sql AS 'SELECT'; END $é$;";
    const before = await catalogue(db);
    await db.exec(sql);
    const created = [...(await catalogue(db))].filter((k) => !before.has(k));
    expect([...createdSessionsFunctions([sql])]).toEqual(created);
    expect(created).toEqual(["sessions.unicode_container()"]);
  });

  test("dollar tags as PostgreSQL lexes them (any non-ASCII character): a CREATE inside never credits a phantom", async () => {
    const db = new PGlite();
    open.push(db);
    await db.exec("CREATE SCHEMA sessions");
    // hard-delete-owner (aed839b2739a): e + U+0301 and U+1F4A9 tags are valid, and ASCII/letter-only tag rules let
    // the body through. Code points are built at run time so the test file stays ASCII.
    const tags = [
      String.fromCodePoint(0xe9),
      "e" + String.fromCodePoint(0x301),
      String.fromCodePoint(0x1f4a9),
      "a" + String.fromCodePoint(0xa0) + "b",
      String.fromCodePoint(0xe9) + "1",
    ];
    for (const [i, tag] of tags.entries()) {
      const sql = `CREATE FUNCTION sessions.uc${i}() RETURNS void LANGUAGE plpgsql AS $${tag}$ BEGIN CREATE FUNCTION sessions.up${i}(p text DEFAULT NULL) RETURNS void LANGUAGE sql AS 'SELECT'; END $${tag}$;`;
      const before = await catalogue(db);
      await db.exec(sql); // PostgreSQL accepts the tag
      const created = [...(await catalogue(db))].filter((k) => !before.has(k));
      const id = [...tag].map((c) => c.codePointAt(0)!.toString(16)).join("+");
      expect([id, created]).toEqual([id, [`sessions.uc${i}()`]]);
      expect([id, [...createdSessionsFunctions([sql])]]).toEqual([id, created]);
    }
  });

  test("GRANT quoted-identifier case: a quoted mixed-case role, schema or function is never credited as its folded spelling", async () => {
    const db = new PGlite();
    open.push(db);
    // Pipeline (77017fd000a1) and d5 (27623d18c3ab): quoted identifiers are case-sensitive; folding "Receiver" to
    // receiver credited a different role. Only a quoted segment that is already lower case may be dequoted.
    await db.exec(`CREATE SCHEMA sessions; CREATE SCHEMA "Sessions";
      CREATE ROLE receiver; CREATE ROLE "Receiver"; CREATE ROLE role_b; CREATE ROLE "Role_B";
      CREATE FUNCTION sessions.h(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions."H"(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION "Sessions".h(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.two(a integer) RETURNS void LANGUAGE sql AS 'SELECT';
      REVOKE ALL ON FUNCTION sessions.h(text), sessions."H"(text), "Sessions".h(text), sessions.two(integer) FROM PUBLIC;`);
    const priv = async (role: string, fn: string) =>
      (await db.query<{ p: boolean }>("SELECT has_function_privilege($1, $2::regprocedure, 'EXECUTE') p", [role, fn])).rows[0]!.p;
    const cases: Array<[string, string[]]> = [
      // Uncredited: each names an object other than its lower-case folded spelling.
      ['GRANT EXECUTE ON FUNCTION sessions.h(text) TO "Receiver";', []],
      ['GRANT EXECUTE ON FUNCTION "Sessions".h(text) TO receiver;', []],
      ['GRANT EXECUTE ON FUNCTION sessions."H"(text) TO receiver;', []],
      ['GRANT EXECUTE ON FUNCTION "sessions"."two"(integer) TO "Role_B";', []],
      // Credited: quoted segments already lower case, and unquoted names (which PostgreSQL folds itself).
      ['GRANT EXECUTE ON FUNCTION "sessions"."two"(integer) TO "role_b";', ["sessions.two(integer) role_b:EXECUTE"]],
      ['GRANT EXECUTE ON FUNCTION Sessions.H(Text) TO Receiver;', ["sessions.h(text) receiver:EXECUTE"]],
    ];
    for (const [grant, want] of cases) expect([grant, [...pendingExecuteGrants([grant])].sort()]).toEqual([grant, want]);
    // The live ACL: the mixed-case grants changed the quoted objects only, never their folded namesakes.
    for (const [grant] of cases.slice(0, 4)) await db.exec(grant);
    expect(await priv("Receiver", "sessions.h(text)")).toBe(true);
    expect(await priv("receiver", "sessions.h(text)")).toBe(false);
    expect(await priv("receiver", '"Sessions".h(text)')).toBe(true);
    expect(await priv("receiver", 'sessions."H"(text)')).toBe(true);
    expect(await priv("Role_B", "sessions.two(integer)")).toBe(true);
    expect(await priv("role_b", "sessions.two(integer)")).toBe(false);
    // The credited positives are exactly what PostgreSQL grants.
    for (const [grant] of cases.slice(4)) await db.exec(grant);
    expect(await priv("role_b", "sessions.two(integer)")).toBe(true);
    expect(await priv("receiver", "sessions.h(text)")).toBe(true);
  });

  test("unquoted names fold ASCII A-Z only, as PostgreSQL does: a Kelvin sign role or function is never credited as k", async () => {
    const db = new PGlite();
    open.push(db);
    // Pipeline (76654780c3bb): JS toLowerCase folds U+212A KELVIN SIGN to ASCII "k"; PostgreSQL does not, so the
    // unquoted name names a different role or function. Built at run time so this file stays ASCII.
    const KV = String.fromCodePoint(0x212a);
    await db.exec(`CREATE SCHEMA sessions; CREATE ROLE k; CREATE ROLE ${KV}; CREATE ROLE receiver;
      CREATE FUNCTION sessions.k(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.${KV}(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.h(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      REVOKE ALL ON FUNCTION sessions.k(text), sessions.${KV}(text), sessions.h(text) FROM PUBLIC;`);
    const priv = async (role: string, fn: string) =>
      (await db.query<{ p: boolean }>("SELECT has_function_privilege($1, $2::regprocedure, 'EXECUTE') p", [role, fn])).rows[0]!.p;
    // A grant to the Kelvin role, and a grant on the Kelvin function: both are credited as nothing.
    const toRole = `GRANT EXECUTE ON FUNCTION sessions.h(text) TO ${KV};`;
    const onFn = `GRANT EXECUTE ON FUNCTION sessions.${KV}(text) TO receiver;`;
    expect([...pendingExecuteGrants([toRole])]).toEqual([]);
    expect([...pendingExecuteGrants([onFn])]).toEqual([]);
    await db.exec(toRole);
    await db.exec(onFn);
    // The live ACL: the Kelvin grants reached the Kelvin objects only, never k.
    expect(await priv(KV, "sessions.h(text)")).toBe(true);
    expect(await priv("k", "sessions.h(text)")).toBe(false);
    expect(await priv("receiver", `sessions.${KV}(text)`)).toBe(true);
    expect(await priv("receiver", "sessions.k(text)")).toBe(false);
    // CREATE side: a Kelvin-named function is not credited as sessions.k(text).
    const create = `CREATE FUNCTION sessions.${KV}2(a text) RETURNS void LANGUAGE sql AS 'SELECT';`;
    await db.exec(create);
    expect([...createdSessionsFunctions([create])]).not.toContain("sessions.k2(text)");
    // Unquoted ASCII upper case still folds, exactly as PostgreSQL folds it.
    expect([...pendingExecuteGrants(["GRANT EXECUTE ON FUNCTION SESSIONS.H(TEXT) TO RECEIVER;"])]).toEqual(["sessions.h(text) receiver:EXECUTE"]);
  });

  test("non-ASCII in a GRANT statement or CREATE head credits nothing: U+00A0 is an identifier character in PostgreSQL", async () => {
    const db = new PGlite();
    open.push(db);
    // Pipeline (252482689513394176) / hard-delete-owner (ea415c0a3b0d): JS \s and trim() drop U+00A0, PostgreSQL keeps
    // it as part of the identifier, so "receiver<NBSP>" is a different role. Built at run time so the file stays ASCII.
    const NB = String.fromCodePoint(0xa0);
    await db.exec(`CREATE SCHEMA sessions; CREATE ROLE receiver; CREATE ROLE receiver${NB};
      CREATE FUNCTION sessions.h(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.f${NB}(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      CREATE FUNCTION sessions.f(a text) RETURNS void LANGUAGE sql AS 'SELECT';
      REVOKE ALL ON FUNCTION sessions.h(text), sessions.f${NB}(text), sessions.f(text) FROM PUBLIC;`);
    const priv = async (role: string, fn: string) =>
      (await db.query<{ p: boolean }>("SELECT has_function_privilege($1, $2::regprocedure, 'EXECUTE') p", [role, fn])).rows[0]!.p;
    const toNbRole = `GRANT EXECUTE ON FUNCTION sessions.h(text) TO receiver${NB};`;
    const onNbFn = `GRANT EXECUTE ON FUNCTION sessions.f${NB}(text) TO receiver;`;
    expect([...pendingExecuteGrants([toNbRole])]).toEqual([]);
    expect([...pendingExecuteGrants([onNbFn])]).toEqual([]);
    await db.exec(toNbRole);
    await db.exec(onNbFn);
    // The live ACL: each reached only its NBSP-named object, never the ASCII namesake.
    expect(await priv(`receiver${NB}`, "sessions.h(text)")).toBe(true);
    expect(await priv("receiver", "sessions.h(text)")).toBe(false);
    expect(await priv("receiver", `sessions."f${NB}"(text)`)).toBe(true);
    expect(await priv("receiver", "sessions.f(text)")).toBe(false);
    // CREATE side: a head whose name ends in U+00A0 creates "g<NBSP>", never credited as sessions.g(text).
    const create = `CREATE FUNCTION sessions.g${NB}(a text) RETURNS void LANGUAGE sql AS 'SELECT';`;
    await db.exec(create);
    expect([...createdSessionsFunctions([create])]).toEqual([]);
    // ASCII statements are unaffected.
    expect([...pendingExecuteGrants(["GRANT EXECUTE ON FUNCTION sessions.h(text) TO receiver;"])]).toEqual(["sessions.h(text) receiver:EXECUTE"]);
  });

  test("the defaults without quotes are credited exactly (the case the DEFAULT strip exists for)", async () => {
    const db = new PGlite();
    open.push(db);
    await db.exec("CREATE SCHEMA sessions");
    for (const [i, c] of ["a text, b integer DEFAULT 1", "text, integer = 1", "a text DEFAULT NULL::text, b integer DEFAULT 1",
      "org text, workspace text, after_cursor jsonb DEFAULT NULL, page_size integer DEFAULT 512"].entries()) {
      const sql = `CREATE FUNCTION sessions.h${i}(${c}) RETURNS void LANGUAGE sql AS 'SELECT';`;
      await db.exec(sql);
      const own = (await db.query<{ f: string }>(`SELECT 'sessions.h${i}'::regproc::regprocedure::text f`)).rows[0]!.f;
      expect([c, [...createdSessionsFunctions([sql])]]).toEqual([c, [own]]);
    }
  });

  test("the real 062360 migration: every parsed key is a live catalogue key after a full migrate (the reader included)", async () => {
    const db = new PGlite({ extensions: { btree_gin, pg_trgm } });
    open.push(db);
    await applySupabaseSchema(db, {});
    const live = await catalogue(db);
    const parsed = [...createdSessionsFunctions([readFileSync(join(REPO_ROOT, "supabase/migrations/20261105062360_session_erasure_replay_manifest.sql"), "utf8")])];
    expect(parsed).toContain("sessions.session_erasure_replay_read(text,text,text,text,jsonb,integer)");
    for (const k of parsed) expect([k, live.has(k)]).toEqual([k, true]);
  });
});
