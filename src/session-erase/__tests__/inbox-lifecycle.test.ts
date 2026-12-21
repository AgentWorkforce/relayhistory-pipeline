/** The inbox lifecycle rule (inbox-lifecycle.ts) over the ONE hardened parser (selfhost-eraser.ts lifecycleRules). */
import { describe, expect, test } from "bun:test";
import type { LifecycleRead } from "../../migration/neon-s3-erasure/eraser.ts";
import { countDeadLetterMarkers, inboxLifecycleState, inboxPrefixes, isExactInboxRule } from "../inbox-lifecycle.ts";
import { assertNoExpiryUnderRoot, SessionEraseRefused } from "../selfhost-eraser.ts";

const ROOT = "96bulls";
const ncv = (days: string) => `<NoncurrentVersionExpiration><NoncurrentDays>${days}</NoncurrentDays></NoncurrentVersionExpiration>`;
const rule = (filter: string, actions = ncv("1"), status = "Enabled") => `<Rule><ID>r</ID>${filter}<Status>${status}</Status>${actions}</Rule>`;
const config = (...rules: string[]) => `<?xml version="1.0" encoding="UTF-8"?><LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${rules.join("")}</LifecycleConfiguration>`;
const inbox = `<Filter><Prefix>${ROOT}/.admission-inbox/</Prefix></Filter>`;
const upload = `<Filter><Prefix>${ROOT}/.upload-inbox/</Prefix></Filter>`;
const abortAll = `<Rule><ID>abort</ID><Filter></Filter><Status>Enabled</Status><AbortIncompleteMultipartUpload><DaysAfterInitiation>7</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule>`;
const read = (xml: string): LifecycleRead => ({ status: "rules", xml });
const state = (xml: string) => inboxLifecycleState(read(xml), ROOT);
/** The summary-sentinel preflight's verdict, with (scoped) or without the inbox exemption. */
const preflight = (xml: string, scoped: boolean) => {
  try { assertNoExpiryUnderRoot(read(xml), ROOT, scoped ? { exempt: (r) => isExactInboxRule(r, ROOT) } : {}); return "ok"; }
  catch (e) { return (e as SessionEraseRefused).code; }
};
const DOCUMENTED = config(abortAll, rule(inbox), rule(upload));
const STAGING_TODAY = config(abortAll, `<Rule><ID>expire-noncurrent-versions</ID><Filter></Filter><Status>Enabled</Status>${ncv("30")}</Rule>`);

describe("the documented configuration and the sentinel preflight agree", () => {
  test("the two exact inbox rules (plus a bucket-wide abort-multipart rule) pass BOTH checks on a scoped install", () => {
    expect(inboxPrefixes(ROOT)).toEqual([`${ROOT}/.admission-inbox/`, `${ROOT}/.upload-inbox/`]);
    expect(state(DOCUMENTED)).toBe("covered");
    expect(preflight(DOCUMENTED, true)).toBe("ok");
    // Without the scoped exemption the preflight still refuses them (a global install is unchanged).
    expect(preflight(DOCUMENTED, false)).toBe("lifecycle_expires_key_root");
  });

  test("staging's bucket-wide 30-day noncurrent rule fails both checks, with or without the inbox rules", () => {
    expect(state(STAGING_TODAY)).toBe("missing");
    expect(preflight(STAGING_TODAY, true)).toBe("lifecycle_expires_key_root");
    const both = config(abortAll, `<Rule><ID>expire-noncurrent-versions</ID><Filter></Filter><Status>Enabled</Status>${ncv("30")}</Rule>`, rule(inbox), rule(upload));
    expect(state(both)).toBe("missing");
    expect(preflight(both, true)).toBe("lifecycle_expires_key_root");
  });
});

describe("inboxLifecycleState: exact scope, NoncurrentDays 1", () => {
  test("covered: the legacy rule-level prefix and the <And>-with-only-a-prefix forms; rules outside the key root", () => {
    expect(state(config(rule(`<Filter><And><Prefix>${ROOT}/.admission-inbox/</Prefix></And></Filter>`), rule(`<Prefix>${ROOT}/.upload-inbox/</Prefix>`)))).toBe("covered");
    expect(state(config(rule(inbox), rule(upload), rule(`<Filter><Prefix>logs/</Prefix></Filter>`, "<Expiration><Days>3</Days></Expiration>")))).toBe("covered");
  });

  test("missing: a prefix without its rule, no configuration, a disabled rule", () => {
    expect(state(config(rule(inbox)))).toBe("missing");
    expect(state(config())).toBe("missing");
    expect(inboxLifecycleState({ status: "none" }, ROOT)).toBe("missing");
    expect(state(config(rule(inbox, ncv("1"), "Disabled"), rule(upload)))).toBe("missing");
  });

  test("missing: any day count but 1, newer noncurrent versions kept, or a current-version expiry on the inbox rule", () => {
    for (const days of ["0", "2", "7", "30"]) expect(state(config(rule(inbox, ncv(days)), rule(upload)))).toBe("missing");
    expect(state(config(rule(inbox, "<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays><NewerNoncurrentVersions>3</NewerNoncurrentVersions></NoncurrentVersionExpiration>"), rule(upload)))).toBe("missing");
    expect(state(config(rule(inbox, `${ncv("1")}<Expiration><Days>14</Days></Expiration>`), rule(upload)))).toBe("missing");
    expect(state(config(rule(inbox, `${ncv("1")}<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>`), rule(upload)))).toBe("missing");
  });

  test("missing: a broader or narrower prefix, a tag or size condition, or ANY other expiring rule touching the key root", () => {
    expect(state(config(rule(`<Filter><Prefix>${ROOT}/.</Prefix></Filter>`)))).toBe("missing");
    expect(state(config(rule(`<Filter><Prefix>${ROOT}/.admission-inbox/org-a/</Prefix></Filter>`), rule(upload)))).toBe("missing");
    expect(state(config(rule(`<Filter><And><Prefix>${ROOT}/.admission-inbox/</Prefix><Tag><Key>k</Key><Value>v</Value></Tag></And></Filter>`), rule(upload)))).toBe("missing");
    expect(state(config(rule(`<Filter><And><Prefix>${ROOT}/.admission-inbox/</Prefix><ObjectSizeGreaterThan>1</ObjectSizeGreaterThan></And></Filter>`), rule(upload)))).toBe("missing");
    for (const f of ["<Filter></Filter>", "<Filter/>", "<Filter><Prefix></Prefix></Filter>", "", `<Filter><Prefix>${ROOT}/</Prefix></Filter>`,
      `<Filter><Prefix>${ROOT}/org-a/</Prefix></Filter>`, `<Filter><Prefix>${ROOT}/.ledger/</Prefix></Filter>`, `<Filter><Tag><Key>k</Key><Value>v</Value></Tag></Filter>`, `<Filter><Prefix>9</Prefix></Filter>`])
      for (const action of [ncv("30"), "<Expiration><Days>30</Days></Expiration>", "<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>"]) {
        const xml = config(rule(inbox), rule(upload), rule(f, action));
        expect(state(xml)).toBe("missing");
        expect(preflight(xml, true)).toBe("lifecycle_expires_key_root");
      }
  });

  test("unreadable: a failed read, a malformed document, and the review's parser-bypass forms", () => {
    expect(inboxLifecycleState({ status: "unreadable", code: "s3_403" }, ROOT)).toBe("unreadable");
    expect(state("<Error><Code>AccessDenied</Code></Error>")).toBe("unreadable");
    const extra = (body: string) => config(rule(inbox), rule(upload), body);
    // A comment or CDATA hiding a key-root prefix, a namespace-prefixed rule, duplicate Status, two prefixes.
    expect(state(extra(`<Rule><ID>x</ID><Filter><Prefix><![CDATA[${ROOT}/]]></Prefix></Filter><Status>Enabled</Status>${ncv("30")}</Rule>`))).toBe("unreadable");
    expect(state(extra(`<!-- c --><Rule><ID>x</ID><Filter><Prefix>${ROOT}/</Prefix></Filter><Status>Enabled</Status>${ncv("30")}</Rule>`))).toBe("unreadable");
    expect(state(extra(`<s3:Rule><ID>x</ID><Status>Enabled</Status>${ncv("30")}</s3:Rule>`))).toBe("unreadable");
    expect(state(extra(`<Rule><ID>x</ID><Filter><Prefix>${ROOT}/</Prefix></Filter><Status>Disabled</Status><Status>Enabled</Status>${ncv("30")}</Rule>`))).toBe("unreadable");
    expect(state(config(rule(`<Prefix>${ROOT}/.admission-inbox/</Prefix><Filter><Prefix>other/</Prefix></Filter>`), rule(upload)))).toBe("unreadable");
    // A numeric entity is decoded before comparison: an expiring key-root rule written that way is still caught.
    expect(state(extra(`<Rule><ID>x</ID><Filter><Prefix>96bulls&#47;</Prefix></Filter><Status>Enabled</Status>${ncv("30")}</Rule>`))).toBe("missing");
  });
});

describe("countDeadLetterMarkers", () => {
  test("counts current dead-letter markers of exactly the workspace's DLQ prefix; noncurrent, markers and other keys never count", async () => {
    const prefixes: string[] = [];
    const v = (key: string, latest = true, deleteMarker = false) => ({ key, versionId: "v", latest, deleteMarker });
    const dir = "96bulls/.admission-dlq/org-a/v1/ws=ws-a/";
    const lister = { listVersions: async (prefix: string) => { prefixes.push(prefix); return [
      v(`${dir}m=srv_${"1".repeat(32)}/r=${"2".repeat(64)}/a=000000000001000-${"ab".repeat(8)}.json`),
      v(`${dir}m=srv_${"1".repeat(32)}/r=${"2".repeat(64)}/a=000000000001001-${"ab".repeat(8)}.json`),
      v(`${dir}m=srv_${"1".repeat(32)}/r=${"2".repeat(64)}/a=000000000001002-${"ab".repeat(8)}.json`, false),
      v(`${dir}m=srv_${"1".repeat(32)}/r=${"2".repeat(64)}/a=000000000001003-${"ab".repeat(8)}.json`, true, true),
      v(`${dir}stray.txt`),
    ]; } };
    expect(await countDeadLetterMarkers(lister, "96bulls", { orgId: "org-a", workspaceId: "ws-a" })).toBe(2);
    expect(prefixes).toEqual([dir]);
  });
});
