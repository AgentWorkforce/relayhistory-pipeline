/** The inbox lifecycle rule check (inbox-lifecycle.ts): strict parse and coverage of both inbox prefixes. */
import { describe, expect, test } from "bun:test";
import { fetchBucketLifecycle, inboxLifecycleCovered, inboxPrefixes, parseLifecycleConfiguration } from "../inbox-lifecycle.ts";

const ROOT = "96bulls";
const rule = (filter: string, opts: { status?: string; ncv?: string } = {}) =>
  `<Rule><ID>r</ID>${filter}<Status>${opts.status ?? "Enabled"}</Status>${opts.ncv ?? "<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>"}</Rule>`;
const config = (...rules: string[]) => `<?xml version="1.0" encoding="UTF-8"?><LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${rules.join("")}</LifecycleConfiguration>`;
const inbox = `<Filter><Prefix>${ROOT}/.admission-inbox/</Prefix></Filter>`;
const upload = `<Filter><Prefix>${ROOT}/.upload-inbox/</Prefix></Filter>`;
const covered = (xml: string, maxDays?: number) => inboxLifecycleCovered(parseLifecycleConfiguration(xml), ROOT, maxDays);

describe("inboxLifecycleCovered", () => {
  test("both inbox prefixes, each with an enabled noncurrent expiry within the bound: covered", () => {
    expect(inboxPrefixes(ROOT)).toEqual([`${ROOT}/.admission-inbox/`, `${ROOT}/.upload-inbox/`]);
    expect(covered(config(rule(inbox), rule(upload)))).toBe(true);
    // One rule on a shorter dot prefix covers both, and still cannot reach canonical <keyRoot>/<org>/ bytes.
    expect(covered(config(rule(`<Filter><Prefix>${ROOT}/.</Prefix></Filter>`)))).toBe(true);
    // The <And> form with only a prefix, and the legacy rule-level <Prefix>.
    expect(covered(config(rule(`<Filter><And><Prefix>${ROOT}/.admission-inbox/</Prefix></And></Filter>`), rule(`<Prefix>${ROOT}/.upload-inbox/</Prefix>`)))).toBe(true);
    // Extra actions on the same rule (an abort-multipart cleanup) do not matter.
    expect(covered(config(rule(inbox, { ncv: "<NoncurrentVersionExpiration><NoncurrentDays>7</NoncurrentDays></NoncurrentVersionExpiration><AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload>" }), rule(upload)))).toBe(true);
  });

  test("not covered: a missing prefix, no configuration, or a disabled rule", () => {
    expect(covered(config(rule(inbox)))).toBe(false);
    expect(covered(config(rule(upload)))).toBe(false);
    expect(covered(config())).toBe(false);
    expect(covered(config(rule(inbox, { status: "Disabled" }), rule(upload)))).toBe(false);
  });

  test("not covered: newer noncurrent versions kept, no noncurrent expiry, or days outside 1..max", () => {
    const keep = "<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays><NewerNoncurrentVersions>3</NewerNoncurrentVersions></NoncurrentVersionExpiration>";
    expect(covered(config(rule(inbox, { ncv: keep }), rule(upload)))).toBe(false);
    expect(covered(config(rule(inbox, { ncv: "<Expiration><Days>1</Days></Expiration>" }), rule(upload)))).toBe(false);
    for (const days of ["0", "8", "30"])
      expect(covered(config(rule(inbox, { ncv: `<NoncurrentVersionExpiration><NoncurrentDays>${days}</NoncurrentDays></NoncurrentVersionExpiration>` }), rule(upload)))).toBe(false);
    expect(covered(config(rule(inbox, { ncv: "<NoncurrentVersionExpiration><NoncurrentDays>30</NoncurrentDays></NoncurrentVersionExpiration>" }), rule(upload)), 30)).toBe(true);
  });

  test("not covered: a tag or size condition, or a prefix that could reach canonical bytes", () => {
    const tagged = `<Filter><And><Prefix>${ROOT}/.admission-inbox/</Prefix><Tag><Key>k</Key><Value>v</Value></Tag></And></Filter>`;
    expect(covered(config(rule(tagged), rule(upload)))).toBe(false);
    expect(covered(config(rule(`<Filter><And><Prefix>${ROOT}/.admission-inbox/</Prefix><ObjectSizeGreaterThan>1</ObjectSizeGreaterThan></And></Filter>`), rule(upload)))).toBe(false);
    expect(covered(config(rule(`<Filter><Tag><Key>k</Key><Value>v</Value></Tag></Filter>`), rule(upload)))).toBe(false);
    // The key root itself, the whole bucket (empty filter or empty prefix), or a legacy rule with no prefix.
    for (const f of [`<Filter><Prefix>${ROOT}/</Prefix></Filter>`, "<Filter></Filter>", "<Filter/>", "<Filter><Prefix></Prefix></Filter>", "<Prefix></Prefix>", ""])
      expect(covered(config(rule(f)))).toBe(false);
    // Another key root, or a sibling prefix that does not contain the inbox.
    expect(covered(config(rule(`<Filter><Prefix>other/.admission-inbox/</Prefix></Filter>`), rule(upload)))).toBe(false);
    expect(covered(config(rule(`<Filter><Prefix>${ROOT}/.admission-inbox/org-a/</Prefix></Filter>`), rule(upload)))).toBe(false);
  });

  test("the parser refuses what is not a lifecycle configuration, or a rule without a valid status", () => {
    expect(() => parseLifecycleConfiguration("<Error><Code>AccessDenied</Code></Error>")).toThrow(/lifecycle_malformed/);
    expect(() => parseLifecycleConfiguration(config(rule(inbox, { status: "On" })))).toThrow(/lifecycle_malformed/);
  });
});

describe("fetchBucketLifecycle", () => {
  const creds = { accessKeyId: "AKIDSYNTHETIC", secretAccessKey: "synthetic-secret" };
  const respond = (status: number, body: string) => (async (url: URL | RequestInfo, init?: RequestInit) => {
    const u = new URL(String(url));
    expect(init?.method).toBe("GET");
    expect(u.search).toBe("?lifecycle");
    expect(new Headers(init?.headers).get("authorization")).toContain("AWS4-HMAC-SHA256");
    return new Response(body, { status });
  }) as typeof fetch;

  test("reads and parses the configuration; path-style against an endpoint", async () => {
    const rules = await fetchBucketLifecycle({ bucket: "b", region: "us-east-1", endpoint: "http://127.0.0.1:9000", credentials: creds,
      fetch: (async (url: URL | RequestInfo, init?: RequestInit) => { expect(new URL(String(url)).pathname).toBe("/b/"); return respond(200, config(rule(inbox), rule(upload)))(url, init); }) as typeof fetch });
    expect(inboxLifecycleCovered(rules, ROOT)).toBe(true);
  });

  test("no lifecycle configuration is no rules; any other failure fails closed with a code, never a name", async () => {
    expect(await fetchBucketLifecycle({ bucket: "b", region: "us-east-1", credentials: creds,
      fetch: respond(404, "<Error><Code>NoSuchLifecycleConfiguration</Code><BucketName>b</BucketName></Error>") })).toEqual([]);
    for (const [status, body] of [[404, "<Error><Code>NoSuchBucket</Code></Error>"], [403, "<Error><Code>AccessDenied</Code></Error>"], [500, ""]] as const) {
      const error = await fetchBucketLifecycle({ bucket: "secret-bucket", region: "us-east-1", credentials: creds, fetch: respond(status, body) }).catch(e => e as Error & { code?: string });
      expect(error.code).toBe("lifecycle_unavailable");
      expect(error.message).not.toContain("secret-bucket");
    }
    const thrown = await fetchBucketLifecycle({ bucket: "b", region: "us-east-1", credentials: async () => { throw new Error("sts down"); }, fetch: respond(200, config()) })
      .catch(e => e as Error & { code?: string });
    expect(thrown.code).toBe("lifecycle_unavailable");
  });
});
