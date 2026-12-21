/** The inbox lifecycle rule check (inbox-lifecycle.ts): strict parse and coverage of both inbox prefixes. */
import { describe, expect, test } from "bun:test";
import { fetchBucketLifecycle, inboxLifecycleCovered, inboxPrefixes, parseLifecycleConfiguration } from "../inbox-lifecycle.ts";

const ROOT = "96bulls";
const rule = (filter: string, opts: { status?: string; ncv?: string } = {}) =>
  `<Rule><ID>r</ID>${filter}<Status>${opts.status ?? "Enabled"}</Status>${opts.ncv ?? "<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>"}</Rule>`;
const config = (...rules: string[]) => `<?xml version="1.0" encoding="UTF-8"?><LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${rules.join("")}</LifecycleConfiguration>`;
const inbox = `<Filter><Prefix>${ROOT}/.admission-inbox/</Prefix></Filter>`;
const upload = `<Filter><Prefix>${ROOT}/.upload-inbox/</Prefix></Filter>`;
const covered = (xml: string) => inboxLifecycleCovered(parseLifecycleConfiguration(xml), ROOT);
const ncv = (days: string) => `<NoncurrentVersionExpiration><NoncurrentDays>${days}</NoncurrentDays></NoncurrentVersionExpiration>`;
const abortAll = `<Rule><ID>abort</ID><Filter></Filter><Status>Enabled</Status><AbortIncompleteMultipartUpload><DaysAfterInitiation>7</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule>`;

describe("inboxLifecycleCovered: exactly the two inbox prefixes, noncurrent-only, 1 day", () => {
  test("covered: one exact rule per inbox prefix; legacy and <And>-with-prefix forms; a bucket-wide abort-multipart rule", () => {
    expect(inboxPrefixes(ROOT)).toEqual([`${ROOT}/.admission-inbox/`, `${ROOT}/.upload-inbox/`]);
    expect(covered(config(rule(inbox), rule(upload)))).toBe(true);
    expect(covered(config(rule(`<Filter><And><Prefix>${ROOT}/.admission-inbox/</Prefix></And></Filter>`), rule(`<Prefix>${ROOT}/.upload-inbox/</Prefix>`)))).toBe(true);
    expect(covered(config(abortAll, rule(inbox), rule(upload)))).toBe(true);
    // A rule outside the key root may expire anything.
    expect(covered(config(rule(inbox), rule(upload), rule(`<Filter><Prefix>logs/</Prefix></Filter>`, { ncv: "<Expiration><Days>3</Days></Expiration>" })))).toBe(true);
  });

  test("not covered: a missing prefix, no configuration, a disabled rule", () => {
    expect(covered(config(rule(inbox)))).toBe(false);
    expect(covered(config(rule(upload)))).toBe(false);
    expect(covered(config())).toBe(false);
    expect(covered(config(rule(inbox, { status: "Disabled" }), rule(upload)))).toBe(false);
  });

  test("not covered: any day count but 1, newer noncurrent versions kept, or current-version expiry on the inbox rule", () => {
    for (const days of ["0", "2", "7", "30"]) expect(covered(config(rule(inbox, { ncv: ncv(days) }), rule(upload)))).toBe(false);
    expect(covered(config(rule(inbox, { ncv: "<NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays><NewerNoncurrentVersions>3</NewerNoncurrentVersions></NoncurrentVersionExpiration>" }), rule(upload)))).toBe(false);
    expect(covered(config(rule(inbox, { ncv: `${ncv("1")}<Expiration><Days>14</Days></Expiration>` }), rule(upload)))).toBe(false);
    expect(covered(config(rule(inbox, { ncv: `${ncv("1")}<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>` }), rule(upload)))).toBe(false);
  });

  test("not covered: a broader or narrower prefix, a tag or size condition, or ANY other expiring rule touching the key root", () => {
    // A shorter dot prefix also reaches <keyRoot>/.ledger/: not exact scope.
    expect(covered(config(rule(`<Filter><Prefix>${ROOT}/.</Prefix></Filter>`)))).toBe(false);
    expect(covered(config(rule(`<Filter><Prefix>${ROOT}/.admission-inbox/org-a/</Prefix></Filter>`), rule(upload)))).toBe(false);
    expect(covered(config(rule(`<Filter><And><Prefix>${ROOT}/.admission-inbox/</Prefix><Tag><Key>k</Key><Value>v</Value></Tag></And></Filter>`), rule(upload)))).toBe(false);
    expect(covered(config(rule(`<Filter><And><Prefix>${ROOT}/.admission-inbox/</Prefix><ObjectSizeGreaterThan>1</ObjectSizeGreaterThan></And></Filter>`), rule(upload)))).toBe(false);
    // The exact rules present, plus an expiring rule over the bucket, the key root, canonical bytes or an unknown scope.
    for (const f of ["<Filter></Filter>", "<Filter/>", "<Filter><Prefix></Prefix></Filter>", "", `<Filter><Prefix>${ROOT}/</Prefix></Filter>`,
      `<Filter><Prefix>${ROOT}/org-a/</Prefix></Filter>`, `<Filter><Prefix>${ROOT}/.ledger/</Prefix></Filter>`, `<Filter><Tag><Key>k</Key><Value>v</Value></Tag></Filter>`, `<Filter><Prefix>9</Prefix></Filter>`])
      for (const action of [ncv("30"), "<Expiration><Days>30</Days></Expiration>", "<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>"])
        expect(covered(config(rule(inbox), rule(upload), rule(f, { ncv: action })))).toBe(false);
    // The staging bucket's pre-erase shape: a bucket-wide 30-day noncurrent rule.
    expect(covered(config(abortAll, `<Rule><ID>expire-noncurrent-versions</ID><Filter></Filter><Status>Enabled</Status>${ncv("30")}</Rule>`, rule(inbox), rule(upload)))).toBe(false);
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
