# Native request pricing observer

`GET /v1/sessions/:sessionId/pricing?workspace=…&source=…` is a default-off,
self-host service read path for **Burn list-price estimates**. It uses the
existing bearer verification, workspace attestation and directory canary
allowlist. It does not modify `cost_usd_micros`, provider-reported costs,
analysis results, ingestion, retention or customer billing.

The response has schema `sessions.burn-pricing.v1`, basis
`burn_list_price_estimate`, SDK version, bundled pricing SHA-256 and optional
override SHA-256, plus `sourceGeneration` identifying the canonical snapshot.
`pricedSubtotalUsdMicros` and each model's
`estimateUsdMicros` are decimal integer strings, or a null subtotal if no
request was priced. They are estimates for admitted requests, not an invoice.
`complete` requires every identified native request to be priced and no
assistant record to lack a reliable request identity. The coverage counts
expose conflicts, incomplete usage, unsupported harnesses and unknown prices.
This completeness statement covers the selected canonical session snapshot;
it does not establish that every agent invocation was captured upstream.

## Admission and accounting

The reader consumes canonical rows under tenant-bound live pointers and
rechecks partial state, erasure and source generation after pricing. It
does not construct a second token ledger or read arbitrary transcript paths.
Legacy turns are not priced, and absence of legacy coverage requires the
existing `READ_API_TURNS_ASSUME_NO_LEGACY=true` deployment assertion. A
partial, erased, unavailable or changing session does not return an estimate.

Requests are deduplicated by delivery machine and native request key.
Record-ID fallbacks cannot establish per-request context tiers. Conflicting
usage blobs, model labels or provider labels exclude the entire request.
Provider labels remain evidence, not a selection of an enterprise tariff:
the SDK selects its model/source tariff. Its API does not return a resolved
provider tariff. These estimates cannot certify negotiated enterprise rates.

Initial admission supports Claude and Codex only. Input, output and cache
read counters must be explicit. Codex also requires explicit reasoning and
cache-write counters, subtracts cached input using the existing projection
normalizer, and passes source `codex` so the SDK does not charge reasoning
twice. Positive cache writes require both native Claude TTL counters and an
exact sum matching the write total; unsplit writes remain unknown. Missing
optional Claude reasoning follows the existing projection's zero semantics.
Negative, fractional, malformed and JavaScript-unsafe counters are excluded.
Other harnesses remain visible in coverage as unsupported.

The SDK receives measured, individual requests with `aggregate:false` in
batches of at most 256. Maximum scope is 500,000 canonical rows and 10,000
identified requests, in addition to existing canonical object bounds. Model
and overall subtotals each sum the SDK's decimal `breakdown.total` values
before rounding once to micro-USD; they never add already-rounded request
micro-USD. Model totals and an overall total can differ by rounding a micro.
Measured zero is distinct from unknown cost. Unknown models do not turn into
zero. An override request whose actual hash is absent or different is
refused, including the SDK's silent fallback to built-in rates.

## Artifact and activation contract

Activation belongs to the reviewed product image and deployment lanes. This
source does not download, build, publish or install an SDK at runtime. The
publisher must add an immutable, reviewed `@relayburn/sdk` artifact and its
matching native platform package to the image's locked dependencies, prove
its source/license/SBOM and checksum, and execute the SDK and native-to-read
path in that image. A package with a matching version but different binaries
is not qualified by this reader's provenance check. This change does not
add an unqualified registry version to the dependency lock.

Self-host service assembly reads:

| Variable | Contract |
| --- | --- |
| `READ_API_BURN_PRICING_ENABLED` | Exactly `1` enables loading; otherwise SDK is never imported. |
| `BURN_SDK_VERSION` | Required exact SDK runtime version when enabled. |
| `BURN_BUILTIN_PRICING_SHA256` | Required exact lowercase SHA-256 of compiled pricing data. |
| `BURN_PRICING_PATH` | Optional trusted mounted override file; no transcript-supplied paths. |
| `BURN_PRICING_OVERRIDE_SHA256` | Required matching lowercase SHA-256 if an override path is configured; absent otherwise. |

Enabled startup refuses missing canonical storage, missing SDK export, or
runtime provenance disagreement. Each read checks provenance again. Hosted
Lambda and Worker assembly do not enable this feature. The existing
canonical deadline covers asynchronous state/object/pricing operations;
abort checks run between batches. The SDK's synchronous native call is not
preemptible by a JavaScript timer. No request IDs, prompts, native usage JSON,
override paths or credentials are included in the report.

Local unit tests use a synthetic injected pricer. They prove admission,
rounding and read-boundary behavior, not native SDK execution, production
adapter coverage, formal CI, image publication, staging rollout or dashboard
availability. Those remain separate acceptance evidence. A raw endpoint
alone does not deliver a dashboard integration or the separate observation
rollup branch.
