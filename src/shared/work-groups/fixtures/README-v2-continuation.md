# Contract-2 continuation fixtures (`v2-i-*`)

The real route (`GET /v1/session-intel/work-groups?contract=2`) produced these over the real
`sessions.work_groups_page_v2` reader on the full migration chain. The producing test is
`src/work-groups-labeller/__tests__/continuation-fixture.pglite.test.ts`; `WG_V2_WRITE_FIXTURES=1` rewrites them, and
otherwise the test asserts them byte for byte.

| File | Content |
|---|---|
| `v2-i-continuation-page1.json` | Page 1: 50 exact groups, `nextCursor` is a non-null `wg2.` cursor. |
| `v2-i-continuation-request2.json` | The next-page request: the same route and `contract=2`, plus page 1's `nextCursor` unchanged (`query` and the encoded `url`). |
| `v2-i-continuation-page2.json` | Page 2: the 51st exact group and the semantic group, `nextCursor` null. |

The world is synthetic: 51 exact groups with one member each, plus fixture (d)'s semantic group with a far-future
freshness. There is one viewer and the labels control is off.

## The cursor is opaque

`nextCursor` is `wg2.<iv>.<ciphertext>.<mac>`. It is AES-GCM encrypted under a fresh random IV and authenticated with an
HMAC, both keyed by the server's cursor key. The stored value is the one a real run issued with the test-only key
`work-groups-test-cursor-key-32-bytes` at a pinned clock (`2026-12-09T00:00:00.000Z`, 15-minute lifetime).

- **It cannot be reproduced outside the server**, and a fresh run issues different bytes for the same traversal.
  Consumers (Cloud, Skip, Desktop) must treat it as opaque and proxy-only: pass it back unchanged as `cursor` on the
  same route with `contract=2`, and never parse, construct or reuse it across contracts.
- **What the server binds into it:** contract `session-intel-work-groups/2`, organization, workspace, viewer, token
  scope, the authorization revision, the query (`limit=50`), the snapshot id and `asOf`, the last group id served, and
  an expiry.
  - A v1 request refuses it (409 `work_groups_cursor_invalid`), and a v2 request refuses a `wg1.` cursor.
  - A revision change returns 409 `work_groups_cursor_stale`; expiry returns 410.

## What is stable

- **Byte-stable across runs:** every field of both pages except `nextCursor` on page 1.
- **Structurally stable:** the cursor's shape (prefix `wg2.`, three dot-separated base64url parts, at most 2048
  characters).
- **Behaviourally stable:** the stored cursor drives exactly page 2. The authorization revision bound into page 1's
  cursor equals the one page 2 is served under (page 1 is exact-only, page 2 is mixed).
