# Release-branch image publishing (self-hosted lane)

`.github/workflows/publish-image-release-branch.yml` publishes a signed
`96bulls-services` image from a reviewed commit that is the head of a
`release/selfhost-*` or `review/selfhost-*` branch and is not on main yet. It
exists so a self-hosted customer image need not wait for the hosted release
lane to land its migrations on main. `publish-image.yml` is unchanged and
remains the only path to `sha-<source>` tags.

## Design

- **Trusted code comes from main.** The workflow is `workflow_dispatch` only and
  both jobs refuse unless `github.ref == refs/heads/main`. The verifier
  (`scripts/check-image-release-branch.mjs`), the provenance writer/verifier and
  the copy script are checked out at `github.sha` (`.publisher`). Only the image
  build context (`.source`) comes from the branch commit.
- **Source rules** (`verifyBranchSource`): `release_branch` must match
  `^(release|review)/selfhost-[a-z0-9-]+$`; `source_sha` must equal the
  freshly fetched `refs/remotes/origin/<release_branch>`; `git merge-base
  source origin/main` must exist **and** be on main's first-parent history (a
  real main landing, not a commit reached through a merged side branch); and the
  source must not itself be on main (a main commit goes through
  `publish-image.yml`). The merge base found in preflight is pinned
  (`EXPECTED_MAIN_MERGE_BASE`) and every later recheck must find the same one.
- **CI rules** (`verifyBranchCI`): the newest `ci.yml` run with
  `head_sha == source_sha`, `head_branch == release_branch`, event `push` or
  `workflow_dispatch`, from this repository (not a fork), must be completed and
  successful, with every effective job successful and a `checks` job present.
  Same rerun handling (`effectiveJobs`, now exported, unchanged), same refusal
  to fall back to an older green run, the same re-list and re-read to catch a
  run that starts or changes mid-validation, plus a check that the re-read run
  still has the same branch and event. The CI run id is pinned after the
  pre-signing recheck (`EXPECTED_CI_RUN`), as in the main lane.
- **Signing lane** (`image-release-provenance.mjs`): a new `lane` parameter,
  defaulting to `MAIN_LANE` (`publish-image.yml`, `refs/heads/main`), so every
  existing caller is unchanged. `releaseBranchLane(branch)` names
  `publish-image-release-branch.yml` and `refs/heads/<branch>`. New CLI modes
  `prepare-release-branch` and `verify-release-branch`; `prepare`/`verify` are
  untouched. A release-branch lane is refused for the legacy signer name
  `AgentWorkforce/sessions-pipeline` and for any forged lane object.
- **Tags** (`copy-reviewed-image.py`): new `IMAGE_TAG_PREFIX` env, allowed
  values `sha` (default) and `selfhost`. This workflow sets `selfhost`, so it
  writes exactly `ghcr.io/agentworkforce/sessions-pipeline:selfhost-<full sha>`
  and `ghcr.io/agentworkforce/96bulls-services:selfhost-<full sha>`. It never
  writes `latest` (neither lane does) or `sha-<sha>`.
- **Outputs**: the `publish` job outputs `digest`, `source_sha`,
  `release_branch` and `tag`; the step summary and the `release-receipt`
  artifact record the digest, both `@digest` references, both tags, the
  source ref, the main merge base, the CI run id and event, and the workflow SHA.
  The artifact also carries the OCI index and both Sigstore bundles, as in the
  main lane.

## Equivalent to publish-image.yml

- Trigger (`workflow_dispatch`), `permissions` (workflow and per job),
  runner selection, timeouts.
- Dispatcher gate: `github.actor == 'khaliqgant' && github.triggering_actor ==
  'khaliqgant'` in both job `if:`s and again in the verifier
  (`GITHUB_ACTOR`, `GITHUB_TRIGGERING_ACTOR`, `GITHUB_REPOSITORY`,
  `GITHUB_EVENT_NAME`, `GITHUB_REF`, `GITHUB_WORKFLOW_REF`, `CONFIRM`).
- `environment: image-publish` on the publishing job.
- Approval-note rules (single line, non-empty, at most 240 bytes).
- Two-checkout layout (`.publisher` at `github.sha`, `.source` at the source
  SHA) and the `git rev-parse HEAD` check.
- Recheck points: after environment approval, before signing, before the copy,
  after the copy.
- Build: `docker/build-push-action@v6`, `docker/services.Dockerfile`,
  `linux/amd64,linux/arm64`, `push: false` to an OCI archive,
  `provenance: mode=max`, `sbom: true`.
- Signing: the same pinned cosign installer and `cosign v3.1.4`,
  `cosign attest-blob` of the exact OCI index with the same two predicate types
  (`https://slsa.dev/provenance/v1` and
  `https://agentrelay.com/attestations/reviewed-image-source/v1`), then local
  `cosign verify-blob-attestation` with the exact certificate identity, issuer,
  repository, workflow ref (`refs/heads/main`), workflow SHA and trigger before
  any registry write.
- Registry copy: the same in-memory credential, `skopeo copy --all
  --preserve-digests`, digest re-inspection, to the same two repositories.
- The action list (every `uses:`) is identical; a test asserts this.

## Differs from publish-image.yml

| | publish-image.yml | publish-image-release-branch.yml |
|---|---|---|
| Confirm phrase | `publish 96bulls-services` | `publish 96bulls-services release-branch` |
| Inputs | confirm, ref_note, source_sha | + `release_branch` |
| Source | ancestor of origin/main | exact head of origin/`<release_branch>`, merge base on main's first-parent history, not on main |
| CI evidence | `ci.yml`, event `push`, branch `main` | `ci.yml`, event `push` or `workflow_dispatch`, branch `<release_branch>` |
| Verifier | `check-image-release.mjs` | `check-image-release-branch.mjs` |
| Certificate identity | `.../publish-image.yml@refs/heads/main` | `.../publish-image-release-branch.yml@refs/heads/main` |
| `source_ref` claim | `refs/heads/main` | `refs/heads/<release_branch>` |
| Tag | `sha-<sha>` | `selfhost-<sha>` |
| Extra label | - | `org.opencontainers.image.ref.name=refs/heads/<release_branch>` |
| Receipt | as today | + `lane`, `tags`, `digest`, `main_merge_base`, `ci_event` |
| Job outputs | none | `digest`, `source_sha`, `release_branch`, `tag` |

Consumers that pin the `publish-image.yml` certificate identity (the Amp copy
path, `scripts/prepare-amp-image-copy.mjs`, also pins publish runs to that
path) reject a release-branch image. A main release never verifies under a
branch lane and the reverse also holds; tests cover both directions.

## CI-evidence gap

`ci.yml` runs on `push` only for `main` and `release/schema-*`, on
`pull_request`, and on `workflow_dispatch`. **It does not run on pushes to
`release/selfhost-*` or `review/selfhost-*`.** On 2026-12-07 GitHub records no
Actions run, check run or commit status for
`c96fd08f8d08eb3dd2e6680373657218c0c934e2`. The exact-candidate CI run on the
private runner is not visible through the Actions API, so the verifier cannot
accept it.

Possible evidence:

1. **`workflow_dispatch` of `ci.yml` on the branch (works today).** The branch's
   own `ci.yml` (identical triggers to main's) carries `workflow_dispatch`, so
   `gh workflow run ci.yml --ref review/selfhost-erase-worker-fence-cut1`
   produces a run with `head_sha = c96fd08f…`, `head_branch =` the branch and
   `event = workflow_dispatch`. This is a non-production CI dispatch. It was
   not run in this change.
2. **Push runs on the branch.** These need `release/selfhost-*` and
   `review/selfhost-*` in `ci.yml`'s `push.branches`. GitHub reads the
   workflow file from the pushed commit, so that change must be in the branch
   itself, not only on main. The verifier already accepts `push`.
3. The flows/ci.flow.ts remote gate (`ci/<sha>` snapshot branch) does **not**
   produce usable evidence: the snapshot is a new commit (`commit-tree`), so its
   SHA differs from the source, and its branch is not a selfhost branch.
4. Evidence that is not on GitHub (the private-runner run) cannot be checked by
   this workflow. Accepting it would need a signed attestation from that runner,
   which is out of scope here.

In both accepted cases the CI definition is the branch commit's own `ci.yml`,
which is part of the reviewed source. The verifier still requires a successful
`checks` job.

## Rollout

1. This workflow and its verifier must be on main before it can be dispatched
   (GitHub dispatches only workflows on the default branch, and the job refuses
   any other ref). It is a code-only change: landing it deploys nothing.
2. Produce CI evidence for the exact head (option 1 above).
3. Khaliq dispatches the workflow. The `image-publish` environment approval
   still applies.

## Dispatch inputs for c96fd08f

Run from `main` (Actions UI "Use workflow from: main", or `--ref main`):

| input | value |
|---|---|
| `confirm` | `publish 96bulls-services release-branch` |
| `ref_note` | a single-line public approval reference, e.g. `selfhost erase-worker fence cut1; review PASS c96fd08f; <approval ref>` |
| `source_sha` | `c96fd08f8d08eb3dd2e6680373657218c0c934e2` |
| `release_branch` | `review/selfhost-erase-worker-fence-cut1` |

```bash
gh workflow run publish-image-release-branch.yml --repo AgentWorkforce/relayhistory-pipeline --ref main \
  -f confirm='publish 96bulls-services release-branch' \
  -f ref_note='<single-line approval reference>' \
  -f source_sha=c96fd08f8d08eb3dd2e6680373657218c0c934e2 \
  -f release_branch=review/selfhost-erase-worker-fence-cut1
```

On 2026-12-07 the branch head was `c96fd08f8d08eb3dd2e6680373657218c0c934e2`
and its merge base with main was `947387dfb5021ac8fb1f71fae1e9eae878097bcd`
(current main head, first-parent). If the branch moves, or main absorbs the
commit, the dispatch is refused. Expected images:
`ghcr.io/agentworkforce/sessions-pipeline:selfhost-c96fd08f8d08eb3dd2e6680373657218c0c934e2`
and `ghcr.io/agentworkforce/96bulls-services:selfhost-c96fd08f8d08eb3dd2e6680373657218c0c934e2`.
Install by digest from the receipt, not by tag.
