# Releasing the services image

Use manual `publish-image` after Khaliq approves the source commit and publication.
Both dispatcher and rerun initiator must be Khaliq. It requires main, the
confirmation phrase and the image-publish environment. Code integration approval
alone does not authorize publication or deployment.

Both jobs use the repository's configured `CI_LINUX_RUNNER`, falling back to
`ubuntu-latest`, matching the existing production session-read Worker deploy.
The owner-only main dispatch and image-publish environment still gate execution.

The full lowercase source_sha must belong to current original main (the single
exception is the pinned one-off release-branch source described at the end). Its latest
official main/push CI run and every effective job must pass. The read-only
preflight checks every job page and latest attempt, never an older green run.
Private ancestry fetch authenticates only that process; no checkout credential
is saved to git configuration. CI is rechecked after environment approval,
before signing, before registry copy, and after registry verification.

The services image follows the source SHA and OCI digest. The workspace
package versions describe the source packages.

Only sha-<source_sha> is published (selfhost-<source_sha> for the one-off
release-branch source at the end). The same signed OCI index (one digest) is
copied to ghcr.io/agentworkforce/sessions-pipeline (primary; matches the Helm
chart name) and to ghcr.io/agentworkforce/96bulls-services (kept while dev
installs and chart defaults still pin it). Each copy is read back and must match
the signed digest.
The publisher never moves main or latest. The single-line, non-sensitive approval
reference becomes image metadata. Preserve this repository's existing package
Actions access; a denied push is a permission failure to resolve with its owner.

## Provenance for private repositories

The canonical repository can remain private. GitHub artifact attestations are
unavailable for private repositories on this plan, so the publisher uses pinned
Cosign, GitHub Actions OIDC, public Sigstore/Fulcio certificates and Rekor proofs.
It creates no long-lived signing key and does not make source/history public.
Certificate and release metadata (repository, workflow, source/CI identifiers,
artifact digest) are public in transparency infrastructure. Approval notes must
contain no sensitive information.

The job builds amd64/arm64 into a local OCI archive with SBOM and max-mode
BuildKit provenance. It extracts the exact index by the builder's output digest,
checks its bytes/platforms, and signs two in-toto statements before registry writes:

- SLSA v1 provenance binds source, immutable workflow revision, image repository,
  source dependency and publication invocation.
- https://agentrelay.com/attestations/reviewed-image-source/v1 binds the exact
  source, workflow, main ref, successful source CI run and image digest.

Both statements name the primary repository in `image` and the exact ordered
list of every repository the index is published to in `images`
(sessions-pipeline, then 96bulls-services). Verification requires that exact
list. Releases signed before the dual publish name only 96bulls-services and
carry no `images` claim; verify those with `IMAGE_LAYOUT=legacyOnly` and the
96bulls-services image reference. The receipt's `image`/`images` select the
same layout for the Amp copy path.

Both bundles must pass Cosign verification of the exact GitHub issuer, workflow
identity, repository, main ref, workflow SHA, manual trigger and subject digest.
The claim checker also requires the approved source, CI and invocation. JSON
parsing alone does not establish trust. Any failed signing/verification stops
before copying the OCI archive with Skopeo. The copied registry index must match
the signed digest; final CI must still identify the signed source run. These are
point-in-time checks, not an atomic lock on future CI activity. Registry auth
is held in a sealed Linux anonymous-memory descriptor, inherited by Skopeo. No
registry credential file or credential argument is created; no disk fallback
is available when the memory descriptor is unsupported.

The two registry copies are sequential (sessions-pipeline first). A run that
fails after the first copy, for example at the second copy or its read-back
check, ends with no release receipt, but the `sessions-pipeline:sha-<source>`
tag may already exist in the registry. Never use a tag from a failed run or
from a run without a release receipt: a later dispatch rebuilds the image and
can move that tag to a different digest. Only the digest named in a verified
release receipt is a release. Pin that digest for every deployment and copy;
never pin a tag.

## Verify a release

After successful signing, registry verification and final CI, the release-receipt
artifact contains release-receipt.json, services-index.json,
build-provenance.sigstore.json and reviewed-source.sigstore.json. These are public
verification material/metadata, without a private signing key, provider key or
source code. Find the approved dispatch and download its artifact:

```sh
gh run list --repo AgentWorkforce/sessions-pipeline --workflow publish-image.yml \
  --event workflow_dispatch --json databaseId,headSha,status,conclusion,url
gh run view "$publish_run_id" --repo AgentWorkforce/sessions-pipeline
gh run download "$publish_run_id" --repo AgentWorkforce/sessions-pipeline \
  --name release-receipt --dir "$receipt_dir"
```

Check image/source/workflow/CI identities against the approved source and actual
run metadata. Set image, source_sha, workflow_sha, ci_run_id, publish_run_id and
publish_run_attempt to those reviewed values. Use the trusted verification
script and pinned Cosign 3.1.4. Run this as one Bash script, so failure stops
promotion:

```bash
set -euo pipefail
export ARTIFACT_DIR="$receipt_dir"
export IMAGE_DIGEST="${image##*@}"
test "$image" = "ghcr.io/agentworkforce/sessions-pipeline@$IMAGE_DIGEST"
export SOURCE_SHA="$source_sha" WORKFLOW_SHA="$workflow_sha" SOURCE_CI_RUN="$ci_run_id"
export PUBLISH_RUN_ID="$publish_run_id" PUBLISH_RUN_ATTEMPT="$publish_run_attempt"
node scripts/image-release-provenance.mjs verify
```

Releases signed before the dual publish name only 96bulls-services and carry
no `images` claim. Verify those with the legacy layout and the 96bulls-services
image reference instead; the other variables are the same:

```bash
set -euo pipefail
export ARTIFACT_DIR="$receipt_dir"
export IMAGE_DIGEST="${image##*@}"
test "$image" = "ghcr.io/agentworkforce/96bulls-services@$IMAGE_DIGEST"
export IMAGE_LAYOUT=legacyOnly
export SOURCE_SHA="$source_sha" WORKFLOW_SHA="$workflow_sha" SOURCE_CI_RUN="$ci_run_id"
export PUBLISH_RUN_ID="$publish_run_id" PUBLISH_RUN_ATTEMPT="$publish_run_attempt"
node scripts/image-release-provenance.mjs verify
```

A release of either kind cannot be verified with the other layout.

This verifies the actual index and both signed bundles without private-package
pull credentials. Independently inspect both platform manifests/SBOMs, verify
copied registry bytes against that digest and smoke-test the image. Pin the
verified digest for deployment. Publication alone applies no deployment or
migration. workflow_sha identifies the signer; source_sha identifies the image
checkout. Those commits can differ. A matching label/tag, green job or parsed
predicate alone does not prove identity.

## Canonical repository

Publish from AgentWorkforce/sessions-pipeline, preserving identity/history.
The sessions-pipeline-oss import has unrelated history and cannot supply its
release source. Preserve hosted deployment, schema-release and migration pins.
Repository visibility stays a separate owner decision; this path needs no change.

## One-off release-branch source

The publisher accepts exactly four sources that are not on main. They are pinned in
`RELEASE_BRANCH_SOURCES` (scripts/check-image-release.mjs) and mirrored in
scripts/copy-reviewed-image.py:

| field  | value |
| ------ | ----- |
| ref    | `refs/heads/release/schema-cut1-36d1e3d4` |
| commit | `36d1e3d43c3be41a3074b5738122fc7cebcd72b9` |
| tree   | `848a6b01edf117cbcb3972c648dfd100958c0fbb` |
| base   | `947387dfb5021ac8fb1f71fae1e9eae878097bcd` (on main) |

The second is a backport for the staging search indexer: `bda9ce71`, the source
staging already runs, plus only `151f048b` (clear the listing cursor when a pass
reaches the end of the listing). It changes no migration.

| field  | value |
| ------ | ----- |
| ref    | `refs/heads/release/schema-indexer-discovery-298c9bdb` |
| commit | `298c9bdbd52155ce769f6648ea478c679f7e144c` |
| tree   | `873f629592d3fb1b07513cbee5a0be1a2af3d1cd` |
| base   | `bda9ce714e9543930f3ca3942cf4a5da3fdf1b47` (on main) |

The third replaces the second on the staging search indexer: `298c9bdb` plus
the changes that limit search work per tick, look for new sessions under recent
day folders in every tick, and erase the text of a deleted machine whose session
also has another id form. It changes no migration, grant or environment variable.

| field  | value |
| ------ | ----- |
| ref    | `refs/heads/release/schema-indexer-budget-50b6af9a` |
| commit | `50b6af9a55ddccf2652cc3035c513afb8c71bccc` |
| tree   | `6c94718c50fb1a5513b105e83059810a8ea68791` |
| base   | `bda9ce714e9543930f3ca3942cf4a5da3fdf1b47` (on main) |

The fourth is for the staging session summary worker, whose image was built from
`bda9ce71`: that commit plus a backport of `8b34e8ca`, which bounds the read work of
each delivery so a large session cannot stall the worker until its liveness probe
restarts it. It changes no migration, grant or environment variable.

| field  | value |
| ------ | ----- |
| ref    | `refs/heads/release/schema-summary-liveness-90072bb3` |
| commit | `90072bb3f33e139424c216929149c5a472756992` |
| tree   | `34a587cf684a9137d8061d89e36e1ff9757fb8d8` |
| base   | `bda9ce714e9543930f3ca3942cf4a5da3fdf1b47` (on main) |

Every other rule above is unchanged. The same `publish-image` workflow runs from
main. It uses the same confirmation phrase and the image-publish environment.
Khaliq must be both the dispatcher and the rerun initiator. To publish this
source, set `source_ref` to the pinned ref and `source_sha` to the pinned commit.
Any other pair refuses, including the pinned ref with another commit, the pinned
commit with another ref, a schema slot anchor or a review branch. Leaving
`source_ref` at its default keeps the normal main-only release.

Each ref is a dedicated anchor: it matches the existing ci.yml push trigger
`release/schema-*`, so pushing the branch runs push CI on that exact commit. It
is not a schema slot name (`release/schema-<6 digits>` or
`release/schema-96bulls-NNNN`), so schema-release tooling never resolves it as
a held-step anchor. The owner creates it at exactly the pinned commit. No
branch-protection rule is required, as for main: the exact commit, tree and
base plus every recheck bind the approved bytes, and a moved or deleted branch
refuses. Protected schema anchors (scripts/schema-release-github.ts) apply only
to schema slot names, which this is not.

At preflight, after environment approval, before signing, before the registry
copy and after registry verification, the publisher checks that:

- the fetched branch tip is the pinned commit, its tree is the pinned tree, and
  the pinned base is on current main and under the source;
- GitHub reports exactly one exact ref at the pinned commit, before and after
  CI is read;
- the newest ci.yml push run for that commit on that branch passed, and every
  effective job passed, including `checks`. A run from main, a pull request, a
  dispatch or a fork is not accepted. An older green run never replaces a newer
  red or pending one.

Signing uses the same Sigstore identity:
`publish-image.yml@refs/heads/main`, workflow_dispatch, and the workflow SHA.
Both predicates and the receipt name the true `source_ref`: the release
branch, not main. Verify the release with the documented script and
`SOURCE_REF` set:

```sh
export SOURCE_REF=refs/heads/release/schema-cut1-36d1e3d4
node scripts/image-release-provenance.mjs verify   # with the variables above
```

A verifier that does not set `SOURCE_REF` expects main and refuses this
release. Under the release-branch ref, a main release refuses. The Amp copy
path stays main-only and refuses this receipt.

The registry copy writes the same digest to `selfhost-<source>`, not
`sha-<source>`, in both repositories. No main release writes that namespace,
so a later main publish cannot replace these tags. The receipt names the tag
(`tag`), and the digest remains the deployment pin. For these sources only, both
destination tags are inspected before any write. A missing tag is copied. A tag already at the signed digest is kept,
so a retry is safe. A tag at another digest, or a tag that cannot be inspected,
refuses with nothing written. Release-branch publish jobs are serialized per
ref with no cancellation. Main releases keep their existing copy behaviour.

Retirement:

1. After the receipt is verified and the digest is pinned, set `publish: false`
   on the entry and remove the pin from scripts/copy-reviewed-image.py. Dispatch
   closes, and the signed release still verifies.
2. Keep the branch until no deployment pins the digest. It is the audit trail
   for the source CI run. Then the owner deletes it. The `selfhost-<source>`
   tags stay until the digest is unpinned.
3. Remove the entry, the `source_ref` input and the release-branch paths in one
   change. This restores a main-only publisher.
