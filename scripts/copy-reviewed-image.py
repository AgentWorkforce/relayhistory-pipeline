#!/usr/bin/env python3
"""Copy the signed OCI archive without saving registry credentials to disk."""
import base64
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

# Same signed index to every repository, primary first. Must equal
# PUBLISHED_IMAGES in scripts/image-release-provenance.mjs (both are signed).
REPOSITORIES = ("ghcr.io/agentworkforce/sessions-pipeline", "ghcr.io/agentworkforce/96bulls-services")
MAIN_REF = "refs/heads/main"
# The one-off release-branch sources (ref -> exact commit). Must equal the
# publish:true entries of RELEASE_BRANCH_SOURCES in scripts/check-image-release.mjs.
# Main writes sha-<source>; a release-branch source writes selfhost-<source>, a
# namespace no main release writes. A release-branch copy never replaces a
# destination tag: both destinations are inspected before any write; a tag
# already at the signed digest is kept (a safe retry), a tag at any other digest
# refuses with nothing written.
RELEASE_BRANCH_SOURCES = {
    "refs/heads/release/schema-cut1-36d1e3d4": "36d1e3d43c3be41a3074b5738122fc7cebcd72b9",
    "refs/heads/release/schema-indexer-discovery-298c9bdb": "298c9bdbd52155ce769f6648ea478c679f7e144c",
    "refs/heads/release/schema-indexer-budget-50b6af9a": "50b6af9a55ddccf2652cc3035c513afb8c71bccc",
    "refs/heads/release/schema-summary-liveness-ec4df72d": "ec4df72da0bdb869493fd23c143db6d578ca3cb5",
}


@contextlib.contextmanager
def memory_auth(actor, token):
    if not hasattr(os, "memfd_create"):
        raise RuntimeError("Linux anonymous-memory authentication is required")
    descriptor = os.memfd_create("registry-auth", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    try:
        auth = base64.b64encode(f"{actor}:{token}".encode()).decode()
        os.write(descriptor, json.dumps({"auths": {"ghcr.io": {"auth": auth}}}).encode())
        os.lseek(descriptor, 0, os.SEEK_SET)
        fcntl.fcntl(descriptor, fcntl.F_ADD_SEALS,
                    fcntl.F_SEAL_WRITE | fcntl.F_SEAL_GROW | fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_SEAL)
        yield descriptor, f"/proc/self/fd/{descriptor}"
    finally:
        os.close(descriptor)


def copy_image(env, run=subprocess.run, auth_context=memory_auth):
    source, digest, actor, token = (env.get(k, "") for k in
                                    ["SOURCE_SHA", "IMAGE_DIGEST", "GITHUB_ACTOR", "GH_TOKEN"])
    root = Path(env.get("RUNNER_TEMP", "."))
    ref = env.get("SOURCE_REF", MAIN_REF)
    if ref != MAIN_REF and RELEASE_BRANCH_SOURCES.get(ref) != source:
        raise RuntimeError("Source ref is not main or the exact pinned release branch source")
    if not re.fullmatch(r"[a-f0-9]{40}", source) or not re.fullmatch(r"sha256:[a-f0-9]{64}", digest):
        raise RuntimeError("Exact source and signed digest required")
    if actor != "khaliqgant" or not token or not root.is_absolute() or not (root / "services.oci.tar").is_file():
        raise RuntimeError("Approved actor, credential and OCI archive required")
    prefix = "sha" if ref == MAIN_REF else "selfhost"
    targets = [f"docker://{repository}:{prefix}-{source}" for repository in REPOSITORIES]
    # The copy tool needs only its inherited memory descriptor, not GitHub/OIDC
    # credentials in its environment. Preserve normal executable/TLS/proxy setup.
    allowed = {"PATH", "HOME", "TMPDIR", "SSL_CERT_FILE", "SSL_CERT_DIR", "HTTP_PROXY",
               "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy"}
    child_env = {key: value for key, value in env.items() if key in allowed}
    with auth_context(actor, token) as (descriptor, path):
        options = {"check": True, "pass_fds": (descriptor,), "env": child_env,
                   "stdout": subprocess.PIPE, "stderr": subprocess.PIPE}
        pending = targets
        if ref != MAIN_REF:
            pending = []
            for target in targets:
                existing = run(["skopeo", "inspect", "--raw", "--authfile", path, target],
                               **{**options, "check": False})
                if existing.returncode == 0:
                    if not isinstance(existing.stdout, bytes) or \
                            "sha256:" + hashlib.sha256(existing.stdout).hexdigest() != digest:
                        raise RuntimeError("Destination tag holds another digest; nothing written")
                elif isinstance(existing.stderr, bytes) and b"manifest unknown" in existing.stderr.lower():
                    pending.append(target)
                else:
                    raise RuntimeError("Destination tag could not be inspected; nothing written")
        for target in targets:
            if target in pending:
                run(["skopeo", "copy", "--all", "--preserve-digests", "--authfile", path,
                     f"oci-archive:{root / 'services.oci.tar'}", target], **options)
            result = run(["skopeo", "inspect", "--raw", "--authfile", path, target],
                         **options)
            if not isinstance(result.stdout, bytes) or "sha256:" + hashlib.sha256(result.stdout).hexdigest() != digest:
                raise RuntimeError("Registry index does not match the signed digest")
    return digest


if __name__ == "__main__":
    try:
        print("Copied and verified signed OCI index:", copy_image(os.environ))
    except (OSError, RuntimeError, subprocess.SubprocessError):
        print("Reviewed image copy failed; no release receipt issued", file=sys.stderr)
        sys.exit(1)
