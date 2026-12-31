import base64
import contextlib
import hashlib
import importlib.util
import json
import os
import sys
import subprocess
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

sys.dont_write_bytecode = True

spec = importlib.util.spec_from_file_location("image_copy", Path(__file__).parents[3] / "scripts/copy-reviewed-image.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class ImageCopyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="image-copy-fixture-")
        Path(self.temp.name, "services.oci.tar").write_bytes(b"fixture archive")
        self.index = b"fixture index"
        self.env = {"SOURCE_SHA": "a" * 40, "IMAGE_DIGEST": "sha256:" + hashlib.sha256(self.index).hexdigest(),
                    "GITHUB_ACTOR": "khaliqgant", "GH_TOKEN": "fixture-only-token",
                    "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "fixture-oidc", "RUNNER_TEMP": self.temp.name, "PATH": "/usr/bin"}

    def tearDown(self):
        self.temp.cleanup()

    @contextlib.contextmanager
    def auth(self, actor, token):
        self.assertEqual((actor, token), ("khaliqgant", "fixture-only-token"))
        yield 999, "/proc/self/fd/999"

    def test_copy_uses_inherited_descriptor_and_exact_index_without_child_tokens(self):
        calls = []

        def run(args, **options):
            calls.append(args)
            self.assertNotIn("fixture-only-token", " ".join(args))
            self.assertEqual(options["pass_fds"], (999,))
            self.assertTrue(options["check"])
            self.assertNotIn("GH_TOKEN", options["env"])
            self.assertNotIn("ACTIONS_ID_TOKEN_REQUEST_TOKEN", options["env"])
            self.assertEqual(args[args.index("--authfile") + 1], "/proc/self/fd/999")
            return SimpleNamespace(stdout=self.index)

        self.assertEqual(module.copy_image(self.env, run, self.auth), self.env["IMAGE_DIGEST"])
        self.assertEqual([args[1] for args in calls], ["copy", "inspect", "copy", "inspect"])
        for copy in (calls[0], calls[2]):
            self.assertIn("--all", copy)
            self.assertIn("--preserve-digests", copy)
        tag = "sha-" + self.env["SOURCE_SHA"]
        self.assertEqual([args[-1] for args in calls],
                         [f"docker://ghcr.io/agentworkforce/sessions-pipeline:{tag}"] * 2 +
                         [f"docker://ghcr.io/agentworkforce/96bulls-services:{tag}"] * 2)

    def test_repositories_match_the_signed_dual_publish_list(self):
        source = (Path(__file__).parents[3] / "scripts/image-release-provenance.mjs").read_text()
        self.assertEqual(module.REPOSITORIES, ("ghcr.io/agentworkforce/sessions-pipeline", "ghcr.io/agentworkforce/96bulls-services"))
        for repository in module.REPOSITORIES:
            self.assertIn(f'"{repository}"', source)

    def test_second_repository_mismatch_issues_no_success(self):
        calls = []
        def run(args, **options):
            calls.append(args)
            inspected = sum(1 for call in calls if call[1] == "inspect")
            return SimpleNamespace(stdout=self.index if inspected < 2 else b"changed")
        with self.assertRaisesRegex(RuntimeError, "signed digest"):
            module.copy_image(self.env, run, self.auth)
        self.assertTrue(calls[-1][-1].startswith("docker://ghcr.io/agentworkforce/96bulls-services:"))

    def test_foreign_or_malformed_authority_never_calls_registry(self):
        for field, value in [("SOURCE_SHA", "main"), ("IMAGE_DIGEST", "latest"),
                             ("GITHUB_ACTOR", "foreign"), ("GH_TOKEN", "")]:
            def unexpected(*args, **kwargs):
                self.fail("Registry reached before validation")
            with self.assertRaises(RuntimeError):
                module.copy_image({**self.env, field: value}, unexpected, self.auth)

    def test_changed_registry_bytes_cannot_issue_a_success_receipt(self):
        with self.assertRaisesRegex(RuntimeError, "signed digest"):
            module.copy_image(self.env, lambda *args, **kwargs: SimpleNamespace(stdout=b"changed"), self.auth)

    def test_failing_registry_client_keeps_capability_url_out_of_inherited_logs(self):
        sensitive="https://registry.example/upload?credential=fixture-private-upload-capability"
        def failed(args,**options):
            self.assertEqual(options.get("stdout"),subprocess.PIPE)
            self.assertEqual(options.get("stderr"),subprocess.PIPE)
            return subprocess.run([sys.executable,"-c","import sys; print("+repr(sensitive)+"); print("+repr(sensitive)+",file=sys.stderr); sys.exit(17)"],
                                  check=True,stdout=options.get("stdout"),stderr=options.get("stderr"),env=options["env"])
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            module.copy_image(self.env,failed,self.auth)
        self.assertIn(sensitive.encode(),caught.exception.stdout)
        self.assertIn(sensitive.encode(),caught.exception.stderr)
    # One-off release-branch source: preflight both destinations before any write.
    PIN_REF = "refs/heads/release/schema-cut1-36d1e3d4"
    PIN_SHA = "36d1e3d43c3be41a3074b5738122fc7cebcd72b9"
    INDEXER_REF = "refs/heads/release/schema-indexer-discovery-298c9bdb"
    INDEXER_SHA = "298c9bdbd52155ce769f6648ea478c679f7e144c"
    BUDGET_REF = "refs/heads/release/schema-indexer-budget-50b6af9a"
    BUDGET_SHA = "50b6af9a55ddccf2652cc3035c513afb8c71bccc"
    SUMMARY_REF = "refs/heads/release/schema-summary-liveness-ec4df72d"
    SUMMARY_SHA = "ec4df72da0bdb869493fd23c143db6d578ca3cb5"

    def branch_env(self):
        return {**self.env, "SOURCE_SHA": self.PIN_SHA, "SOURCE_REF": self.PIN_REF}

    def registry(self, existing):
        """existing: target -> bytes (present) | None (absent) | 'error'."""
        calls = []
        state = dict(existing)
        def run(args, **options):
            calls.append((args, options.get("check")))
            target = args[-1]
            if args[1] == "copy":
                state[target] = self.index
                return SimpleNamespace(stdout=b"", stderr=b"", returncode=0)
            current = state.get(target)
            if current == "error":
                return SimpleNamespace(stdout=b"", stderr=b"FATA[0000] unauthorized: authentication required", returncode=1)
            if current is None:
                if options.get("check"):
                    raise subprocess.CalledProcessError(1, args)
                return SimpleNamespace(stdout=b"", stderr=b"FATA[0000] Error reading manifest: manifest unknown", returncode=1)
            return SimpleNamespace(stdout=current, stderr=b"", returncode=0)
        return calls, run

    def targets(self):
        tag = "selfhost-" + self.PIN_SHA
        return [f"docker://ghcr.io/agentworkforce/sessions-pipeline:{tag}", f"docker://ghcr.io/agentworkforce/96bulls-services:{tag}"]

    def test_release_branch_preflights_both_destinations_before_any_write(self):
        primary, legacy = self.targets()
        calls, run = self.registry({})
        self.assertEqual(module.copy_image(self.branch_env(), run, self.auth), self.env["IMAGE_DIGEST"])
        self.assertEqual([(args[1], args[-1], check) for args, check in calls], [
            ("inspect", primary, False), ("inspect", legacy, False),
            ("copy", primary, True), ("inspect", primary, True),
            ("copy", legacy, True), ("inspect", legacy, True)])
        for args, _ in calls:
            if args[1] == "copy":
                self.assertIn("--all", args)
                self.assertIn("--preserve-digests", args)

    def test_release_branch_same_digest_retry_writes_nothing_and_rereads(self):
        primary, legacy = self.targets()
        calls, run = self.registry({primary: self.index, legacy: self.index})
        self.assertEqual(module.copy_image(self.branch_env(), run, self.auth), self.env["IMAGE_DIGEST"])
        self.assertEqual([args[1] for args, _ in calls], ["inspect"] * 4)

    def test_release_branch_partial_retry_copies_only_the_missing_destination(self):
        primary, legacy = self.targets()
        calls, run = self.registry({primary: self.index})
        module.copy_image(self.branch_env(), run, self.auth)
        self.assertEqual([args[-1] for args, _ in calls if args[1] == "copy"], [legacy])

    def test_release_branch_never_replaces_a_tag_at_another_digest(self):
        primary, legacy = self.targets()
        for existing in ({legacy: b"other index"}, {primary: b"other index"}, {primary: self.index, legacy: b"other index"}):
            calls, run = self.registry(existing)
            with self.assertRaisesRegex(RuntimeError, "another digest; nothing written"):
                module.copy_image(self.branch_env(), run, self.auth)
            self.assertEqual([args[1] for args, _ in calls if args[1] == "copy"], [])

    def test_release_branch_uninspectable_destination_writes_nothing(self):
        primary, legacy = self.targets()
        calls, run = self.registry({legacy: "error"})
        with self.assertRaisesRegex(RuntimeError, "could not be inspected; nothing written"):
            module.copy_image(self.branch_env(), run, self.auth)
        self.assertEqual([args[1] for args, _ in calls if args[1] == "copy"], [])

    def test_release_branch_wrong_source_never_calls_registry(self):
        def unexpected(*args, **kwargs):
            self.fail("Registry reached before validation")
        for patch in ({"SOURCE_SHA": "a" * 40}, {"SOURCE_REF": "refs/heads/release/schema-047000"},
                      {"SOURCE_REF": "refs/heads/review/selfhost-erase-worker-fence-cut1"},
                      {"SOURCE_REF": ""}, {"SOURCE_REF": "main"}, {"SOURCE_REF": self.PIN_REF + "-x"},
                      {"GITHUB_ACTOR": "another-actor"}):
            with self.assertRaises(RuntimeError):
                module.copy_image({**self.branch_env(), **patch}, unexpected, self.auth)

    def test_superseded_c96fd08f_source_never_calls_registry(self):
        def unexpected(*args, **kwargs):
            self.fail("Registry reached before validation")
        for ref in ("refs/heads/release/schema-cut1-c96fd08f", self.PIN_REF):
            with self.assertRaises(RuntimeError):
                module.copy_image({**self.env, "SOURCE_SHA": "c96fd08f8d08eb3dd2e6680373657218c0c934e2",
                                   "SOURCE_REF": ref}, unexpected, self.auth)

    def test_release_branch_pin_matches_the_release_checker(self):
        checker = (Path(__file__).parents[3] / "scripts/check-image-release.mjs").read_text()
        pins = {self.PIN_REF: self.PIN_SHA, self.INDEXER_REF: self.INDEXER_SHA, self.BUDGET_REF: self.BUDGET_SHA,
                self.SUMMARY_REF: self.SUMMARY_SHA}
        self.assertEqual(module.RELEASE_BRANCH_SOURCES, pins)
        for ref, sha in pins.items():
            self.assertIn(f'ref: "{ref}",\n  sha: "{sha}",', checker)

    def test_staging_release_branches_write_only_their_own_selfhost_tags(self):
        for ref, sha in ((self.INDEXER_REF, self.INDEXER_SHA), (self.BUDGET_REF, self.BUDGET_SHA),
                         (self.SUMMARY_REF, self.SUMMARY_SHA)):
            with self.subTest(ref=ref):
                calls, run = self.registry({})
                module.copy_image({**self.env, "SOURCE_SHA": sha, "SOURCE_REF": ref}, run, self.auth)
                self.assertEqual({args[-1] for args, _ in calls}, {
                    f"docker://{repository}:selfhost-{sha}" for repository in module.REPOSITORIES})

    def test_a_pinned_ref_with_another_pins_commit_never_calls_registry(self):
        def unexpected(*args, **kwargs):
            self.fail("Registry reached before validation")
        for ref, sha in ((self.PIN_REF, self.INDEXER_SHA), (self.INDEXER_REF, self.PIN_SHA),
                         (self.BUDGET_REF, self.INDEXER_SHA), (self.INDEXER_REF, self.BUDGET_SHA),
                         (self.SUMMARY_REF, self.BUDGET_SHA), (self.BUDGET_REF, self.SUMMARY_SHA)):
            with self.assertRaises(RuntimeError):
                module.copy_image({**self.env, "SOURCE_SHA": sha, "SOURCE_REF": ref}, unexpected, self.auth)

    def test_main_source_keeps_sha_tags_and_copy_then_readback_without_preflight(self):
        calls = []
        def run(args, **options):
            calls.append((args[1], args[-1], options.get("check")))
            return SimpleNamespace(stdout=self.index)
        module.copy_image({**self.env, "SOURCE_REF": "refs/heads/main"}, run, self.auth)
        tag = "sha-" + self.env["SOURCE_SHA"]
        primary = f"docker://ghcr.io/agentworkforce/sessions-pipeline:{tag}"
        legacy = f"docker://ghcr.io/agentworkforce/96bulls-services:{tag}"
        self.assertEqual(calls, [("copy", primary, True), ("inspect", primary, True),
                                 ("copy", legacy, True), ("inspect", legacy, True)])

    def test_release_branch_writes_only_selfhost_tags_never_sha_tags(self):
        calls, run = self.registry({})
        module.copy_image(self.branch_env(), run, self.auth)
        self.assertEqual({args[-1] for args, _ in calls}, set(self.targets()))
        self.assertTrue(all(":selfhost-" + self.PIN_SHA in args[-1] for args, _ in calls))
        self.assertFalse(any(":sha-" in args[-1] for args, _ in calls))

    @unittest.skipUnless(hasattr(os, "memfd_create"), "requires the Linux publisher kernel")
    def test_actual_memory_auth_is_sealed_rereadable_and_closed(self):
        import fcntl
        with module.memory_auth("khaliqgant", "fixture-only-token") as (descriptor, path):
            for _ in range(2):
                with open(path) as stream:
                    auth = json.load(stream)["auths"]["ghcr.io"]["auth"]
                self.assertEqual(base64.b64decode(auth).decode(), "khaliqgant:fixture-only-token")
            self.assertTrue(fcntl.fcntl(descriptor, fcntl.F_GET_SEALS) & fcntl.F_SEAL_WRITE)
            with self.assertRaises(OSError):
                os.write(descriptor, b"modified")
        with self.assertRaises(OSError):
            os.fstat(descriptor)


if __name__ == "__main__":
    unittest.main()
