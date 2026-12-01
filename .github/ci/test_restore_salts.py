import importlib.util
import json
from pathlib import Path
import unittest
from unittest.mock import patch


ci_dir = Path(__file__).parent
spec = importlib.util.spec_from_file_location("restore_salts", ci_dir / "restore-salts.py")
restore = importlib.util.module_from_spec(spec)
spec.loader.exec_module(restore)
receipt = json.loads((ci_dir / "salts-cnet-0.1.16.json").read_bytes())
manifest = {"version": "0.1.16", "commit": "tagged", "tree": "qualified"}


class ProducerQualification(unittest.TestCase):
    def test_pinned_profiles_match_matrix_and_tagged_tree(self):
        profiles = json.loads((ci_dir / "native-profiles.json").read_bytes())
        self.assertEqual(set(receipt["profiles"]), {p["cnet"] for p in profiles})
        for profile, record in receipt["profiles"].items():
            with self.subTest(profile=profile), patch.object(restore, "api", return_value={"tree": {"sha": "qualified"}}) as api:
                restore.qualify_producer("salts-cnet", manifest, receipt["manifest_sha256"], profile, record["sha256"])
                api.assert_called_once_with("salts-cnet", "git/commits/tagged")

    def test_rejects_changes_to_receipt_inputs(self):
        profile = "linux-arm64"
        digest = receipt["profiles"][profile]["sha256"]
        for args, error in [
            (("changed", profile, digest), "manifest differs"),
            ((receipt["manifest_sha256"], "unknown", digest), "unqualified archive"),
            ((receipt["manifest_sha256"], profile, "changed"), "unqualified archive"),
            ((receipt["manifest_sha256"], profile, digest), "tagged source tree differs"),
        ]:
            with self.subTest(args=args), patch.object(restore, "api", return_value={"tree": {"sha": "changed"}}):
                with self.assertRaisesRegex(ValueError, error):
                    restore.qualify_producer("salts-cnet", manifest, *args)

    def test_other_versions_and_repos_require_live_producer(self):
        for repo, version in [("salts-cnet", "0.1.17"), ("salts-utils", "0.1.16")]:
            with self.subTest(repo=repo), patch.object(restore, "api", side_effect=RuntimeError("HTTP 404")) as api:
                with self.assertRaisesRegex(RuntimeError, "HTTP 404"):
                    restore.qualify_producer(repo, {"version": version, "producer_run": 123}, "", "", "")
                api.assert_called_once_with(repo, "actions/runs/123")


if __name__ == "__main__":
    unittest.main()
