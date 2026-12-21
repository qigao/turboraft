import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch


ci_dir = Path(__file__).parent
spec = importlib.util.spec_from_file_location("restore_salts", ci_dir / "restore-salts.py")
restore = importlib.util.module_from_spec(spec)
spec.loader.exec_module(restore)
cnet_manifest = {"commit": "tagged", "ci": {"runId": "123", "runAttempt": "2"}}
cnet_run = {"conclusion": "success", "run_attempt": 2, "head_sha": "tagged"}


class InputQualification(unittest.TestCase):
    def test_accepts_the_same_producer_and_archive(self):
        receipt = dict(version="0.1.17", profile="windows-msvc-x64",
                       source="source", producer=1, sha256="a" * 64)
        sdk = {"sdk_manifest": {"base": dict(receipt, attempt=1)}}
        restore.require_input("cmeta", sdk, "base", receipt)

    def test_rejects_republished_and_mismatched_inputs(self):
        receipt = dict(version="0.1.17", profile="windows-llvm-mingw-x64",
                       source="source", producer=1, sha256="a" * 64)
        for name in ("base", "cmeta"):
            for field, value in (("sha256", "b" * 64), ("producer", 2),
                                 ("source", "other"), ("profile", "windows-msvc-x64"),
                                 ("version", "0.1.18")):
                with self.subTest(name=name, field=field):
                    sdk = {"sdk_manifest": {name: {**receipt, field: value}}}
                    with self.assertRaisesRegex(ValueError, "differs from the selected SDK"):
                        restore.require_input("salts-utils", sdk, name, receipt)


class ProducerQualification(unittest.TestCase):
    def test_cnet_matches_the_tagged_commit_and_run_attempt(self):
        with patch.object(restore, "api", return_value=cnet_run) as api:
            self.assertEqual(restore.qualify_producer("salts-cnet", cnet_manifest), 123)
            api.assert_called_once_with("salts-cnet", "actions/runs/123/attempts/2")

    def test_cnet_rejects_a_different_producer_commit(self):
        with patch.object(restore, "api", return_value={**cnet_run, "head_sha": "other"}):
            with self.assertRaisesRegex(ValueError, "did not qualify this source"):
                restore.qualify_producer("salts-cnet", cnet_manifest)

    def test_cnet_rejects_an_unsuccessful_producer_attempt(self):
        with patch.object(restore, "api", return_value={**cnet_run, "conclusion": "failure"}):
            with self.assertRaisesRegex(ValueError, "attempt failed qualification"):
                restore.qualify_producer("salts-cnet", cnet_manifest)

    def test_releases_require_live_producer_evidence(self):
        with patch.object(restore, "api", side_effect=RuntimeError("HTTP 404")) as api:
            with self.assertRaisesRegex(RuntimeError, "HTTP 404"):
                restore.qualify_producer("salts-cnet", cnet_manifest)
            api.assert_called_once_with("salts-cnet", "actions/runs/123/attempts/2")


if __name__ == "__main__":
    unittest.main()
