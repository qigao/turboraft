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
