from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pipeline.demo import demo


class ProcessRecoveryTests(unittest.TestCase):
    def test_real_worker_exits_and_cli_recovery(self) -> None:
        with TemporaryDirectory() as directory:
            report = demo(Path(directory) / "queue.db")
        cases = report["scenarios"]
        self.assertEqual(cases["local_crash_before_commit"]["attempt"], 2)
        self.assertEqual(cases["local_crash_after_commit"]["attempt"], 1)
        self.assertEqual(cases["external_timeout"]["state"], "uncertain")
        self.assertNotIn("SYNTHETIC_PRIVATE_MARKER", str(report))
