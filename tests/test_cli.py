"""Verify sensor-ingest-backpressure through the installed command."""
import json
import subprocess
import tempfile
import unittest
from pathlib import Path


class CommandTests(unittest.TestCase):
    """Compare command results with independently specified cases."""

    def test_examples(self):
        """Check valid outputs and diagnostic failures through JSON and process status."""
        cases = [('stall and reconnect',
          {'capacity': 2, 'drop_connection': True, 'readings': [11, 12, 13, 14, 15]},
          {'received': [11, 12, 13, 14, 15],
           'peak_buffer': 2,
           'source_waited': True,
           'retries': [11],
           'buffer_remaining': 0,
           'stream_complete': True},
          None),
         ('small healthy stream',
          {'capacity': 2, 'drop_connection': False, 'readings': [9]},
          {'received': [9],
           'peak_buffer': 1,
           'source_waited': False,
           'retries': [],
           'buffer_remaining': 0,
           'stream_complete': True},
          None),
         ('insufficient readings',
          {'capacity': 2, 'drop_connection': True, 'readings': [1, 2]},
          None,
          'enough readings')]
        with tempfile.TemporaryDirectory() as work:
            scenario = Path(work) / "scenario.json"
            for name, payload, expected, diagnostic in cases:
                with self.subTest(case=name):
                    scenario.write_text(json.dumps(payload), encoding="utf-8")
                    result = subprocess.run(["sensor-ingest-backpressure", scenario], capture_output=True,
                                            text=True, timeout=8)
                    if diagnostic is None:
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(json.loads(result.stdout), expected)
                    else:
                        self.assertEqual(result.returncode, 2)
                        self.assertEqual(result.stdout, "")
                        self.assertIn(diagnostic, result.stderr)
