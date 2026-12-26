"""Tests of the runner's options; nothing is started."""
import pathlib
import subprocess
import sys
import unittest

RUN=pathlib.Path(__file__).resolve().parent/'run.py'


class OptionTests(unittest.TestCase):
    def test_sweep_needs_a_manifest(self):
        r=subprocess.run([sys.executable,str(RUN),'--mode','sweep'],capture_output=True,text=True)
        self.assertEqual(r.returncode,2)
        self.assertIn('--manifest is required for sweep',r.stderr)


if __name__=='__main__': unittest.main()
