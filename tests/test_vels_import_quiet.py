"""Importing ceres3.utils.vels must not write to stdout.

It used to print sys.path on import, which every caller of the activity /
1D-product code (correlation imports vels) then echoed once per process.
"""
import os
import subprocess
import sys


def test_vels_import_prints_nothing():
    env = dict(os.environ, MPLBACKEND="Agg")
    out = subprocess.run([sys.executable, "-c", "import ceres3.utils.vels"],
                         capture_output=True, text=True, env=env, check=True)
    assert out.stdout == ""
