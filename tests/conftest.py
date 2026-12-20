import os, sys, tempfile
from pathlib import Path
_tmp = tempfile.mkdtemp(prefix="hc_test_")
os.environ["LAKE_ROOT"] = f"{_tmp}/lake"
os.environ["LANDING_ROOT"] = f"{_tmp}/landing"
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
