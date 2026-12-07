from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from neutral_pipeline.launcher import print_status

raise SystemExit(print_status(ROOT / "config.json"))
