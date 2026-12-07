from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from neutral_pipeline.launcher import stop_background

raise SystemExit(stop_background(ROOT / "config.json"))
