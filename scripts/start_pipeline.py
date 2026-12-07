from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from neutral_pipeline.launcher import start_background

raise SystemExit(start_background(ROOT / "config.json"))
