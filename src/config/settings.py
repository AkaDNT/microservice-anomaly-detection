from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw" / "train-ticket"

INTERIM_DIR = DATA_DIR / "interim"
SPARK_INTERIM_DIR = INTERIM_DIR / "spark"

REPORTS_DIR = PROJECT_ROOT / "reports"
RESULTS_DIR = REPORTS_DIR / "results"

WINDOW_SIZE = "minute"
RANDOM_STATE = 42