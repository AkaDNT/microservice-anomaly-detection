from pathlib import Path
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "train-ticket"
RESULTS_DIR = PROJECT_ROOT / "reports" / "results"


def find_first(base_dir: Path, pattern: str):
    matches = sorted(base_dir.glob(pattern))
    return matches[0] if matches else None


def build_case_inventory() -> pd.DataFrame:
    case_dirs = sorted([
        p for p in RAW_DIR.iterdir()
        if p.is_dir() and p.name.startswith("case_")
    ])

    rows = []

    for case_dir in case_dirs:
        structured_logs = find_first(case_dir, "*_structured.csv")
        templates = find_first(case_dir, "*_templates.csv")
        raw_logs = find_first(case_dir, "LOGS_*.txt")
        potential_anomalies = find_first(case_dir, "potentialAnomalies_*.txt")

        monitoring_dirs = [
            p for p in case_dir.iterdir()
            if p.is_dir() and p.name.startswith("Monitoring_")
        ]

        trace_dirs = [
            p for p in case_dir.iterdir()
            if p.is_dir() and (
                p.name.startswith("Traces_")
                or p.name.startswith("Trace_")
                or p.name.startswith("ts-")
            )
        ]
        trace_dirs = [p for p in trace_dirs if p.name != "MicroRCA"]

        rows.append({
            "case_id": case_dir.name,
            "case_path": str(case_dir.relative_to(PROJECT_ROOT)),
            "raw_log_file": str(raw_logs.relative_to(PROJECT_ROOT)) if raw_logs else None,
            "structured_log_file": str(structured_logs.relative_to(PROJECT_ROOT)) if structured_logs else None,
            "template_file": str(templates.relative_to(PROJECT_ROOT)) if templates else None,
            "monitoring_dir": str(monitoring_dirs[0].relative_to(PROJECT_ROOT)) if monitoring_dirs else None,
            "num_monitoring_dirs": len(monitoring_dirs),
            "trace_dir": str(trace_dirs[0].relative_to(PROJECT_ROOT)) if trace_dirs else None,
            "num_trace_dirs": len(trace_dirs),
            "potential_anomalies_file": str(potential_anomalies.relative_to(PROJECT_ROOT)) if potential_anomalies else None,
        })

    return pd.DataFrame(rows)


def main():
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    df = build_case_inventory()
    out_path = RESULTS_DIR / "case_inventory.csv"
    df.to_csv(out_path, index=False)

    print(f"Saved: {out_path}")
    print(df)


if __name__ == "__main__":
    main()