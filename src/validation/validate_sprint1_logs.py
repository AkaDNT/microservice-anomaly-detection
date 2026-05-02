from pathlib import Path
from pyspark.sql import functions as F
from src.spark.session import create_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]

FULL_PATH = PROJECT_ROOT / "data/interim/spark/log_features_all_cases"
SAFE_PATH = PROJECT_ROOT / "data/interim/spark/log_features_model_safe"
REPORT_PATH = PROJECT_ROOT / "reports/results/sprint1_validation_report.md"

REQUIRED_FULL_COLUMNS = {
    "case_id",
    "window_start",
    "log_count",
    "info_count",
    "warn_count",
    "warning_count",
    "error_count",
    "debug_count",
    "trace_level_count",
    "unknown_level_count",
    "unique_event_id_count",
    "unique_template_count",
    "unique_reporter_count",
    "exception_keyword_count",
    "error_keyword_count",
    "timeout_keyword_count",
    "failed_keyword_count",
    "failure_keyword_count",
    "retry_keyword_count",
    "unavailable_keyword_count",
    "refused_keyword_count",
    "disconnect_keyword_count",
    "null_keyword_count",
    "top_event_id",
    "top_event_count",
    "case_target_service",
    "is_multimodal_mvp_case",
}

LEAKAGE_COLUMNS = {
    "error_count",
    "exception_keyword_count",
    "error_keyword_count",
    "failed_keyword_count",
    "failure_keyword_count",
}

def main():
    spark = create_spark("ValidateSprint1Logs")

    errors = []

    # Check path tồn tại
    if not FULL_PATH.exists():
        errors.append(f"Missing full feature path: {FULL_PATH}")

    if not SAFE_PATH.exists():
        errors.append(f"Missing safe feature path: {SAFE_PATH}")

    if errors:
        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        REPORT_PATH.write_text("\n".join(errors), encoding="utf-8")
        raise SystemExit("\n".join(errors))

    # Load parquet
    full_df = spark.read.parquet(str(FULL_PATH))
    safe_df = spark.read.parquet(str(SAFE_PATH))

    # Basic stats
    full_count = full_df.count()
    safe_count = safe_df.count()

    full_cols = set(full_df.columns)
    safe_cols = set(safe_df.columns)

    # Check schema
    missing_full_cols = REQUIRED_FULL_COLUMNS - full_cols
    leakage_in_safe = LEAKAGE_COLUMNS.intersection(safe_cols)

    if full_count <= 0:
        errors.append("Full feature table is empty.")

    if safe_count != full_count:
        errors.append(f"Safe rows != full rows: safe={safe_count}, full={full_count}")

    if missing_full_cols:
        errors.append(f"Missing required full columns: {sorted(missing_full_cols)}")

    if leakage_in_safe:
        errors.append(f"Leakage columns still exist in safe table: {sorted(leakage_in_safe)}")

    # Null checks
    null_checks = full_df.select(
        F.sum(F.when(F.col("case_id").isNull() | (F.col("case_id") == ""), 1).otherwise(0)).alias("null_case_id"),
        F.sum(F.when(F.col("window_start").isNull(), 1).otherwise(0)).alias("null_window_start"),
        F.sum(F.when(F.col("log_count") <= 0, 1).otherwise(0)).alias("invalid_log_count"),
    ).collect()[0]

    if null_checks["null_case_id"] != 0:
        errors.append(f"null case_id rows: {null_checks['null_case_id']}")

    if null_checks["null_window_start"] != 0:
        errors.append(f"null window_start rows: {null_checks['null_window_start']}")

    if null_checks["invalid_log_count"] != 0:
        errors.append(f"log_count <= 0 rows: {null_checks['invalid_log_count']}")

    # Duplicate check
    duplicate_count = (
        full_df.groupBy("case_id", "window_start")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_count != 0:
        errors.append(f"Duplicate case_id + window_start rows: {duplicate_count}")

    # Case count
    case_count = full_df.select("case_id").distinct().count()

    if case_count != 10:
        errors.append(f"Expected 10 cases, got {case_count}")

    # case_04 check
    case04 = (
        full_df.filter(F.col("case_id").contains("case_04"))
        .select("is_multimodal_mvp_case")
        .first()
    )

    if case04 and case04[0] is not False:
        errors.append("case_04 must have is_multimodal_mvp_case = False")

    # Write report
    report_lines = []
    report_lines.append("# Sprint 1 Validation Report\n")

    report_lines.append(f"- Full rows: {full_count}")
    report_lines.append(f"- Safe rows: {safe_count}")
    report_lines.append(f"- Cases: {case_count}")
    report_lines.append(f"- Duplicate rows: {duplicate_count}")

    report_lines.append("\n## Errors\n")

    if errors:
        report_lines.append("Status: FAIL\n")
        for e in errors:
            report_lines.append(f"- {e}")
    else:
        report_lines.append("Status: PASS")

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(report_lines), encoding="utf-8")

    print("\n".join(report_lines))

    spark.stop()

    if errors:
        raise SystemExit("Validation failed.")

if __name__ == "__main__":
    main()