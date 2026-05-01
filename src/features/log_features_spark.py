from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from src.config.settings import RAW_DIR, SPARK_INTERIM_DIR, RESULTS_DIR, WINDOW_SIZE
from src.spark.session import create_spark


def get_structured_log_glob() -> str:
    """
    Return glob path for all structured log CSV files.

    Expected input:
    data/raw/train-ticket/case_*/LOGS_*_structured.csv
    """
    return str(RAW_DIR / "case_*" / "LOGS_*_structured.csv")


def add_case_id(df: DataFrame) -> DataFrame:
    """
    Extract case_id from Spark input file path.

    Example:
    .../train-ticket/case_05_order_springboot_2_7_1_20220711/LOGS_...
    -> case_05_order_springboot_2_7_1_20220711
    """
    df = df.withColumn("source_file", F.input_file_name())

    return df.withColumn(
        "case_id",
        F.regexp_extract(
            F.col("source_file"),
            r"train-ticket[/\\](case_[^/\\]+)[/\\]",
            1,
        ),
    )


def add_timestamp_columns(df: DataFrame) -> DataFrame:
    """
    Build timestamp and 1-minute window_start from Date + Time.
    """
    df = df.withColumn(
        "timestamp_text",
        F.concat_ws(" ", F.col("Date").cast("string"), F.col("Time").cast("string")),
    )

    df = df.withColumn(
        "timestamp",
        F.to_timestamp(F.col("timestamp_text"), "yyyy-MM-dd HH:mm:ss.SSS"),
    )

    df = df.withColumn(
        "window_start",
        F.date_trunc(WINDOW_SIZE, F.col("timestamp")),
    )

    return df


def add_normalized_columns(df: DataFrame) -> DataFrame:
    """
    Normalize common structured log columns.
    """
    return (
        df
        .withColumn("Level", F.upper(F.trim(F.coalesce(F.col("Level"), F.lit("UNKNOWN")))))
        .withColumn("Content", F.coalesce(F.col("Content").cast(StringType()), F.lit("")))
        .withColumn("EventId", F.coalesce(F.col("EventId").cast(StringType()), F.lit("UNKNOWN")))
        .withColumn("EventTemplate", F.coalesce(F.col("EventTemplate").cast(StringType()), F.lit("UNKNOWN")))
        .withColumn("LoggingReporter", F.coalesce(F.col("LoggingReporter").cast(StringType()), F.lit("")))
    )


def add_keyword_flags(df: DataFrame) -> DataFrame:
    """
    Add keyword indicators from Content + EventTemplate.
    """
    text_col = F.lower(F.concat_ws(" ", F.col("Content"), F.col("EventTemplate")))

    return (
        df
        .withColumn("exception_keyword", text_col.rlike(r"\bexception\b").cast("int"))
        .withColumn("error_keyword", text_col.rlike(r"\berror\b").cast("int"))
        .withColumn("timeout_keyword", text_col.rlike(r"\btimeout\b|\btimed out\b").cast("int"))
        .withColumn("failed_keyword", text_col.rlike(r"\bfailed\b").cast("int"))
        .withColumn("failure_keyword", text_col.rlike(r"\bfailure\b").cast("int"))
        .withColumn("retry_keyword", text_col.rlike(r"\bretry\b|\bretrying\b").cast("int"))
        .withColumn("unavailable_keyword", text_col.rlike(r"\bunavailable\b").cast("int"))
        .withColumn("refused_keyword", text_col.rlike(r"\brefused\b").cast("int"))
        .withColumn("disconnect_keyword", text_col.rlike(r"\bdisconnect\b|\bdisconnected\b").cast("int"))
        .withColumn("null_keyword", text_col.rlike(r"\bnull\b|\bnone\b").cast("int"))
    )


def add_case_metadata(df: DataFrame) -> DataFrame:
    """
    Add case-level metadata.

    case_target_service is metadata only, not a model feature.
    case_04 is excluded from multimodal MVP because it does not contain standard
    Monitoring and Trace folders.
    """
    return (
        df
        .withColumn(
            "case_target_service",
            F.when(F.col("case_id").contains("admin_basic_info"), F.lit("ts-admin-basic-info-service"))
            .when(F.col("case_id").contains("auth"), F.lit("ts-auth-service"))
            .when(F.col("case_id").contains("order"), F.lit("ts-order-service"))
            .otherwise(F.lit("unknown")),
        )
        .withColumn(
            "is_multimodal_mvp_case",
            (~F.col("case_id").contains("case_04")).cast("boolean"),
        )
    )


def build_top_event_features(df: DataFrame) -> DataFrame:
    """
    Build top EventId and top EventId count for each case/window.
    """
    event_counts = (
        df.groupBy("case_id", "window_start", "EventId")
        .agg(F.count("*").alias("event_count"))
    )

    w = Window.partitionBy("case_id", "window_start").orderBy(
        F.desc("event_count"),
        F.asc("EventId"),
    )

    top_events = (
        event_counts
        .withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .select(
            "case_id",
            "window_start",
            F.col("EventId").alias("top_event_id"),
            F.col("event_count").alias("top_event_count"),
        )
    )

    return top_events


def build_log_features(df: DataFrame) -> DataFrame:
    """
    Aggregate structured logs into log feature table.
    Key: case_id + window_start.
    """
    base_features = (
        df.groupBy("case_id", "window_start")
        .agg(
            F.count("*").alias("log_count"),

            F.sum(F.when(F.col("Level") == "INFO", 1).otherwise(0)).alias("info_count"),
            F.sum(F.when(F.col("Level") == "WARN", 1).otherwise(0)).alias("warn_count"),
            F.sum(F.when(F.col("Level") == "WARNING", 1).otherwise(0)).alias("warning_count"),
            F.sum(F.when(F.col("Level") == "ERROR", 1).otherwise(0)).alias("error_count"),
            F.sum(F.when(F.col("Level") == "DEBUG", 1).otherwise(0)).alias("debug_count"),
            F.sum(F.when(F.col("Level") == "TRACE", 1).otherwise(0)).alias("trace_level_count"),
            F.sum(F.when(F.col("Level") == "UNKNOWN", 1).otherwise(0)).alias("unknown_level_count"),

            F.approx_count_distinct("EventId").alias("unique_event_id_count"),
            F.approx_count_distinct("EventTemplate").alias("unique_template_count"),
            F.approx_count_distinct("LoggingReporter").alias("unique_reporter_count"),

            F.sum("exception_keyword").alias("exception_keyword_count"),
            F.sum("error_keyword").alias("error_keyword_count"),
            F.sum("timeout_keyword").alias("timeout_keyword_count"),
            F.sum("failed_keyword").alias("failed_keyword_count"),
            F.sum("failure_keyword").alias("failure_keyword_count"),
            F.sum("retry_keyword").alias("retry_keyword_count"),
            F.sum("unavailable_keyword").alias("unavailable_keyword_count"),
            F.sum("refused_keyword").alias("refused_keyword_count"),
            F.sum("disconnect_keyword").alias("disconnect_keyword_count"),
            F.sum("null_keyword").alias("null_keyword_count"),

            F.min("timestamp").alias("window_min_timestamp"),
            F.max("timestamp").alias("window_max_timestamp"),
        )
    )

    top_events = build_top_event_features(df)

    features = (
        base_features
        .join(top_events, on=["case_id", "window_start"], how="left")
        .withColumn("top_event_id", F.coalesce(F.col("top_event_id"), F.lit("UNKNOWN")))
        .withColumn("top_event_count", F.coalesce(F.col("top_event_count"), F.lit(0)))
    )

    features = add_case_metadata(features)

    return features


def build_summary(raw_df: DataFrame, feature_df: DataFrame) -> DataFrame:
    """
    Build per-case summary for validation and report.
    """
    raw_summary = (
        raw_df.groupBy("case_id")
        .agg(
            F.count("*").alias("raw_rows"),
            F.sum(F.when(F.col("timestamp").isNotNull(), 1).otherwise(0)).alias("valid_timestamp_rows"),
            F.min("timestamp").alias("min_timestamp"),
            F.max("timestamp").alias("max_timestamp"),
        )
    )

    feature_summary = (
        feature_df.groupBy("case_id")
        .agg(
            F.count("*").alias("num_windows"),
            F.sum("log_count").alias("total_logs_after_aggregation"),
            F.sum("error_count").alias("total_error_logs"),
            F.sum("warn_count").alias("total_warn_logs"),
            F.first("is_multimodal_mvp_case").alias("is_multimodal_mvp_case"),
        )
    )

    return raw_summary.join(feature_summary, on="case_id", how="left")


def build_model_safe_features(feature_df: DataFrame) -> DataFrame:
    """
    Create model-safe version by removing direct error-derived columns.

    This avoids feature leakage if labels are later derived from anomaly/error periods.
    """
    leakage_risk_cols = [
        "error_count",
        "exception_keyword_count",
        "error_keyword_count",
        "failed_keyword_count",
        "failure_keyword_count",
    ]

    return feature_df.drop(*leakage_risk_cols)


def main() -> None:
    spark = create_spark("Sprint1_LogPreprocessing_Spark")

    log_glob = get_structured_log_glob()

    print(f"Reading structured logs from: {log_glob}")

    raw_logs = (
        spark.read
        .option("header", "true")
        .option("multiLine", "false")
        .option("escape", "\"")
        .csv(log_glob)
    )

    print("Raw schema:")
    raw_logs.printSchema()

    logs = (
        raw_logs
        .transform(add_case_id)
        .transform(add_timestamp_columns)
        .transform(add_normalized_columns)
        .transform(add_keyword_flags)
        .filter(F.col("case_id") != "")
        .filter(F.col("timestamp").isNotNull())
        .cache()
    )

    print("Loaded logs by case:")
    logs.groupBy("case_id").count().orderBy("case_id").show(50, truncate=False)

    features = build_log_features(logs).cache()
    model_safe = build_model_safe_features(features)
    summary = build_summary(logs, features)

    full_out = str(SPARK_INTERIM_DIR / "log_features_all_cases")
    safe_out = str(SPARK_INTERIM_DIR / "log_features_model_safe")
    summary_out = str(RESULTS_DIR / "spark_log_preprocessing_summary")

    print("Writing output files...")

    (
        features
        .repartition("case_id")
        .write
        .mode("overwrite")
        .partitionBy("case_id")
        .parquet(full_out)
    )

    (
        model_safe
        .repartition("case_id")
        .write
        .mode("overwrite")
        .partitionBy("case_id")
        .parquet(safe_out)
    )

    (
        summary
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(summary_out)
    )

    print("Saved:")
    print(f"- {full_out}")
    print(f"- {safe_out}")
    print(f"- {summary_out}")

    print("Feature schema:")
    features.printSchema()

    print("Summary:")
    summary.orderBy("case_id").show(50, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()