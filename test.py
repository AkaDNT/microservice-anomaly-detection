from pyspark.sql import functions as F
from src.spark.session import create_spark

spark = create_spark("CheckSprint1Output")

full = spark.read.parquet("data/interim/spark/log_features_all_cases")
safe = spark.read.parquet("data/interim/spark/log_features_model_safe")

print("Full rows:", full.count())
print("Safe rows:", safe.count())

print("Full schema:")
full.printSchema()

print("Per-case summary:")
full.groupBy("case_id").agg(
    F.count("*").alias("num_windows"),
    F.sum("log_count").alias("total_logs"),
    F.sum("error_count").alias("total_error_logs"),
    F.sum("warn_count").alias("total_warn_logs"),
    F.first("is_multimodal_mvp_case").alias("is_multimodal_mvp_case"),
).orderBy("case_id").show(50, truncate=False)

leakage_cols = {
    "error_count",
    "exception_keyword_count",
    "error_keyword_count",
    "failed_keyword_count",
    "failure_keyword_count",
}

print("Leakage cols in full:", leakage_cols.intersection(set(full.columns)))
print("Leakage cols in safe:", leakage_cols.intersection(set(safe.columns)))

spark.stop()