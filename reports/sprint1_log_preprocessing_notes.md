# Sprint 1 — Log Preprocessing

## Objective
Use Apache Spark to preprocess structured logs and build time-window features.

## Input
data/raw/train-ticket/case_*/LOGS_*_structured.csv

## Processing steps
1. Read structured log files.
2. Extract case_id from path.
3. Combine Date and Time to timestamp.
4. Create window_start (1-minute window).
5. Normalize log fields.
6. Extract keyword indicators (error, timeout, failed...).
7. Aggregate by case_id + window_start.

## Output
- data/interim/spark/log_features_all_cases
- data/interim/spark/log_features_model_safe

## Leakage control
Remove:
- error_count
- exception_keyword_count
- error_keyword_count
- failed_keyword_count
- failure_keyword_count

## Special case
case_04 is excluded from multimodal MVP due to missing monitoring and trace data.