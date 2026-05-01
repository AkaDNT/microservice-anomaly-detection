# Sprint 1 Output Contract

## Input
data/raw/train-ticket/case_*/LOGS_*_structured.csv

## Aggregation key
case_id + window_start

## Required columns
- case_id
- window_start
- log_count
- info_count
- warn_count
- warning_count
- error_count
- debug_count
- trace_level_count
- unknown_level_count
- unique_event_id_count
- unique_template_count
- unique_reporter_count
- exception_keyword_count
- error_keyword_count
- timeout_keyword_count
- failed_keyword_count
- failure_keyword_count
- retry_keyword_count
- unavailable_keyword_count
- refused_keyword_count
- disconnect_keyword_count
- null_keyword_count
- top_event_id
- top_event_count
- case_target_service
- is_multimodal_mvp_case

## Leakage columns
- error_count
- exception_keyword_count
- error_keyword_count
- failed_keyword_count
- failure_keyword_count