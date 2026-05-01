# Dataset Inventory — Train-Ticket Anomaly Dataset

## 1. Dataset source

- Dataset name: Train-Ticket anomaly dataset
- Source: Zenodo
- Dataset URL: https://zenodo.org/records/6979726
- Main telemetry sources:
  - Logs
  - Jaeger traces
  - Prometheus KPI / metrics
- Purpose: microservice anomaly detection from multimodal telemetry data.

## 2. Dataset structure

The dataset is organized by anomaly/configuration cases. The working dataset folder contains one original folder named `anomalies` and ten normalized case folders named from `case_01` to `case_10`.

For the project implementation, only the normalized `case_*` folders will be used to avoid duplicated records and long path names.

Each case folder usually contains four main types of files:

| Data type                | File/folder pattern             | Description                                                                                            | Usage                                         |
| ------------------------ | ------------------------------- | ------------------------------------------------------------------------------------------------------ | --------------------------------------------- |
| Raw logs                 | `LOGS_*.txt`                    | Original application log text file.                                                                    | Reference only.                               |
| Structured logs          | `LOGS_*.txt_structured.csv`     | Parsed log records with `LineId`, `Date`, `Time`, `Level`, `Content`, `EventId`, `EventTemplate`, etc. | Main input for log features.                  |
| Log templates            | `LOGS_*.txt_templates.csv`      | Parsed log templates and template counts.                                                              | Optional reference for log template analysis. |
| Metrics / KPI            | `Monitoring_*.json_YYYY-MM-DD/` | Monitoring data exported as multiple JSON files, including CPU, memory and network metrics.            | Main input for metric features.               |
| Traces                   | `Traces_*` or `Trace_*` folder  | Jaeger trace data exported as JSON files per service.                                                  | Main input for trace and graph features.      |
| Potential anomaly labels | `potentialAnomalies_*.txt`      | Potential anomaly intervals or anomaly descriptions.                                                   | Candidate source for label generation.        |

The dataset contains the following normalized case folders:

| Case ID | Folder name                                        | Main target                                             |
| ------- | -------------------------------------------------- | ------------------------------------------------------- | --- |
| case_01 | `case_01_admin_basic_info_spring_1_5_22`           | Admin basic info service / Spring version configuration |
| case_02 | `case_02_auth_mongo_4_4_15_20220713`               | Auth service / MongoDB 4.4.15                           |
| case_03 | `case_03_auth_mongo_5_0_9_20220706`                | Auth Mongo / MongoDB 5.0.9                              |
| case_04 | `case_04_auth_mongodb_4_4_15_20220727`             | Auth MongoDB / MicroRCA data only                       |
| case_05 | `case_05_order_springboot_2_7_1_20220711`          | Order service / Spring Boot Starter Parent 2.7.1        |
| case_06 | `case_06_order_mongodb_driver_3_0_4_20220713`      | Order service / MongoDB driver 3.0.4                    |
| case_07 | `case_07_order_mongodb_4_2_2_20220712`             | Order service / MongoDB 4.2.2                           |
| case_08 | `case_08_order_mongodb_4_4_15_20220712`            | Order service / MongoDB 4.4.15                          |
| case_09 | `case_09_order_springdata_mongodb_1_5_22_20220711` | Order service / Spring Data MongoDB 1.5.22              |
| case_10 | `case_10_order_springdata_mongodb_2_0_0_20220711`  | Order service / Spring Data MongoDB 2.0.0               |     |

## 3. Logs

### 3.1. General information

- File path: `TBD`
- File format: CSV
- Number of rows: `131,569`
- Number of columns: `10`
- Data status: already parsed / structured logs
- Main use in project:
  - build log-based anomaly detection features
  - aggregate log statistics by time window
  - compare log-only baseline with multimodal fusion model

### 3.2. Columns

| Column            | Data type | Description                                                          | Usage                                                       |
| ----------------- | --------- | -------------------------------------------------------------------- | ----------------------------------------------------------- |
| `LineId`          | `int64`   | Sequential log line identifier.                                      | Usually not used as model feature.                          |
| `Date`            | `object`  | Log date, e.g. `2022-07-27`.                                         | Combined with `Time` to create timestamp.                   |
| `Time`            | `object`  | Log time with millisecond precision, e.g. `20:58:25.607`.            | Combined with `Date` to create timestamp.                   |
| `Level`           | `object`  | Log severity level, e.g. `INFO`.                                     | Used to count INFO/WARN/ERROR logs.                         |
| `Number`          | `int64`   | Numeric field from parsed log data.                                  | Need further inspection before deciding usage.              |
| `LoggingReporter` | `object`  | Logger/thread/class information, e.g. controller/service class name. | Can be used to infer component or service-level context.    |
| `Content`         | `object`  | Original log message content.                                        | Used for keyword-based features and optional text features. |
| `EventId`         | `object`  | Parsed log event/template ID.                                        | Used to count event frequency and unique events.            |
| `EventTemplate`   | `object`  | Parsed log template, e.g. `Config <*> delete success`.               | Used for template-based log features.                       |
| `ParameterList`   | `object`  | Extracted parameters from the log template.                          | Optional; not used in MVP unless needed.                    |

### 3.3. Sample records

Example rows from the log file:

| Date         | Time           | Level  | Content                                             | EventId    | EventTemplate                      |
| ------------ | -------------- | ------ | --------------------------------------------------- | ---------- | ---------------------------------- |
| `2022-07-27` | `20:58:25.607` | `INFO` | `Config 23 delete success`                          | `369171cd` | `Config <*> delete success`        |
| `2022-07-27` | `20:58:25.602` | `INFO` | `Delete config`                                     | `e2392c3b` | `<*> config`                       |
| `2022-07-27` | `20:58:25.594` | `INFO` | `[Admin Basic Info Service][Delete Config by admin` | `9f86b7a5` | `[Admin Basic Info <*> <*> by <*>` |

### 3.4. Timestamp handling

The log file does not contain a single timestamp column. Timestamp will be created by combining:

```text
Date + " " + Time
```

## 4. Metrics

### 4.1. General information

- File location pattern: `data/raw/train-ticket/case_*/Monitoring_*.json_YYYY-MM-DD/*.json`
- File format: JSON
- Data source type: monitoring / KPI / Prometheus-like metrics
- Storage layout: one metric variable per JSON file inside each `Monitoring_*` directory
- Main use in project:
  - build metric-based anomaly detection features
  - aggregate CPU, memory and network metrics by time window
  - compare metric-only baseline with multimodal fusion model

### 4.2. Metric file patterns found

The monitoring directories contain metrics such as:

| Metric file pattern                                                               | Metric group           | Planned usage                 |
| --------------------------------------------------------------------------------- | ---------------------- | ----------------------------- |
| `*_container_cpu_usage_seconds_total.json`                                        | Container CPU          | CPU usage feature             |
| `*_container_memory_working_set_bytes.json`                                       | Container memory       | Memory usage feature          |
| `*_container_network_transmit_packets_total.json`                                 | Container network      | Network transmit feature      |
| `*_node_cpu_seconds_total.json`                                                   | Node CPU               | Node-level CPU feature        |
| `*_node_memory_MemAvailable_bytes.json`                                           | Node memory            | Available memory feature      |
| `*_node_memory_MemTotal_bytes.json`                                               | Node memory            | Total memory reference        |
| `*_node_network_transmit_packets_total.json`                                      | Node network           | Node network transmit feature |
| `*_node_namespace_pod_container_container_cpu_usage_seconds_total_sum_irate.json` | Pod/container CPU rate | CPU rate feature              |
| `*_node_namespace_pod_container_container_memory_working_set_bytes.json`          | Pod/container memory   | Pod memory feature            |

### 4.3. Initial observations

- The automatic file-type guessing step did not initially detect metric files because the dataset uses the folder prefix `Monitoring_...` instead of explicit names such as `metrics`, `kpi`, or `prometheus`.
- Metrics are stored as multiple JSON files per case, where each JSON file appears to represent one metric variable.
- Metric extraction should iterate through all `Monitoring_*` folders under `case_*`.
- For the MVP, the project should prioritize a small set of robust metrics: CPU, memory and network.
- `case_04` is different from other cases because it contains `MicroRCA` CSV files instead of the standard `Monitoring_*` and `Trace_*` folders. This case should be handled separately or excluded from the first MVP.

### 4.4. Required next step

For each metric JSON file, inspect:

- timestamp field
- metric value field
- metric name
- service / pod / container labels
- whether values are stored as a list of `[timestamp, value]` pairs or as flat JSON records

## 5. Traces

### 5.1. General information

- File location pattern: `data/raw/train-ticket/case_*/Traces_*/*.json` or `data/raw/train-ticket/case_*/Trace_*/*.json`
- File format: JSON
- Storage layout: multiple trace JSON files per case, usually one file per service.
- Main use in project:
  - build trace-based latency and request-flow features
  - extract service dependency information
  - build lightweight graph features for the proposed model

### 5.2. Initial observations

- Most cases contain a trace folder named `Traces_*`.
- `case_03` uses the singular folder name `Trace_*`, so trace discovery code must support both `Trace_*` and `Traces_*`.
- Trace folders contain JSON files named by service, such as `ts-auth-service`, `ts-order-service`, `ts-payment-service`, `ts-user-service`, `ts-voucher-service`, etc.
- Trace data is suitable for building service-level and graph-level features.

### 5.3. Planned trace features

| Feature                | Description                                                 |
| ---------------------- | ----------------------------------------------------------- |
| `trace_count`          | Number of traces in a time window.                          |
| `span_count`           | Number of spans in a time window.                           |
| `avg_duration`         | Average span/trace duration.                                |
| `max_duration`         | Maximum span/trace duration.                                |
| `p95_duration`         | 95th percentile duration.                                   |
| `error_span_count`     | Number of spans with error/status failure if available.     |
| `service_call_count`   | Number of service calls extracted from trace relationships. |
| `unique_service_count` | Number of unique services participating in traces.          |

### 5.4. Graph feature plan

A lightweight service dependency graph will be built from trace data:

- Node: service
- Edge: caller service -> callee service
- Edge weight: call count or average latency

Planned graph features:

| Feature            | Description                              |
| ------------------ | ---------------------------------------- |
| `num_nodes`        | Number of services in the window graph.  |
| `num_edges`        | Number of service dependency edges.      |
| `avg_degree`       | Average service degree.                  |
| `max_degree`       | Maximum service degree.                  |
| `avg_edge_latency` | Average latency over service-call edges. |
| `max_edge_latency` | Maximum latency over service-call edges. |
