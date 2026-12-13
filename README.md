# fabric-data-platform

End-to-end Microsoft Fabric data pipeline: Lakehouse bronze-to-gold, Eventhouse KQL, Power BI semantic model with star schema and RLS, Purview lineage and classification, Fabric Data Agent Q&A, CI/CD with GitHub Actions, and data quality tests.

## Architecture

```
+------------------+     +-------------------+     +------------------+     +--------------------+
|   Eventhouse     |---->|   Lakehouse       |---->|   Power BI       |---->|   Fabric Data      |
|   (KQL)          |     |   Bronze          |     |   Semantic Model |     |   Agent (Q&A)      |
|                  |     |   Silver          |     |   (star schema)  |     |                    |
|   RawTelemetry   |     |   Gold (facts &   |     |   + DAX measures |     |   + RLS (Entra ID) |
|   Eventstream     |     |     dimensions)   |     |   + RLS roles    |     |                    |
+------------------+     +-------------------+     +--------+---------+     +--------+-----------+
       |                          |                       |                        |
       |       +------------------+                       |                        |
       |       |                                         |                        |
       v       v                                         v                        v
+-----------------------------------------------------------------------------------------+
|                                      Purview                                            |
|   Data classification tags (MS.Internal, MS.Confidential, MS.Restricted)              |
|   Lineage tracing across all assets                                                     |
+-----------------------------------------------------------------------------------------+
```

## Data Flow

| Layer | Technology | Purpose | Tables |
|-------|-----------|---------|--------|
| Bronze | Lakehouse (Delta) | Raw ingestion from Eventhouse | `bronze.iot_telemetry` |
| Silver | Lakehouse (Delta) | Dedup, null imputation, DQ flags, derived columns | `silver.telemetry_cleaned` |
| Gold | Lakehouse (Delta) | Star schema aggregations | `gold.fact_telemetry_hourly`, `gold.dim_device`, `gold.dim_date`, `gold.dim_region` |
| Eventhouse | Kusto Query Language | Real-time telemetry ingestion, materialized views | `RawTelemetry`, `MV_Rolling5Min` |
| Semantic Model | Power BI | Star schema with DAX measures and RLS | DirectLake to gold tables |
| Data Agent | Fabric Data Agent | Natural language Q&A over semantic model | Telemetry Q&A with guardrails |

## Design Details

### Star Schema

```
gold.dim_device (1) ---< gold.fact_telemetry_hourly (>-) gold.dim_date
                                  |
                                  >--- gold.dim_region
```

| Table | Key Columns | Grain |
|-------|------------|-------|
| `fact_telemetry_hourly` | device_id, event_date, event_hour, region_norm | 1 row per device per hour per region |
| `dim_device` | device_id, device_tier | Unique devices |
| `dim_date` | date_key (int yyyyMMdd), year, quarter, month, is_weekend | Calendar dates |
| `dim_region` | region_key, region_norm, country | Unique regions |

### DAX Measures

| Measure | Formula | Description |
|---------|---------|-------------|
| `Avg Temperature (C)` | `AVERAGE(avg_temp_c)` | Average hourly temperature |
| `Max Temperature (C)` | `MAX(max_temp_c)` | Peak temperature |
| `High Temp Alerts` | `COUNTROWS where avg_temp_c > 35` | Count of alert-level readings |
| `Avg Humidity (%)` | `AVERAGE(avg_humidity)` | Average humidity |
| `Total Readings` | `SUM(record_count)` | Total telemetry readings |
| `Active Devices` | `DISTINCTCOUNT(device_id)` | Unique active devices |
| `Readings vs Prior Week` | Week-over-week growth % | Trend comparison |
| `YTD Readings` | `TOTALYTD(...)` | Year-to-date total |
| `vs Reading Target` | Actual / target ratio | KPI tracking |

### Row-Level Security (Entra ID)

| Role | Members | Filter |
|------|---------|--------|
| `Regional Manager` | `regional.manager@domain.com` | `dim_region[region_norm] == USERNAME()` |
| `Device Operator` | `operator-001@domain.com` | `dim_device[device_id] IN (SELECT ...)` |
| `Executive` | `ceo@domain.com` | No filter (full access) |

### Purview Classification

| Sensitivity | Assets |
|-------------|--------|
| **Restricted** | `gold.fact_telemetry_hourly` |
| **Confidential** | Power BI semantic model |
| **Internal** | Bronze/silver tables, Eventhouse raw, Dataflows |

## Repository Structure

```
fabric-data-platform/
  notebooks/
    bronze/ingest_events.py       # Bronze ingestion: Eventhouse -> Lakehouse
    silver/clean_telemetry.py     # Silver: dedup, DQ flags, imputation
    gold/build_gold.py             # Gold: star schema dimensions + fact tables
  kql/
    telemetry_raw.kql             # Eventhouse table DDL + retention policy
    telemetry_analytics.kql       # Materialized views, anomaly detection, dashboards
  powerbi/
    semantic_model.json           # Star schema model with relationships and RLS roles
    measures/telemetry_measures.dax  # DAX measures
    rls/
      regional_manager.json       # RLS rule: regional filter
      device_operator.json        # RLS rule: device-level filter
      executive.json              # RLS rule: unrestricted read
  purview/
    classification_registry.json  # Purview sensitivity labels catalog
    dataflow_bronze_ingest.json   # Dataflow asset classification + lineage
    lakehouse_bronze_iot_telemetry.json
    lakehouse_gold_fact_telemetry.json
    semantic_model_telemetry.json
  agent/
    telemetry_agent_config.json   # Fabric Data Agent: connections, guardrails, topics
  ci/.github/workflows/
    fabric-pipeline-cicd.yml      # CI: lint, validate, deploy preview + production
  scripts/
    benchmark.py                  # Synthetic data benchmark (pure Python)
  tests/
    test_data_platform.py         # 27 tests: KQL, Purview, RLS, semantic model, DQ, CI/CD
    requirements.txt
```

## Quick Start

### Prerequisites

- Microsoft Fabric workspace with Lakehouse and Eventhouse
- Python 3.11+, pip
- (For tests) no Spark required -- pure Python tests included

### Setup

```bash
# Clone
git clone https://github.com/ayushgawai/fabric-data-platform.git
cd fabric-data-platform

# Install test dependencies
pip install -r tests/requirements.txt
```

### Run Tests

```bash
# All tests (27 tests covering KQL, Purview, RLS, semantic model, DQ, CI/CD)
pytest tests/test_data_platform.py -v
```

Expected output: **27 passed**

### Run Benchmark

```bash
# Default scale: 10,000 rows
python scripts/benchmark.py

# Larger scale
FABRIC_BENCH_SCALE=100000 python scripts/benchmark.py

# With faulty data injection (DQ validation)
FABRIC_INJECT_FAULTY=1 python scripts/benchmark.py
```

### Benchmark Results (10K rows, pure Python simulation)

```
Data generation:       0.008s  (10,000 rows)
Bronze ingestion:      10,000 rows in 0.001s
Silver cleaning:       10,000 valid, 0 flagged in 0.001s
Gold aggregation:      4 groups in 0.002s
DQ flag counts:        {'valid': 10000}
Total pipeline time:   0.004s
Throughput:            2,828,828.5 rows/sec
```

**Limitations:** Benchmark runs in pure Python (no Spark JVM). Real Fabric pipelines use Spark compute; throughput numbers are lower bounds on actual hardware. Faulty injection demo shows 4% flagged rows when `FABRIC_INJECT_FAULTY=1`.

### Deploy to Fabric

```bash
# Deploy notebooks to Fabric workspace
bash scripts/deploy.sh --workspace-id <ws-id> --token <fabric-token>

# Run pipeline from CLI
fabric_run --workspace-id <ws-id> --notebook notebooks/bronze/ingest_events
fabric_run --workspace-id <ws-id> --notebook notebooks/silver/clean_telemetry
fabric_run --workspace-id <ws-id> --notebook notebooks/gold/build_gold
```

### CI/CD

Push to `main` triggers the GitHub Actions workflow:
1. **lint-and-validate**: Syntax-check notebooks, validate KQL, validate Purview/RLS JSON, run tests
2. **deploy-preview**: (PR only) Stage notebooks for preview
3. **deploy-production**: (main only) Deploy to production Fabric workspace

Configure secrets in your GitHub repo settings:
- `FABRIC_WORKSPACE_ID` -- your Fabric workspace GUID
- `FABRIC_TOKEN` -- service principal token with workspace write access

### Query Eventhouse

```kql
// Latest device readings
.RawTelemetry
| summarize arg_max(event_time, *) by device_id

// Hourly aggregations
.RawTelemetry
| summarize avg_temp=avg(temperature_c), event_count=count() by bin(event_time, 1h), region

// Anomaly detection
.RawTelemetry
| summarize avg_temp=avg(temperature_c), stdev_temp=stdev(temperature_c) by region
```

## Fabric Data Agent

Configured in `agent/telemetry_agent_config.json`:

- **Connections**: Power BI semantic model (DirectLake mode), Lakehouse gold
- **Capabilities**: Time intelligence, what-if analysis, NL-to-DAX, multi-turn reasoning
- **Guardrails**: Blocks PII, credentials, secrets; max 10,000 result rows; 30s query timeout
- **Suggested questions**: Pre-built prompts for operations dashboards

## Honest Limitations

- **Benchmark is pure Python**, not actual PySpark on Fabric compute. Real Spark jobs on Fabric capacity will have different latency characteristics. The simulation validates logic, not hardware performance.
- **Eventhouse connection** in notebooks uses a placeholder URL -- configure `EVENTHOUSE_KUSTO_URL` and `EVENTHOUSE_DB` for real deployments.
- **Entra ID RLS** requires the Power BI semantic model to be published and workspace identity to be configured. The JSON files define rules but Power BI deployment is manual.
- **Purview lineage** is declarative (JSON). Automatic lineage scanning requires Purview scanning rules to be configured in the Fabric admin portal.
- **No actual Fabric API calls** in this repo. Deploy scripts reference Fabric REST API patterns but require valid tokens.
- **Test suite** runs without Spark (pure Python logic). Full integration tests require a running Fabric workspace.

## License

MIT License - Copyright (c) 2026 Ayush Gawai
