# Football Analytics Platform

A reproducible, research-oriented ELT and data-quality validation platform for football analytics.

This repository implements a multi-layer testing workflow for cloud-native ELT pipelines using **Apache Airflow**, **dbt**, **DuckDB**, **Snowflake**, **Amazon S3**, and **OpenAI GPT-4.1-mini**.

## Architecture

```mermaid
flowchart LR
    API[TheSportsDB API] -->|scripts/ingest_data.py| S3[(Amazon S3 raw JSON)]
    S3 -->|read_json_auto| STG[stg_matches]
    subgraph DuckDB["dbt on DuckDB"]
        STG --> FCT[fct_matches]
        STG --> DIM[dim_teams]
        FCT --> TRN[fct_training_dataset]
    end
    LLM[llm_tests: OpenAI generates dbt tests] --> MERGE[merge into schema.yml]
    MERGE --> TEST[dbt test: manual + LLM tests]
    DuckDB --> TEST
    DuckDB -->|experiments/migrate_duckdb_to_snowflake.py| SF[(Snowflake)]
    SF --> CMP[cross-store comparison]
    DuckDB --> CMP
    TEST --> EXP[anomaly experiments and usefulness audit]
    EXP --> SUM[research summary]
    SF --> DASH[Streamlit dashboard + match predictor]
    AF{{Airflow DAG football_multi_layer_validation}} -.orchestrates.-> API
    AF -.-> TEST
    AF -.-> EXP
```

## Repository structure

```text
airflow/                     # DAGs and orchestration support
dbt_project/                 # dbt models, schemas, generated tests, schema versions
llm_tests/                   # LLM prompts, generation, merge logic
experiments/                 # anomaly evaluation, usefulness audit, runtime logging, summaries
dashboard/                   # optional dashboard layer
docs/                        # setup and reproducibility notes
```

## Main research result

In the final comparator-based evaluation:
- weak manual-only baseline: **7 / 16**
- manual-expanded comparator: **16 / 16**
- manual-plus-LLM: **16 / 16**

## Quick start

### Clone
```bash
git clone https://github.com/igargouri10/football-analytics-platform.git
cd football-analytics-platform
```

### Create virtual environment

> **Python 3.11 required.** Python 3.12+ is not yet compatible with `dbt-common`/`mashumaro`.

**Windows PowerShell**
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

**macOS / Linux**
```bash
python3.11 -m venv .venv
source .venv/bin/activate
```

### Install dependencies
```bash
pip install -r requirements.txt
```

### Configure environment
Copy `.env.example` to `.env` and fill in your values.

### Configure dbt
Copy `.dbt/profiles.example.yml` into your local dbt profiles directory and customize it.

### Start Airflow (optional — Docker required)
```bash
docker compose up -d
```
The DAG `football_multi_layer_validation` orchestrates the full pipeline.
All experiments below can also be run standalone without Airflow.

### Run local dbt workflow
```bash
cd dbt_project
dbt run --profiles-dir "$HOME/.dbt"
dbt test --profiles-dir "$HOME/.dbt"
cd ..
```

### Generate and merge LLM tests
```bash
python -m llm_tests.generate_dbt_tests
```

### Run comparator experiment
```bash
python -m experiments.run_multibatch_anomaly_experiment
```

### Run usefulness audit
```bash
python -m experiments.run_generated_test_usefulness_audit
```

### Run C5 stability
```bash
python experiments/c5_stability/run_c5_stability.py
python experiments/c5_stability/summarize_c5_results.py
```

## Key artifacts

- `dbt_project/generated_tests/generation_summary.json`
- `dbt_project/schema_versions/schema.manual_baseline.yml`
- `dbt_project/schema_versions/schema.manual_expanded.yml`
- `dbt_project/schema_versions/schema.llm_merged.yml`
- `experiments/multibatch_anomaly_results/final_summary.json`
- `experiments/usefulness_audit/generated_test_usefulness_summary.json`
- `experiments/runtime_logs/latest_pipeline_runtime.json`
- `experiments/c5_stability/c5_aggregate_summary.json`

## Recommended GitHub contents

Keep in the repo:
- source code
- schema versions
- prompts
- setup docs
- small summary artifacts needed for reproducibility

Do **not** commit:
- `.env`
- real credentials
- `.venv/`
- large local databases
- Airflow runtime junk
- `__pycache__/`

## Troubleshooting

### `Could not find profile named ...`
Check:
- `dbt_project/dbt_project.yml`
- your local `profiles.yml`
- `--profiles-dir`

### `Env var required but not provided`
Make sure `.env` is loaded into the current shell session.

### DuckDB file lock on Windows
Use a copied DuckDB file for generation or experiments instead of the live `dbt_project/target/dbt.duckdb`.

### `No module named llm_tests...`
Run modules with `-m`, for example:
```bash
python -m llm_tests.generate_dbt_tests
```
