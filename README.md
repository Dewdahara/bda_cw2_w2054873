
# 6DATA006W.1 Big Data Analytics – Coursework 2

## 1. Student Information

- **Student ID:** 20231474 | w2054873
- **Terminal digit (D0):** 3
- **Allocated track:** ODD – Consumer Electronics Sales & Purchase Intention
- **Project:** GlobalMart Omnichannel Intelligence Platform

Both GitHub contributor accounts (`Dewdahara` and `DaharaD`) belong to the same student. The different contributor identities resulted from personal and university Git configurations.

## 2. Dataset Information

| Attribute | Details |
|---|---|
| Dataset | Predict Consumer Electronics Sales Dataset |
| Publisher | Rabie El Kharoua |
| Platform | Kaggle |
| Version | Version 1 |
| Date accessed | 30 November 2026 |
| Original filename | consumer_electronics_sales_data.csv |
| Original row count | 9,000 |
| Original column count | 9 |
| Licence | Creative Commons Attribution 4.0 International (CC BY 4.0) |
| Dataset type | Synthetic tabular classification data |

- [Kaggle Dataset](https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset)
- [Dataset Licence – CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)

The original dataset is preserved without modification in `data/raw/`.

The nine original attributes are:

- ProductID
- ProductCategory
- ProductBrand
- ProductPrice
- CustomerAge
- CustomerGender
- PurchaseFrequency
- CustomerSatisfaction
- PurchaseIntent

## 3. Derived Fields and Synthetic Data Provenance

### 3.1 Raw-to-Silver Mapping

The raw-to-Silver process is implemented using:

- `phase1_lakehouse/databricks/01_bronze_ingestion.ipynb` – Raw CSV ingestion into Bronze.
- `phase1_lakehouse/databricks/02_silver_transformation.ipynb` – Silver transformation.
- `phase1_lakehouse/databricks/02_silver_transformation.py` – Exported PySpark mapping script.

The Python script is exported from the final Databricks notebook and requires a configured Databricks environment with authorised ADLS Gen2 access. Bronze ingestion must be completed first. Adjust the storage account and output paths when reproducing the implementation.

| Silver field | Source or generation rule |
|---|---|
| record_id | SHA-256 hash of source checksum and ProductID |
| product_id | ProductID converted to string |
| category | ProductCategory |
| primary_metric | ProductPrice |
| secondary_metric | CustomerSatisfaction |
| target_label | Original PurchaseIntent (0 or 1) |
| event_timestamp | Deterministically generated synthetic timestamp |
| summary_context | Factual text generated from native product attributes |
| scd_value | ProductPrice |

All nine original attributes are retained. Bronze ingestion additionally records `ingest_timestamp`, `source_file` and `source_sha256`.

### 3.2 Synthetic and Derived Data

| Data element | Generation method |
|---|---|
| Silver timestamps | 1 January 2026, 00:00:00 UTC + ((ProductID - 5874) × 300 + 6006) seconds |
| Summary context | Generated from original brand, category, price and satisfaction attributes |
| SCD Type 2 changes | 500 deterministically selected products receive a simulated 10% price increase |
| Streaming events | Simulated view, cart and purchase events |
| Streaming metric | Normalised satisfaction: (CustomerSatisfaction - 3) / 2 |
| Streaming timestamps | Generated from the recorded UTC replay start time |
| Latency | Simulated page-response latency |
| Gold metrics | Aggregations of validated Silver records |
| LLM evidence | One selected product and nine comparable source-derived products |

Generation seed: `6006`, where applicable.

The original dataset contains no native transaction timestamps or customer review text. Generated timestamps, price changes, shopping events and latency values are synthetic. Generated summary text does not represent actual customer reviews.

The original PurchaseIntent classification label is preserved.

## 4. Repository Structure

| Directory / File | Purpose |
|---|---|
| `data/raw/` | Original Kaggle dataset |
| `data/databricks_exports/` | Final Databricks Silver and Gold exports |
| `data/initial_synapse_exports/` | Data exports from the initial Azure Synapse implementation |
| `phase1_lakehouse/` | Lakehouse implementation and raw dataset inspection |
| `phase1_lakehouse/databricks/` | Final Azure Databricks lakehouse implementation |
| `phase1_lakehouse/initial_synapse_implementation/` | Initial Azure Synapse notebooks and Python scripts |
| `phase2_streaming/` | Event producer, Stream Analytics SQL and Azure Functions |
| `phase3_serving/` | Cosmos DB, ADX, KQL and Streamlit dashboard |
| `phase4_mlops/` | AutoML, LLM inference and Content Safety |
| `.streamlit/config.toml` | Streamlit theme and server configuration |
| `.github/workflows/evaluate.yml` | Automated continuous integration workflow |
| `tests/` | Automated unit tests |
| `Implementation_screenshots_and_evidence_Phase_01_to_04/` | Implementation screenshots and execution evidence |
| `requirements.txt` | Project dependencies |
| `requirements-ci.txt` | Automated evaluation dependencies |

## 5. Setup Instructions

### 5.1 Clone the Repository

```bash
git clone https://github.com/Dewdahara/bda_cw2_w2054873.git
cd bda_cw2_w2054873
```

### 5.2 Create a Virtual Environment

For Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Use phase-specific requirements where necessary.

### 5.3 Download and Prepare the Dataset

The original dataset is already available in `data/raw/`.

To download it independently, configure Kaggle CLI authentication and run:

```bash
pip install kaggle
kaggle datasets download -d rabieelkharoua/consumer-electronics-sales-dataset --unzip -p data/raw
```

Inspect the downloaded dataset:

```bash
python phase1_lakehouse/00_inspect_raw.py
```

Verify that the original file contains 9,000 rows and nine columns before proceeding.

Original file SHA-256:

```text
0dae140074c01ed65de238de5214298f3fe15c3ea88d149f3f0a6242625f377e
```

## 6. Implementation and Reproduction

### 6.1 Phase 1 – Lakehouse

Azure Databricks, ADLS Gen2 and Delta Lake are used for the final Bronze, Silver and Gold processing implementation.

The lakehouse was initially implemented using Azure Synapse Analytics before migrating to Azure Databricks. The initial Synapse implementation is retained separately and is not required to execute the final Databricks pipeline.

1. Create or reuse an ADLS Gen2 storage account with hierarchical namespace enabled.
2. Create `bronze`, `silver` and `gold` containers.
3. Upload the original CSV to `bronze/source/`.
4. Configure Azure Databricks compute and authorised ADLS access.
5. Import the notebooks from `phase1_lakehouse/databricks/`.
6. Adjust environment-specific storage paths and execute the notebooks in order.

| Order | Notebook |
|---|---|
| 1 | 01_bronze_ingestion.ipynb |
| 2 | 02_silver_transformation.ipynb |
| 3 | 03_gold_aggregation.ipynb |
| 4 | 04_scd_type2.ipynb |
| 5 | 05_spark_performance.ipynb |
| 6 | 06_data_exports.ipynb |

The exported raw-to-Silver PySpark mapping script is available at:

`phase1_lakehouse/databricks/02_silver_transformation.py`

Alternatively, import this Python script into Databricks as a source notebook and execute it after completing Bronze ingestion. It contains the same transformation logic as `02_silver_transformation.ipynb`.

Execute either the Silver notebook or the exported Python version, not both against the same output path.

The script requires an active Spark session, Delta Lake and authorised ADLS Gen2 access. Update the storage account name and paths to match the reproduction environment.

Download the final exports into `data/databricks_exports/`:

- silver_records.jsonl
- silver_records.parquet
- gold_product_metrics.parquet
- gold_category_metrics.parquet

Use fresh output paths when reproducing the notebooks to avoid overwriting existing evidence.

### 6.2 Phase 2 – Streaming

The streaming pipeline integrates Azure Event Hubs, Azure Stream Analytics, ADLS Gen2, Azure Functions and Application Insights.

Install the producer dependencies:

```bash
pip install -r phase2_streaming/requirements.txt
```

Execute a local dry run:

```bash
python phase2_streaming/producer.py --dry-run --duration 5
```

For live cloud execution:

1. Configure Azure Event Hubs with one Throughput Unit and two partitions.
2. Configure Azure Stream Analytics with one Streaming Unit.
3. Configure the `eventhub-input` input and `streaming-sink` output.
4. Apply `phase2_streaming/asa_query.sql`.
5. Configure ADLS JSON output.
6. Deploy the Azure Function using the supplied deployment script.
7. Configure the required environment variables.
8. Start Stream Analytics and execute the producer.

Required environment variables:

- `EVENTHUB_CONNECTION_STR`
- `EVENTHUB_NAME`

```bash
python phase2_streaming/producer.py --rate 10 --duration 600
```

The Stream Analytics query uses 10-second tumbling windows grouped by category.

The Azure Function triggers an alert when `AvgMetricValue < 0`. This is a coursework-defined threshold, not an observed operational policy.

### 6.3 Phase 3 – Analytical Serving

Azure Cosmos DB, Azure Data Explorer and Streamlit are used for operational and analytical serving.

Prepare the Cosmos DB and ADX datasets:

```bash
python phase3_serving/prepare_cosmos_data.py
python phase3_serving/prepare_adx_data.py
```

Launch the Streamlit dashboard:

```bash
streamlit run phase3_serving/app.py
```

The dashboard supports offline execution using the preserved Gold Parquet exports and local Cosmos DB document snapshot.

For live reproduction, provision the relevant Cosmos DB and ADX services, configure authorised credentials and execute the supplied ingestion, benchmark and KQL scripts.

Cosmos DB uses `/product_id` as its partition key. The three KQL queries are available in `phase3_serving/kql/`.

### 6.4 Phase 4 – MLOps and Responsible AI

Prepare the AutoML datasets and LLM evidence:

```bash
python phase4_mlops/prepare_automl_data.py
python phase4_mlops/prepare_mltable_assets.py
python phase4_mlops/prepare_llm_data.py
```

#### AutoML

Configure an Azure AutoML classification experiment using:

- Target: PurchaseIntent
- Training: 70%
- Validation: 15%
- Independent testing: 15%
- Split seed: 6006
- Maximum experiment duration: 15 minutes

ProductID is excluded from the predictors. The champion model is selected using validation performance before independent test evaluation.

#### LLM Inference

Execute a local dry run:

```bash
python -m phase4_mlops.llm_inference --dry-run
```

The dry run does not require a live model API request.

For live Microsoft Foundry inference, configure the following environment variables:

| Variable | Configuration |
|---|---|
| LLM_PROVIDER | foundry |
| LLM_MODEL | gpt-4.1-mini |
| LLM_AUTH_STYLE | api-key |
| LLM_ENDPOINT | Authorised model endpoint |
| LLM_API_KEY | Authorised model API key |
| CONTENT_SAFETY_ENDPOINT | Authorised Content Safety endpoint |
| CONTENT_SAFETY_KEY | Authorised Content Safety API key |

Execute live inference:

```bash
python -m phase4_mlops.llm_inference
```

The response is validated against the JSON schema and source evidence.

#### Content Safety

The input and output guardrails evaluate Hate, Violence, Sexual and Self-Harm categories. A severity score of 2 or above triggers blocking.

Execute the live safety evaluation:

```bash
python phase4_mlops/evaluate_content_safety.py
```

Preserve existing experimental outputs before rerunning live evaluations.

## 7. Automated Testing and CI/CD

Install the automated evaluation dependencies in a dedicated Python 3.13 virtual environment:

```bash
python -m pip install -r requirements-ci.txt
python -m pip check
python -m ruff check phase4_mlops tests
python -m pytest tests/ -v
```

The automated test suite contains 73 tests.

The GitHub Actions workflow is located at:

`.github/workflows/evaluate.yml`

Automated evaluation does not require Azure credentials or live cloud API requests.

## 8. Execution Environment and Reproducibility

Cloud authentication is managed through environment variables. Credentials are excluded from the repository.

Phase-specific execution evidence is available in `Implementation_screenshots_and_evidence_Phase_01_to_04/`.

### 8.1 Migration from Azure Synapse to Azure Databricks

The lakehouse was initially implemented using Azure Synapse Analytics and was later migrated to Azure Databricks.

The initial implementation is retained in the following directories:

- `phase1_lakehouse/initial_synapse_implementation/` – Original Azure Synapse notebooks and Python scripts.
- `data/initial_synapse_exports/` – Original data exports generated using Azure Synapse.

Earlier Phase 2 and Phase 3 live cloud executions used the initial Synapse exports. Integration with the final Databricks exports was subsequently validated locally.

The original streaming run manifests retain the input paths recorded during execution. The original `data/exports/` directory has since been renamed to `data/initial_synapse_exports/`.

### 8.2 Final Implementation

Azure Databricks is the final lakehouse implementation. The final notebooks and data exports are available in:

- `phase1_lakehouse/databricks/`
- `data/databricks_exports/`

The current event producer, Cosmos DB and ADX data preparation scripts, and Streamlit dashboard Gold data source use the final Databricks exports.

The initial Synapse implementation is retained for reproducibility and implementation traceability and is not required to execute the final Databricks pipeline.

The preserved Databricks data exports support offline reproduction without requiring active Azure services.

## 9. Video Demonstration

The demonstration covers all four implementation phases of the GlobalMart Omnichannel Intelligence Platform.

[Watch the demonstration video – University OneDrive](https://universityofwestminster-my.sharepoint.com/:v:/r/personal/w2054873_westminster_ac_uk/_layouts/15/stream.aspx?id=%2Fpersonal%2Fw2054873_westminster_ac_uk%2FDocuments%2FBig%20Data%20Analytics%20CW2%2F6DATA006W_CW2_w2054873_Demonstration.mp4&nav=eyJyZWZlcnJhbEluZm8iOnsicmVmZXJyYWxBcHAiOiJPbmVEcml2ZUZvckJ1c2luZXNzIiwicmVmZXJyYWxBcHBQbGF0Zm9ybSI6InZpZXciLCJyZWZlcnJhbFZpZXciOiJNeUZpbGVzTGlua0NvcHkifX0&share=cQqFb47cyqsrSqGeNABGmc6JEgUD4vqePml4QFDlOTNwd1edHg)
