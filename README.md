# 6DATA006W.1 Big Data Analytics - Coursework 2

- Student ID: 20231474 | w2054873
- Terminal digit (D0): 3
- Allocated track: ODD - Consumer Electronics Sales & Purchase Intention
- Video demonstration link: Pending final video assembly and upload

## Dataset provenance

- Dataset title: Predict Consumer Electronics Sales Dataset
- Dataset URL: https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset
- Publisher: Rabie El Kharoua (Kaggle user: rabieelkharoua)
- Version: Version 1 (478.37 kB)
- Expected update frequency: Never
- Date accessed: 30 November 2026
- Native file: consumer_electronics_sales_data.csv (478,367 bytes)
- Rows / columns: 9,000 / 9
- Columns: ProductID, ProductCategory, ProductBrand, ProductPrice, CustomerAge, CustomerGender, PurchaseFrequency, CustomerSatisfaction, PurchaseIntent
- Licence: Creative Commons Attribution 4.0 International (CC BY 4.0)
- Licence URL: https://creativecommons.org/licenses/by/4.0/
- Dataset nature: Publisher-generated synthetic, tabular classification data.
- Attribution: Dataset "Predict Consumer Electronics Sales Dataset" by Rabie El Kharoua, published on Kaggle and used under CC BY 4.0.
- SHA-256 of data/raw/consumer_electronics_sales_data.csv: 0dae140074c01ed65de238de5214298f3fe15c3ea88d149f3f0a6242625f377e

The original file is preserved without modification in `data/raw/`. Derived fields, aggregations, generated timestamps, simulated price changes and streaming events are documented separately to distinguish them from the original published observations.

## Verified properties of the original file

- No empty values in any column.
- No duplicate rows.
- 9,000 unique ProductID values, stored as integers in the source.
- PurchaseIntent: 1 = 5,098 rows; 0 = 3,902 rows.
- No native timestamp column.
- No native free-text customer review column.

### Product category distribution

| Category | Records |
|---|---:|
| Laptops | 1,842 |
| Smartphones | 1,841 |
| Smart Watches | 1,810 |
| Tablets | 1,769 |
| Headphones | 1,738 |
| Total | 9,000 |

### Product brand distribution

| Brand | Records |
|---|---:|
| Samsung | 1,854 |
| HP | 1,820 |
| Sony | 1,790 |
| Other Brands | 1,776 |
| Apple | 1,760 |
| Total | 9,000 |

## Project overview

GlobalMart's analytical pipeline integrates batch lakehouse processing, simulated real-time streaming, analytical serving, purchase-intention prediction and evidence-grounded product summarisation.

The architecture supports consistent product analytics, customer satisfaction monitoring, historical price tracking and evidence-based business decision-making.

The published dataset is synthetic. Therefore, analytical results demonstrate the proposed architecture rather than representing actual customer transactions or observed shopping behaviour.

## Repository structure

| Path | Purpose |
|---|---|
| `data/raw/` | Unmodified original Kaggle CSV |
| `data/databricks_exports/` | Final Silver and Gold data exports |
| `data/exports/` | Historical exports retained for earlier execution evidence |
| `phase1_lakehouse/databricks/` | Six final Databricks notebooks |
| `phase2_streaming/` | Event producer, Stream Analytics SQL, Azure Function and deployment scripts |
| `phase3_serving/` | Cosmos DB, ADX and Streamlit scripts |
| `phase4_mlops/` | AutoML preparation, LLM evidence, prompt construction and validation |
| `tests/` | Automated unit tests |
| `.github/workflows/evaluate.yml` | Planned continuous integration workflow |
| `evidence/` | Phase-specific execution screenshots |

## Phase 1: Azure Databricks, ADLS Gen2 and Delta Lake

### Platform configuration

| Component | Configuration |
|---|---|
| Storage platform | Azure Data Lake Storage Gen2 |
| Storage account | stbdacw2dahara |
| Storage resource group | rg-bda-cw2 |
| Azure region | Korea Central |
| Storage containers | bronze, silver, gold |
| Databricks workspace | dbw-bda-cw2-dahara |
| Databricks Runtime | 16.4 LTS |
| Apache Spark version | 3.5.2 |
| Compute configuration | Single node |
| Virtual machine | Standard_D4d_v4 |
| CPU | 4 cores |
| Memory | 16 GB |
| Photon | Disabled |
| Auto-termination | 10 minutes |
| Lakehouse storage format | Delta Lake |

Azure Databricks provides Spark-based data processing, while ADLS Gen2 provides persistent storage independently of compute resources.

Delta Lake supports transactional consistency, reliable transformations and atomic updates to historical product records.

### Notebook execution order

Import the notebooks from `phase1_lakehouse/databricks/` and execute them in the following order.

| Notebook | Task | Output |
|---|---|---|
| `01_bronze_ingestion.ipynb` | Bronze ingestion | `bronze/databricks/delta/electronics` |
| `02_silver_transformation.ipynb` | Silver transformation | `silver/databricks/delta/electronics` |
| `03_gold_aggregation.ipynb` | Gold aggregation | `gold/databricks/delta/category_metrics` and `product_metrics` |
| `04_scd_type2.ipynb` | SCD Type 2 | `gold/databricks/delta/Dim_ProductState` |
| `05_spark_performance.ipynb` | RDD and DataFrame comparison | Execution plans, lineage, timings and Spark UI evidence |
| `06_data_exports.ipynb` | Data export | `gold/databricks/exports/` |

### 1.1 Bronze ingestion

The original CSV is uploaded unchanged to:

`bronze/source/consumer_electronics_sales_data.csv`

Bronze ingestion validates the source header, explicit schema, SHA-256 checksum, record count and native values.

All nine original attributes are preserved.

The following operational metadata fields are added:

| Metadata field | Purpose |
|---|---|
| `ingest_timestamp` | Records the ingestion time |
| `source_file` | Identifies the original source file |
| `source_sha256` | Supports source integrity verification |

Bronze ingestion timestamps are operational metadata and do not represent original customer transaction dates.

#### Bronze results

| Validation | Result |
|---|---:|
| Original records | 9,000 |
| Bronze records | 9,000 |
| Original attributes | 9 |
| Added metadata fields | 3 |
| Total Bronze columns | 12 |

### 1.1 Silver transformation

The Silver layer validates, standardises and enriches Bronze records while retaining their original native attributes.

Silver contains:

- Nine original native attributes.
- Three Bronze metadata fields.
- Nine standardised analytical fields.
- Three generated-data provenance fields.

Total: 24 columns.

#### Standardised Silver data contract

| Silver field | Data type | Source or generation rule |
|---|---|---|
| `record_id` | STRING | SHA-256 hash of source checksum, pipe separator and native ProductID |
| `product_id` | STRING | ProductID cast to string |
| `category` | STRING | ProductCategory |
| `primary_metric` | DOUBLE | ProductPrice in original published units |
| `secondary_metric` | DOUBLE | CustomerSatisfaction on a scale of 1–5 |
| `target_label` | INT | Original PurchaseIntent binary label (0/1) |
| `event_timestamp` | TIMESTAMP | Deterministically generated synthetic timestamp |
| `summary_context` | STRING | Factual text derived from brand, category, price and satisfaction |
| `scd_value` | DOUBLE | Original ProductPrice |

The Silver Delta table is partitioned by `category` to support category-based analytical filtering.

#### Generated-data provenance

| Field | Value |
|---|---|
| `event_timestamp_origin` | synthetic |
| `summary_context_origin` | generated from native attributes |
| `generation_seed` | 6006 |

The generated timestamp follows the deterministic rule:

`2026-01-01 00:00:00 UTC + ((ProductID - 5874) × 300 + 6006) seconds`

These timestamps are synthetic and must not be interpreted as actual transaction dates.

The `summary_context` field is generated using a fixed factual template based on native product attributes. It does not contain original customer reviews or invented customer quotations.

The seed is used where applicable to synthetic generation and deterministic selection. Ordinary aggregations and operational ingestion timestamps do not depend on the seed.

#### Data quality and business-key rules

- Validate required native fields.
- Validate numeric data types and acceptable value ranges.
- Preserve the original PurchaseIntent classification label.
- Validate ProductID and record_id uniqueness.
- Reject duplicate identifiers through validation rather than silently removing observations.
- Use product_id as the product business key.

Every ProductID occurs once in the original dataset. Therefore, no original observations required deduplication, and repeated-product event ordering was unnecessary for the native source snapshot.

#### Silver results

| Validation | Result |
|---|---:|
| Input records | 9,000 |
| Valid Silver records | 9,000 |
| Invalid records | 0 |
| Unique product IDs | 9,000 |
| Unique record IDs | 9,000 |
| Total columns | 24 |
| Product categories | 5 |

### 1.1 Gold aggregation

The Gold layer contains business-ready analytical summaries derived from validated Silver records.

Two aggregation levels are produced:

- Category-level aggregation.
- Category and product-level aggregation.

#### Gold metrics

| Metric | Description |
|---|---|
| `record_count` | Number of source observations |
| `avg_primary_metric` | Mean product price in original dataset units |
| `avg_secondary_metric` | Mean customer satisfaction |
| `positive_target_rate` | Proportion of original PurchaseIntent labels equal to 1 |

#### Gold results

| Gold table | Records |
|---|---:|
| Category metrics | 5 |
| Product metrics | 9,000 |

Since each ProductID occurs once, every product-level group contains one original observation. Category-level aggregates provide broader comparisons across products.

The Gold layer supports GlobalMart's reporting and product benchmarking without repeatedly processing the original raw dataset.

### 1.2 Slowly Changing Dimension Type 2

The `Dim_ProductState` Delta table maintains historical product price versions.

#### Initial dimension

- One current version per product.
- Original ProductPrice retained.
- `valid_from` derived from the generated Silver timestamp.
- `valid_to` initially NULL.
- `is_current` initially true.
- `value_origin` identifies native values.

#### Synthetic change generation

- Generation seed: 6006.
- Select 500 distinct products deterministically using xxhash64 of product_id and the generation seed.
- Use product_id as the selection tie-breaker.
- Increase the selected product prices by 10%.
- Round updated prices to two decimal places.
- Set the effective timestamp to one day after the latest generated Silver timestamp.
- Label new price versions as synthetic_price_change.

The original Kaggle dataset remains unchanged.

#### Atomic Delta MERGE

A single atomic Delta MERGE:

1. Identifies changed product prices.
2. Expires the previous current version.
3. Sets the previous version's valid_to.
4. Inserts the updated product version.
5. Marks the new version as current.
6. Preserves the historical version for auditing.

The implementation validates one current version per product and matching historical validity boundaries. Repeat-batch protection prevents unnecessary duplicate historical versions.

#### SCD Type 2 results

| Metric | Result |
|---|---:|
| Initial product versions | 9,000 |
| Selected products | 500 |
| Expired versions | 500 |
| Inserted versions | 500 |
| Final historical versions | 9,500 |
| Current versions | 9,000 |

This enables GlobalMart to preserve historical price changes and analyse product states over time without overwriting previous values.

### 1.3 Spark execution and performance comparison

The RDD and DataFrame implementations perform the same analytical task using the validated Silver records.

Task:

- Filter CustomerSatisfaction values less than or equal to 2.
- Group records by product category and brand.
- Count low-satisfaction observations.

#### Execution results

| Metric | RDD | DataFrame |
|---|---:|---:|
| Low-satisfaction records | 3,589 | 3,589 |
| Category-brand groups | 25 | 25 |
| Median execution time | 0.5738 seconds | 0.4708 seconds |

Both implementations return identical analytical results.

The DataFrame implementation achieved approximately 18% lower median elapsed time in the recorded benchmark.

#### RDD execution

- Uses map and reduceByKey transformations.
- Exposes the RDD dependency lineage through toDebugString().
- Requires shuffle operations for grouped aggregation.

#### DataFrame execution

- Uses Spark SQL and the Catalyst optimiser.
- Supports partial and final hash aggregation.
- Uses exchange operations for grouped processing.
- Supports Adaptive Query Execution.
- Demonstrates WholeStageCodeGen.

Execution plans, RDD lineage and Spark UI stage evidence are retained in:

`evidence/phase1_databricks/`

The benchmark uses the original dataset size and a single-node compute configuration. Consequently, the measured performance difference should not be generalised directly to larger distributed production workloads.

### Final Databricks exports

| File | Records | Purpose |
|---|---:|---|
| `silver_records.jsonl` | 9,000 | Streaming producer |
| `silver_records.parquet` | 9,000 | Cosmos DB, ADX and LLM data preparation |
| `gold_product_metrics.parquet` | 9,000 | Product analytics and dashboard |
| `gold_category_metrics.parquet` | 5 | Category analytics and dashboard |

The final exports are stored in:

`data/databricks_exports/`

Exported datasets were read back and validated against source counts and native attributes.

Earlier cloud execution evidence in Phases 2 and 3 relates to the historical lakehouse exports. The final Databricks integration was subsequently validated locally. Historical cloud results are not presented as newly executed Databricks-backed cloud runs.

## Phase 2: Real-time streaming

### Architecture

Azure Event Hubs → Azure Stream Analytics → ADLS Gen2 → Azure Functions → Application Insights

### 2.1 Event producer

The asynchronous Python producer generates simulated shopping events using validated electronics records.

Supported event types:

- view
- cart
- purchase

The generated events represent simulated shopping activity rather than an observed customer clickstream.

#### Streaming JSON contract

| Field | Description |
|---|---|
| `event_id` | Generated event identifier |
| `product_id` | Product identifier |
| `category` | Product category |
| `event_type` | Simulated shopping event |
| `metric_value` | Normalised customer satisfaction |
| `latency_ms` | Simulated page-response latency |
| `event_timestamp` | Generated replay timestamp |

Normalised satisfaction:

`metric_value = (CustomerSatisfaction - 3) / 2`

The resulting metric ranges from -1 to 1.

- Generation seed: 6006.
- Recorded event rate: 10 events per second.
- Replay timestamps are generated from a recorded UTC replay-start time.
- Latency values are simulated.
- Run manifests distinguish dry runs from live event sends.

#### Event Hubs configuration

| Component | Configuration |
|---|---|
| Event hub | shop-events |
| Pricing tier | Basic |
| Throughput units | 1 |
| Partitions | 2 |

### 2.2 Azure Stream Analytics

Azure Stream Analytics processes shopping events using 10-second event-time tumbling windows grouped by category.

Calculated metrics:

- Event count.
- Average normalised satisfaction.
- Maximum simulated response latency.

Results are written as line-separated JSON to the ADLS Gen2 `streaming-sink` container, partitioned by date and hour.

The configured target was one Streaming Unit. Historical allocation remains subject to final evidence verification.

### 2.3 Azure Functions

The Python v2 Azure Function uses a Linux Consumption deployment and an Event Grid-based blob trigger.

The function evaluates Stream Analytics output and generates structured Application Insights traces.

Alert rule:

`AvgMetricValue < 0`

This identifies negative average satisfaction within a streaming window. It is a demonstration threshold rather than an observed GlobalMart operational policy.

#### Recorded manual function tests

| Category | Average metric | Result |
|---|---:|---|
| Laptops | -0.175 | Alert |
| Tablets | 0.125 | Normal |

#### Recorded producer results

| Run | Successful sends |
|---|---:|
| Live run 1 | 100 |
| Live run 2 | 6,000 |
| Live run 3 | 6,000 |
| Total | 12,100 |

Zero failed sends were recorded in these three successful runs. An earlier failed-event log is retained separately.

The final producer was subsequently dry-run against the Databricks Silver JSONL export, generating 50 simulated events with zero failures and no live API sends.

#### Limitations

- Deterministic event identifiers may repeat across separate runs.
- Repeated blob notifications may reprocess streaming windows.
- Distinct alert identifiers support reporting but do not guarantee exactly-once processing.
- Simulated events and latency values are not actual customer activity.

Azure streaming resources were removed after testing. The independent ADLS storage was retained.

## Phase 3: Analytical serving

### 3.1 Azure Cosmos DB

Azure Cosmos DB provides product-level document retrieval using a serverless configuration.

- Partition key: `/product_id`
- Document id: product_id
- Maximum prepared documents: 1,000

#### Partition-key justification

Product-level partitioning supports targeted point reads and distributes records across high-cardinality logical partitions.

Category-level partitioning would concentrate documents into only five logical partition-key values.

The final Databricks sample contains 1,000 distinct products.

Historical live Request Unit measurements are retained separately from the regenerated Databricks sample.

### 3.2 Azure Data Explorer

Azure Data Explorer supports analytical queries over cleaned source-derived electronics records.

Implemented analytical tasks:

- Calculate the 95th percentile of product prices by category.
- Calculate mean customer satisfaction by category.
- Perform term-based searches over generated summary_context.
- Calculate daily category-level record counts using generated timestamps.

The final local ingestion preparation contains 9,000 records.

Generated timestamps and narrative fields are explicitly identified and are not represented as original source attributes.

### 3.3 Streamlit dashboard

The Streamlit dashboard supports historical analytics and individual product retrieval.

#### Dashboard features

- Interactive category filters.
- Product and category KPI cards.
- Customer satisfaction distribution.
- Lowest-rated product analysis.
- Searchable product selection.
- Manual product ID entry.
- Invalid product ID handling.
- Cached data retrieval.

#### Data sources

| Data source | Purpose |
|---|---|
| `data/databricks_exports/gold_product_metrics.parquet` | Product analytics |
| `data/databricks_exports/gold_category_metrics.parquet` | Category analytics |
| `phase3_serving/outputs/cosmos_documents_databricks.json` | Offline product lookup |

#### Operational modes

Live mode uses Azure Cosmos DB point reads.

Offline mode uses locally preserved product documents and Gold Parquet exports without requiring active Azure services.

Live Cosmos DB retrieval was demonstrated before teardown. The Cosmos DB account was deleted on 14 December 2026.

Offline dashboard operation was subsequently tested.

## Phase 4: Machine learning and responsible AI

### 4.1 Azure AutoML

The AutoML implementation predicts the original PurchaseIntent binary classification label.

Data preparation script:

`phase4_mlops/prepare_automl_data.py`

#### Original predictor variables

- ProductCategory
- ProductBrand
- ProductPrice
- CustomerAge
- CustomerGender
- PurchaseFrequency
- CustomerSatisfaction

ProductID is excluded from the model predictors to prevent identifier-based learning.

PurchaseIntent is retained exclusively as the target variable.

#### Data preparation

| Metric | Value |
|---|---:|
| Original observations | 9,000 |
| Predictor variables | 7 |
| Generation seed | 6006 |
| Training proportion | 80% |
| Validation proportion | 20% |
| Training observations | 7,200 |
| Validation observations | 1,800 |
| Overlapping product IDs | 0 |

A deterministic product-group-aware split supports leakage prevention.

Saved outputs:

- `automl_train.csv`
- `automl_validation.csv`
- `automl_split_membership.csv`
- `automl_preparation_summary.json`

AutoML evaluation evidence is retained. Final ROC-AUC, F1 score, confusion matrix and feature importance results will be reconciled with the technical report.

### 4.2 Foundation model summarisation

#### Source data preparation

Script:

`phase4_mlops/prepare_llm_data.py`

The script reconciles the original source dataset with the final Databricks Silver records before selecting ten source-derived records.

The selected evidence consists of one focal product and nine price-comparable products from the same category and brand.

Each product identifier corresponds to one original observation. Therefore, the peer records are comparisons rather than repeated observations of the focal product.

#### Selected product and peer group

| Attribute | Value |
|---|---|
| Focal product ID | 10040 |
| Category | Laptops |
| Brand | Samsung |
| Focal records | 1 |
| Peer records | 9 |
| Total evidence records | 10 |
| Candidate peer products | 390 |
| Peer mean price | 215.77 |
| Peer mean satisfaction | 2.89/5 |
| Positive peer purchase intentions | 6/9 |
| Positive peer purchase-intention rate | 66.67% |

Peer selection is deterministic using ascending absolute price difference and product ID as a tie-breaker.

#### Grounded inference

Script:

`phase4_mlops/llm_inference.py`

Supporting files:

- `phase4_mlops/llm_output_schema.json`
- `phase4_mlops/outputs/llm_source_records.json`
- `phase4_mlops/outputs/llm_prompt.json`

The inference script constructs an evidence-grounded prompt and validates structured JSON responses.

Required response fields:

- `key_findings`
- `evidence_fields`
- `recommended_action`

The grounding rules prohibit invented customer review quotations, unsupported measurements and fabricated evidence values.

Authentication is environment-based. API credentials must not be committed to the repository.

The dry-run execution validates:

- JSON output schema.
- Ten source-derived records.
- Peer aggregates.
- Grounded prompt construction.
- Prompt reproducibility.

The dry run does not make a model API request.

The GitHub Models endpoint diagnostic returned a non-JSON response. Successful live inference and a genuine model-generated JSON response remain pending.

### 4.3 Content safety and continuous integration

Automated tests are stored in:

`tests/test_llm_inference.py`

The recorded local execution successfully passed 25 unit tests covering:

- Source record validation.
- Duplicate identifier rejection.
- Aggregate validation.
- JSON schema validation.
- Required response fields.
- Fabricated evidence rejection.
- Unsupported reference rejection.
- Prompt grounding requirements.
- Prompt reproducibility.

Separate benign and adversarial content safety tests remain to be completed across the following categories:

- Hate
- Violence
- Sexual
- Self-Harm

The GitHub Actions workflow will be implemented in:

`.github/workflows/evaluate.yml`

The workflow will perform Python linting and automated unit testing on Git pushes.

Local fixture-based tests do not constitute live model inference or content safety service results.

## Reproduction and setup instructions

Run local commands from the repository root.

Create and activate a Python virtual environment and install the required dependencies.

```bash
pip install -r requirements.txt
```

Use phase-specific requirements where necessary.

Never commit API keys, connection strings, Kaggle credentials or `.env` secrets.

### Dataset acquisition

The original CSV is already preserved in `data/raw/`.

To download it again, configure Kaggle CLI authentication using the official Kaggle account settings and execute:

```bash
pip install kaggle
kaggle datasets download -d rabieelkharoua/consumer-electronics-sales-dataset --unzip -p data/raw
```

Inspect the original dataset:

```bash
python phase1_lakehouse/00_inspect_raw.py
```

Compare the file checksum, record count, column count and native statistics against the documented source properties before processing.

### Phase 1 reproduction

1. Create or reuse an ADLS Gen2 storage account with hierarchical namespace enabled.
2. Create bronze, silver and gold containers.
3. Upload the original CSV to `bronze/source/`.
4. Create a compatible Azure Databricks workspace and Spark compute configuration.
5. Configure authorised ADLS access using a supported identity or credential mechanism.
6. Import the six notebooks from `phase1_lakehouse/databricks/`.
7. Adjust the storage account and environment-specific paths.
8. Execute notebooks 01–06 in order.
9. Export the notebooks with execution outputs.
10. Capture Spark UI, Delta Lake and storage evidence.
11. Download the four final exports into `data/databricks_exports/`.
12. Terminate compute after execution.

Use fresh output paths for independent reproduction runs to avoid unintentionally overwriting existing evidence or historical Delta tables.

### Phase 2 reproduction

Install the producer dependencies:

```bash
pip install -r phase2_streaming/requirements.txt
```

Execute a local dry run:

```bash
python phase2_streaming/producer.py --dry-run --duration 5
```

For live execution:

1. Provision Azure Event Hubs using Basic tier, one throughput unit and two partitions.
2. Provision Azure Stream Analytics capped at one Streaming Unit.
3. Configure the input alias `eventhub-input`.
4. Configure the output alias `streaming-sink`.
5. Configure ADLS JSON line-separated output partitioned by date and hour.
6. Apply `phase2_streaming/asa_query.sql`.
7. Review and execute `deploy_function.sh` from Azure Cloud Shell Bash.
8. Configure environment variables EVENTHUB_CONNECTION_STR and EVENTHUB_NAME using authorised credentials.
9. Start Stream Analytics.
10. Execute the producer.

```bash
python phase2_streaming/producer.py --rate 10 --duration 600
```

Collect streaming output and Application Insights evidence.

Review `teardown.sh` before execution and verify that every deletion target belongs exclusively to the streaming deployment.

Retain the independent Phase 1 storage account.

### Phase 3 offline reproduction

Prepare the final Cosmos DB and ADX datasets:

```bash
python phase3_serving/prepare_cosmos_data.py
python phase3_serving/prepare_adx_data.py
```

Launch the Streamlit dashboard:

```bash
streamlit run phase3_serving/app.py
```

Live cloud reproduction requires provisioning the relevant Cosmos DB and ADX services, configuring authorised environment credentials and executing the saved upload, benchmark and KQL scripts.

Review resource costs and teardown requirements before provisioning.

### Phase 4 local reproduction

Prepare the AutoML data:

```bash
python phase4_mlops/prepare_automl_data.py
```

Prepare the LLM source evidence:

```bash
python phase4_mlops/prepare_llm_data.py
```

Validate the grounded prompt:

```bash
python phase4_mlops/llm_inference.py --dry-run
```

Execute the unit tests:

```bash
python -m pytest tests/test_llm_inference.py -v
```

Live inference requires a working authorised model endpoint and the environment variables specified in the inference script.

Review model pricing before using a paid endpoint.

Content safety and CI execution instructions will be finalised following implementation.

## Evidence and resource teardown

Phase-specific screenshots are retained in the `evidence/` directory.

The final Databricks notebooks, Silver and Gold exports, execution screenshots and demonstration recordings have been preserved.

Historical streaming and Cosmos DB resources have been removed following execution and evidence collection.

Databricks workspace teardown remains pending final verification of:

- Technical report completeness.
- Notebook backups.
- Exported datasets.
- Execution screenshots.
- Demonstration recordings.
- Independent ADLS storage.

The independent ADLS storage account must be retained.

Before submission, verify that no unnecessary compute instances, model endpoints or managed networking resources remain active.

## Outstanding submission items

- Final technical report verification.
- Final AutoML evaluation metrics reconciliation.
- Successful live foundation model inference.
- Validated model-generated JSON output.
- Content safety testing.
- GitHub Actions workflow and passing CI evidence.
- Final demonstration video link.
- Final resource teardown verification.


### Authorship Clarification

Both GitHub contributor accounts (`Dewdahara` and `DaharaD`) belong to the same student, Dewdahara De Silva (w2054873). The two contributor identities resulted from different Git configurations associated with personal and university email addresses. All contributions to this repository were completed independently by the same student.
