# 6DATA006W.1 Big Data Analytics - Coursework 2

- Student ID: 20231474 | w2054873
- Terminal digit (D0): 3
- Allocated track: ODD - Consumer Electronics Sales & Purchase Intention
- Video demonstration link: [FILL - added at submission]

## Dataset provenance
- Dataset title: Predict Consumer Electronics Sales Dataset
- Dataset URL: https://www.kaggle.com/datasets/rabieelkharoua/consumer-electronics-sales-dataset
- Publisher: Rabie El Kharoua (Kaggle user: rabieelkharoua)
- Version: Version 1 (478.37 kB); last updated "2 years ago" as shown on the Kaggle page
- Date accessed: 30 November 2026
- Native file: consumer_electronics_sales_data.csv (478,367 bytes)
- Rows / columns: 9,000 / 9
- Columns: ProductID, ProductCategory, ProductBrand, ProductPrice, CustomerAge, CustomerGender, PurchaseFrequency, CustomerSatisfaction, PurchaseIntent
- Licence (as stated on Kaggle): Attribution 4.0 International
- Attribution: Dataset "Predict Consumer Electronics Sales Dataset" by Rabie El Kharoua, Kaggle, used under the licence stated above. The original file is kept unmodified in data/raw/.
- SHA-256 of data/raw/consumer_electronics_sales_data.csv: 0dae140074c01ed65de238de5214298f3fe15c3ea88d149f3f0a6242625f377e

## Verified properties of the original file
- No empty values in any column
- No duplicate rows
- 9,000 unique ProductID values (stored as integers in the source)
- PurchaseIntent: 1 = 5,098 rows, 0 = 3,902 rows
- ProductCategory: Laptops 1,842; Smartphones 1,841; Smart Watches 1,810; Tablets 1,769; Headphones 1,738
- ProductBrand: Samsung 1,854; HP 1,820; Sony 1,790; Other Brands 1,776; Apple 1,760
- The file has no timestamp column and no free-text review column

## Derived and synthetic data
All derived Silver/Gold fields, simulated events (view, cart, purchase), generated timestamps, generated price changes and summary_context text are produced by the scripts in this repository, are deterministic from a documented seed, and are not original Kaggle observations. Details are added per phase below.

## Repository structure
- data/raw/ - unmodified Kaggle download
- data/exports/ - Silver/Gold copies exported from the lakehouse for Phase 3
- phase1_lakehouse/ - Bronze/Silver/Gold, SCD Type 2, execution plans
- phase2_streaming/ - producer, Stream Analytics, Azure Function
- phase3_serving/ - Cosmos DB, ADX KQL, Streamlit
- phase4_mlops/ - AutoML, LLM script, content safety
- .github/workflows/evaluate.yml - CI
- evidence/ - screenshots referenced in the Technical Report

## Phase 1: Lakehouse (Azure Synapse Spark + ADLS Gen2 + Delta Lake)

### Platform
- Storage: ADLS Gen2 account `stbdacw2dahara` (resource group `rg-bda-cw2`, Korea Central) with containers `bronze`, `silver`, `gold`.
- Compute: Azure Synapse Analytics workspace `syn-bda-cw2-dahara` (resource group `rg-bda-cw2-compute`), Apache Spark pool `sparksmall` (Memory Optimized, Small nodes, 3 nodes, auto-pause 15 min), runtime Apache Spark 3.5 with Delta Lake. The pool was deleted after the Phase 1 run; the storage was kept.
- Why Synapse instead of Azure Databricks: an Azure Databricks classic cluster could not start because the subscription's VM vCPU quota was reported as unavailable, and the account has no permission to request a quota increase. Synapse Spark pools use a separate per-workspace vCore quota.

### Notebooks (run in this order)
Each notebook is stored twice: `.ipynb` with the outputs of the recorded run (execution log), and `.py` with the same code.

| Notebook | Task | Output |
|---|---|---|
| `01_bronze_ingest` | 1.1 Bronze | `bronze/delta/consumer_electronics_raw` |
| `02_silver_gold` | 1.1 Silver, Gold | `silver/delta/consumer_electronics_clean` (partitioned by `category`), `silver/delta/consumer_electronics_rejects`, `gold/delta/product_metrics`, `gold/delta/category_metrics` |
| `03_scd2_dim_product_state` | 1.2 SCD Type 2 | `silver/delta/scd_change_batches/price_change_001`, `gold/delta/dim_product_state` |
| `04_execution_plans` | 1.3 RDD vs DataFrame | No tables (plans, lineage, timings) |
| `05_export_for_serving` | Hand-off to Phase 3 | `gold/exports/*` (copied to `data/exports/`) |

The original CSV is uploaded unchanged to `bronze/source/consumer_electronics_sales_data.csv`.

### Bronze rules
- The CSV is read with every column as a string (no type inference) and FAILFAST on malformed rows, so no value is changed or dropped.
- Added metadata columns (not Kaggle fields): `ingest_timestamp` (UTC), `source_file`, `source_provenance` (dataset, URL, file, access date), `source_row_number` (1-based row position in the CSV), `ingest_batch_id`.
- Result: 9,000 rows.

### Silver rules and raw-to-Silver mapping
- Reject rule: a row is rejected when `ProductID` is empty or not purely numeric; rejects go to `consumer_electronics_rejects` with a `reject_reason`. Result: 0 of 9,000 rows rejected.
- Native fields are cast to their types (INT/DOUBLE) and kept under their original names.
- Data-quality checks (all 0): failed casts, satisfaction outside 1-5, intent or gender outside {0, 1}, price <= 0.

| Silver field | Type | Source / rule |
|---|---|---|
| `record_id` | STRING | Source file name + ":" + 6-digit row position, e.g. `consumer_electronics_sales_data.csv:000001` (unique for all 9,000 rows) |
| `product_id` | STRING | `ProductID` as text |
| `category` | STRING | `ProductCategory` (partition column) |
| `primary_metric` | DOUBLE | `ProductPrice` (currency unit as published; not stated in the source) |
| `secondary_metric` | DOUBLE | `CustomerSatisfaction` (1-5) |
| `target_label` | INT | `PurchaseIntent` (original label) |
| `event_timestamp` | TIMESTAMP | **Generated**: 2026-01-01T00:00:00Z + (source_row_number - 1) x 300 s |
| `summary_context` | STRING | **Generated**: "Brand {ProductBrand}, category {ProductCategory}, priced at {ProductPrice:.2f} (currency as published), customer satisfaction {CustomerSatisfaction} of 5." |
| `scd_value` | DOUBLE | `ProductPrice` (price history for SCD Type 2) |
| `generated_fields`, `generation_rule` | STRING | Label every row's generated columns and the rule used |

Business key and ordering: `product_id` is the business key. Every product_id occurs once in the source; if one occurred more than once, the row latest in source order (`source_row_number`) would be the current state.

### Gold rules
Grouped by `category, product_id` (`product_metrics`) and by `category` (`category_metrics`):
- `record_count`
- `avg_primary_metric`: mean price, in the dataset's unstated currency unit
- `avg_secondary_metric`: mean customer satisfaction on the 1-5 scale
- `target_rate`: share of records with PurchaseIntent = 1 (0 to 1)

Because every product_id occurs once, each product-level group holds one record; the category table gives the comparison across categories.

### SCD Type 2 (Dim_ProductState)
- Initial load: one current version per product from Silver (`valid_from` = generated event_timestamp, `valid_to` = NULL, `is_current` = true).
- Synthetic change batch `price_change_001` (labelled `is_synthetic` = true, base Kaggle data unchanged): the first 500 products by numeric ProductID are numbered r = 1..500; pct = (r mod 11) - 5, giving -5% to +5%; new price = round(base price x (1 + pct/100), 2). When pct = 0 (46 products) the price is left unchanged to test change detection. Effective from 2026-03-01T00:00:00Z.
- One atomic Delta MERGE closes the old version (`is_current` = false, `valid_to` = effective date) and inserts the new version (`is_current` = true, `valid_to` = NULL).
- Result: 454 versions closed and 454 inserted, 9,454 rows, 9,000 current. Rerunning the same batch changed nothing.

### Execution plans (Task 1.3)
Low-satisfaction records (`CustomerSatisfaction <= 2`, 3,589 records) counted by `ProductCategory` and `ProductBrand` (25 groups), once with RDD `map`/`reduceByKey` and once with the DataFrame API, both reading the original CSV. Both give identical counts. Outputs include `toDebugString()`, `explain(extended=True)`, Spark UI stage metrics and timings; see `04_execution_plans.ipynb` and `evidence/evidence1_3_dataframe_final_plan.txt`.

### Exports (`data/exports/`)
| File | Rows | Used for |
|---|---|---|
| `silver_records.jsonl` | 9,000 | ADX ingestion, Cosmos DB upload |
| `silver_records.parquet` | 9,000 | Streamlit fallback |
| `gold_product_metrics.parquet` | 9,000 | Streamlit fallback |
| `gold_category_metrics.parquet` | 5 | Streamlit fallback |

## Phase 2: Streaming (Event Hubs + Stream Analytics + Azure Functions)

- ODD track: simulated shopping events replayed from the Phase 1 Silver JSONL export, not an observed clickstream.
- Producer: asynchronous Python, seed 6006, 10 events/s in recorded runs, normalised satisfaction (CustomerSatisfaction - 3) / 2, simulated latency and replay-start UTC timestamps. Run manifests distinguish dry runs from live sends.
- Event Hubs: shop-events, Basic tier, one throughput unit, two partitions.
- Stream Analytics: event-time 10-second tumbling windows grouped by category; COUNT, AVG and MAX; line-separated JSON in ADLS Gen2 streaming-sink, partitioned by date/hour. Historical Streaming Unit allocation could not be verified after teardown.
- Azure Functions: Python v2, Linux Consumption, Event Grid blob trigger, structured Application Insights traces. AvgMetricValue < 0 triggers a coursework low-satisfaction alert, not an observed operational policy.
- Recorded live producer runs: 100 + 6,000 + 6,000 successful sends, zero failed in those three runs. An earlier failed-event log is separate. Manual function test: Laptops -0.175 (alert), Tablets 0.125 (normal).
- Limitations: deterministic event IDs repeat across runs; repeated blob notifications can reprocess windows (distinct alert IDs are used for reporting). The Azure streaming resources were deleted after testing; the Phase 1 storage was retained.

## Setup instructions

### Get the dataset
The unmodified original is already in `data/raw/`. To download it again, sign in to Kaggle, create an API token (Kaggle > Settings > API > Create New Token) and save `kaggle.json` to `~/.kaggle/` (Windows: `C:\Users\<you>\.kaggle\`), then run from the repository root:

```
pip install kaggle
kaggle datasets download -d rabieelkharoua/consumer-electronics-sales-dataset --unzip -p data/raw
```

Check the file against the SHA-256 above, then inspect it with `python phase1_lakehouse/00_inspect_raw.py`, which prints the size, hash, row and column counts, empty values, duplicates and value counts.

### Phase 1
1. Create an ADLS Gen2 storage account with containers `bronze`, `silver`, `gold`, and upload `data/raw/consumer_electronics_sales_data.csv` to `bronze/source/`.
2. Create an Azure Synapse workspace linked to that storage account, with "Storage Blob Data Contributor" assigned to your user on the storage account.
3. Create an Apache Spark pool (Spark 3.5, Small nodes, auto-pause enabled).
4. Import the notebooks from `phase1_lakehouse/`, set `STORAGE_ACCOUNT` (all notebooks) and `DATE_ACCESSED` (`01_bronze_ingest`), attach them to the pool, and run them in order 01 to 05.
5. Stop the session after each notebook, and delete the Spark pool when finished.

### Phase 2
1. Install the producer dependencies: `pip install -r phase2_streaming/requirements.txt`. Use the existing Silver export.
2. Dry-run from the repository root: `python phase2_streaming/producer.py --dry-run --duration 5`.
3. For a live run, provision Event Hubs (Basic, 1 TU, 2 partitions) and a Stream Analytics job capped at 1 SU. Configure input alias eventhub-input and output alias streaming-sink (ADLS Gen2, JSON line separated, date YYYY/MM/DD, time HH), and use phase2_streaming/asa_query.sql.
4. From Azure Cloud Shell Bash, in phase2_streaming, review resource names in deploy_function.sh and run it to deploy the function and Event Grid subscription. Upload test_window.json to streaming-sink to validate the trigger.
5. Set EVENTHUB_CONNECTION_STR and EVENTHUB_NAME locally using a send-only policy; never commit the connection string. Start Stream Analytics, then run `python phase2_streaming/producer.py --rate 10 --duration 600` from the repository root.
6. Collect output and Application Insights evidence. Review teardown.sh before running it: it deletes the streaming resource group and Event Grid system topics in the data resource group. Retain Phase 1 storage and verify deletion in the portal.

### Phases 3
### Streamlit Dashboard – Offline and Live Operation

The Streamlit dashboard supports two operational product lookup modes:

- **Live Azure Cosmos DB:** Retrieves product documents using point reads with `/product_id` as the partition key.
- **Offline local snapshot:** Retrieves product documents from `phase3_serving/outputs/cosmos_documents.json` without requiring an Azure connection.

Additional functionality includes:

- Searchable dropdown containing 1,000 product IDs and their categories.
- Manual product ID entry.
- Invalid product ID handling.
- Interactive category filters, KPI cards and analytical charts.
- Cached data retrieval with a 60-second TTL.

Offline mode is enabled by default to support the coursework demonstration without running paid cloud resources.

### Phase 3 Resource Teardown

The Azure Cosmos DB account was successfully deleted on 14 December 2026 to prevent further resource consumption. Offline dashboard functionality was successfully tested after teardown.

Live Cosmos DB lookup was demonstrated and recorded before deletion. Historical analytics and offline product retrieval remain operational using locally preserved datasets.

Supporting evidence is available in screenshots S95–S102.

