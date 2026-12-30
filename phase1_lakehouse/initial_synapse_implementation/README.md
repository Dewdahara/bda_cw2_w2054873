
# Initial Azure Synapse Implementation

Azure Synapse Analytics was used for the initial implementation of the lakehouse before migrating to Azure Databricks.

This directory preserves the original Synapse notebooks and Python scripts for:

- Bronze data ingestion
- Silver transformation and Gold aggregation
- Slowly Changing Dimension Type 2 implementation
- Spark execution plans and performance comparison
- Data exports for streaming and analytical serving

The original Synapse data exports are retained in `data/initial_synapse_exports/`.

The final lakehouse implementation is available in `phase1_lakehouse/databricks/`, with its corresponding data exports in `data/databricks_exports/`.

The initial Synapse notebooks and scripts are retained for reproducibility and implementation traceability. They are not required to execute the final Databricks pipeline.
