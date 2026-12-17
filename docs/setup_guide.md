# Setup & Reproduction Guide

Use this guide to provision and run the AdventureWorks lakehouse pipeline in your own Microsoft Azure subscription and Databricks workspace.

## Prerequisites
- Microsoft Azure subscription with permissions to create a Resource Group, Storage Account (ADLS Gen2), Databricks Workspace, and Access Connector.
- Public AdventureWorks CSV dataset (10 files listed in [`../sample_data/README.md`](../sample_data/README.md)).
- Power BI Desktop (for connecting to the Databricks SQL Warehouse).

## Step 1: Provision Azure & Unity Catalog Resources
1. Create an **Azure Resource Group** and an **ADLS Gen2 Storage Account** (enable Hierarchical Namespace).
2. Create a container named `transform` and upload the 10 AdventureWorks CSV files to its root (do **not** resave `AdventureWorks_Customers.csv` in Excel).
3. Deploy an **Azure Databricks Workspace** (Unity Catalog enabled) and an **Azure Databricks Access Connector**.
4. Grant the Access Connector's Managed Identity the **Storage Blob Data Contributor** role on the ADLS Gen2 storage account.
5. In Databricks Catalog Explorer:
   - Create a **Storage Credential** referencing the Access Connector resource ID.
   - Create an **External Location** for `abfss://transform@<your-storage-account>.dfs.core.windows.net/`.
   - Create the Managed Catalog `adventureworks` and schemas `bronze`, `silver`, `gold`, `audit` (or run [`../notebooks/00_setup/Schema_creation.py`](../notebooks/00_setup/Schema_creation.py)).

## Step 2: Import & Configure Automation Notebooks
1. Import the five files from [`../automation/`](../automation/) into `/Workspace/AdventureWorks_Automation` in your Databricks Workspace.
2. Update the placeholder storage root in `01_Bronze_Refresh.py`:
   ```python
   root = "abfss://transform@<your-storage-account>.dfs.core.windows.net/"
   ```
3. Create the Lakeflow Job `AdventureWorks_End_To_End_Pipeline` using [`../orchestration/job_config.yaml`](../orchestration/job_config.yaml) or [`../orchestration/job_config.json`](../orchestration/job_config.json).

## Step 3: Bootstrap & Execute Pipeline
1. **First-Time Bootstrap (`mode = apply`)**: On an empty `adventureworks` catalog, run the job with `mode = apply` and `run_id = {{job.run_id}}` so tasks `01` through `05` persist all Bronze, Silver, Gold, and Audit tables.
2. **Subsequent Validation (`mode = preview`)**: Keep `mode = preview` as the default parameter to run validation checks safely without mutating tables.

## Step 4: Connect Power BI Desktop
1. Start your Databricks SQL Warehouse and connect Power BI Desktop via **Azure Databricks** connector using **Import mode** for the six tables in `adventureworks.gold`.
2. Configure the 7 active `1:*` single-direction relationships, mark `dim_date[Date]` as the Date table, and add measures from [`../powerbi/dax/measures.dax`](../powerbi/dax/measures.dax).
