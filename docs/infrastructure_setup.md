# Azure & Databricks Infrastructure Setup

## Implemented Cloud Resources
1. **Azure Resource Group**: Logical container for the storage account, Azure Databricks workspace, and Access Connector.
2. **Azure Data Lake Storage Gen2 (ADLS Gen2)**: Hierarchical namespace-enabled storage account hosting:
   - Container `transform` (raw CSV landing root + Unity Catalog managed storage root).
3. **Azure Databricks Workspace**: Lakehouse platform running **Serverless Compute** (`environment_version: "6"`) and **Databricks SQL Warehouse**.
4. **Azure Databricks Access Connector & Managed Identity**: System-assigned Managed Identity granted Azure RBAC permissions on the ADLS Gen2 storage account to authorize passwordless data access.
5. **Unity Catalog (`adventureworks`)**:
   - **Storage Credential** bound to the Databricks Access Connector Managed Identity.
   - **External Location** pointing to `abfss://transform@<your-storage-account>.dfs.core.windows.net/`.
   - **Managed Catalog**: `adventureworks` (`MANAGED_CATALOG`) with Predictive Optimization enabled.
   - **Schemas**: `bronze`, `silver`, `gold`, `audit`.

## Catalog & Schema Initialization
Initial schema setup is captured in [`notebooks/00_setup/Schema_creation.py`](../notebooks/00_setup/Schema_creation.py):
- Selects `adventureworks` catalog.
- Creates `bronze`, `silver`, and `gold` schemas (`CREATE SCHEMA IF NOT EXISTS`).
- Creates `adventureworks.audit` automatically during Bronze/Silver/Gold audit table initialization.

## Security Practices Applied
- **No Storage Account Keys in Notebooks**: ADLS Gen2 paths are accessed through Unity Catalog External Locations & Storage Credentials backed by Managed Identity + RBAC.
- **Placeholder Sanitization in Repo**: Environment-specific identifiers (storage account name, workspace URL, SQL warehouse HTTP path, subscription ID, and personal email) are replaced with placeholders or excluded via `.gitignore`.
