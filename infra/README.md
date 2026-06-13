# Infrastructure (IaC) — Placeholder

This folder holds a **Terraform skeleton** that documents how the local mock
data lake would map to real **Azure Data Lake Storage Gen2**.

It is intentionally **not applied** in the portfolio demo (no credentials/state
backend are configured). To use it for real:

```bash
cd infra
az login
terraform init
terraform plan
terraform apply
```

`terraform apply` would create:

- a Resource Group
- an ADLS Gen2 storage account (hierarchical namespace enabled)
- `bronze`, `silver`, and `gold` filesystems (containers)

The `abfss_paths` output gives the `abfss://` URIs you would set as
`PIPELINE_STORAGE_ROOT` (via `adlfs`/`fsspec`) so the pipeline writes to Azure
instead of the local `storage/` directory — no business-logic changes required.
