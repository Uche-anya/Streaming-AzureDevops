# ---------------------------------------------------------------------------
# Terraform PLACEHOLDER / SKELETON (not applied in the portfolio demo).
#
# Demonstrates the Infrastructure-as-Code path to a real Azure deployment of the
# data-lake storage layer. Running `terraform apply` here would provision an
# ADLS Gen2 account with bronze/silver/gold containers — the exact backend the
# `utils/config.py` storage abstraction is designed to swap onto.
#
# Left un-wired on purpose: no provider credentials, no backend state config.
# ---------------------------------------------------------------------------

terraform {
  required_version = ">= 1.5.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.100"
    }
  }
}

provider "azurerm" {
  features {}
}

variable "location" {
  type    = string
  default = "westeurope"
}

variable "project" {
  type    = string
  default = "streamingpipeline"
}

resource "azurerm_resource_group" "rg" {
  name     = "${var.project}-rg"
  location = var.location
}

# ADLS Gen2 = StorageV2 account with hierarchical namespace enabled.
resource "azurerm_storage_account" "lake" {
  name                     = "${var.project}lake"
  resource_group_name      = azurerm_resource_group.rg.name
  location                 = azurerm_resource_group.rg.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  is_hns_enabled           = true # hierarchical namespace -> Data Lake Gen2
}

# One filesystem (container) per medallion layer.
resource "azurerm_storage_data_lake_gen2_filesystem" "layers" {
  for_each           = toset(["bronze", "silver", "gold"])
  name               = each.key
  storage_account_id = azurerm_storage_account.lake.id
}

output "storage_account_name" {
  value = azurerm_storage_account.lake.name
}

output "abfss_paths" {
  description = "abfss:// URIs to plug into utils/config.py for a real deployment"
  value = {
    for layer in ["bronze", "silver", "gold"] :
    layer => "abfss://${layer}@${azurerm_storage_account.lake.name}.dfs.core.windows.net/"
  }
}
