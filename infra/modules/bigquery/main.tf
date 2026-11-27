variable "project_id" { type = string }
variable "region" { type = string }
variable "environment" { type = string }

locals {
  datasets = {
    bronze = {
      description = "Camada Bronze: dados brutos ingeridos sem transformação"
      expiration  = 7776000000 # 90 dias para tabelas temporárias/staging
    }
    silver = {
      description = "Camada Silver: dados limpos, deduplicados e padronizados"
      expiration  = null
    }
    gold = {
      description = "Camada Gold: tabelas fato e dimensão modeladas para analytics"
      expiration  = null
    }
    datasmart = {
      description = "Camada Datasmart: visões consolidadas para BI e Agentes de IA"
      expiration  = null
    }
  }
}

resource "google_bigquery_dataset" "medallion" {
  for_each                    = local.datasets
  project                     = var.project_id
  dataset_id                  = "${each.key}_core"
  friendly_name               = "${title(each.key)} Lakehouse Layer"
  description                 = each.value.description
  location                    = var.region
  default_table_expiration_ms = each.value.expiration

  labels = {
    environment = var.environment
    layer       = each.key
    cost_center = "data-platform"
    managed_by  = "terraform"
  }
}
