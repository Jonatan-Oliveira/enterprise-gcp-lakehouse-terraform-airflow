variable "project_id" { type = string }
variable "region" { type = string }
variable "environment" { type = string }
variable "prefix" { type = string }

resource "google_storage_bucket" "landing_raw" {
  name                        = "${var.prefix}-lakehouse-landing-${var.environment}"
  project                     = var.project_id
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = var.environment != "prod"

  versioning {
    enabled = true
  }

  # FinOps: move arquivos raw antigos para Nearline/Coldline automaticamente
  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  lifecycle_rule {
    condition {
      age = 180
    }
    action {
      type          = "SetStorageClass"
      storage_class = "COLDLINE"
    }
  }

  labels = {
    environment = var.environment
    layer       = "landing"
    managed_by  = "terraform"
  }
}

output "landing_bucket_name" {
  value = google_storage_bucket.landing_raw.name
}
