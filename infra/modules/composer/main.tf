variable "project_id" { type = string }
variable "region" { type = string }
variable "environment" { type = string }
variable "prefix" { type = string }
variable "composer_env_size" { type = string }
variable "service_account_email" { type = string }
variable "landing_bucket_name" { type = string }

resource "google_composer_environment" "lakehouse_orchestrator" {
  name    = "${var.prefix}-composer-${var.environment}"
  project = var.project_id
  region  = var.region

  config {
    environment_size = var.composer_env_size

    software_config {
      image_version = "composer-2.9.7-airflow-2.9.3"

      env_variables = {
        AIRFLOW_VAR_ENV            = var.environment
        AIRFLOW_VAR_GCP_PROJECT_ID = var.project_id
        AIRFLOW_VAR_LANDING_BUCKET = var.landing_bucket_name
      }

      pypi_packages = {
        "apache-airflow-providers-google" = ">=10.0.0"
      }
    }

    node_config {
      service_account = var.service_account_email
    }

    workloads_config {
      scheduler {
        cpu        = 1
        memory_gb  = 3.75
        storage_gb = 2
        count      = 1
      }
      web_server {
        cpu        = 0.5
        memory_gb  = 1.875
        storage_gb = 1
      }
      worker {
        cpu        = 1
        memory_gb  = 3.75
        storage_gb = 5
        min_count  = 1
        max_count  = var.environment == "prod" ? 4 : 2
      }
    }
  }

  labels = {
    environment = var.environment
    managed_by  = "terraform"
  }
}
