terraform {
  required_version = ">= 1.6.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.30"
    }
  }

  # Em produção, descomente para usar state remoto no GCS:
  # backend "gcs" {
  #   bucket = "novadist-tfstate-prod"
  #   prefix = "lakehouse/infra"
  # }
}

provider "google" {
  project = var.project_id
  region  = var.region
}
