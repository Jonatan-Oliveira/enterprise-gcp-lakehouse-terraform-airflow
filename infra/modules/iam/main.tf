variable "project_id" { type = string }
variable "environment" { type = string }
variable "prefix" { type = string }

resource "google_service_account" "composer_sa" {
  project      = var.project_id
  account_id   = "${var.prefix}-composer-${var.environment}"
  display_name = "Cloud Composer 2 Service Account (${var.environment})"
}

# Permissões mínimas (Least Privilege) para orquestração Lakehouse
locals {
  composer_roles = [
    "roles/composer.worker",
    "roles/bigquery.dataEditor",
    "roles/bigquery.jobUser",
    "roles/storage.objectAdmin",
    "roles/secretmanager.secretAccessor",
  ]
}

resource "google_project_iam_member" "composer_bindings" {
  for_each = toset(local.composer_roles)
  project  = var.project_id
  role     = each.value
  member   = "serviceAccount:${google_service_account.composer_sa.email}"
}

output "composer_sa_email" {
  value = google_service_account.composer_sa.email
}
