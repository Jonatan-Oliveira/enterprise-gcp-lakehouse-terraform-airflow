# Orquestração principal da infraestrutura GCP do Data Lakehouse

module "iam" {
  source      = "./modules/iam"
  project_id  = var.project_id
  environment = var.environment
  prefix      = var.prefix
}

module "storage" {
  source      = "./modules/storage"
  project_id  = var.project_id
  region      = var.region
  environment = var.environment
  prefix      = var.prefix
}

module "bigquery" {
  source      = "./modules/bigquery"
  project_id  = var.project_id
  region      = var.region
  environment = var.environment
}

module "composer" {
  source                = "./modules/composer"
  project_id            = var.project_id
  region                = var.region
  environment           = var.environment
  prefix                = var.prefix
  composer_env_size     = var.composer_env_size
  service_account_email = module.iam.composer_sa_email
  landing_bucket_name   = module.storage.landing_bucket_name
}
