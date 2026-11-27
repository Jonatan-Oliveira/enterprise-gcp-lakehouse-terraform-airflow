variable "project_id" {
  description = "ID do projeto GCP onde o Lakehouse será provisionado"
  type        = string
}

variable "region" {
  description = "Região principal GCP"
  type        = string
  default     = "southamerica-east1"
}

variable "environment" {
  description = "Ambiente de execução (dev, qa, prod)"
  type        = string
  validation {
    condition     = contains(["dev", "qa", "prod"], var.environment)
    error_message = "O ambiente deve ser dev, qa ou prod."
  }
}

variable "prefix" {
  description = "Prefixo organizacional para nomear recursos"
  type        = string
  default     = "novadist"
}

variable "composer_env_size" {
  description = "Tamanho do ambiente Cloud Composer 2"
  type        = string
  default     = "ENVIRONMENT_SIZE_SMALL"
}
