# 🏗️ Enterprise GCP Lakehouse (Terraform + Cloud Composer 2 + BigQuery)

[![Terraform](https://img.shields.io/badge/IaC-Terraform_1.7+-7B42BC?logo=terraform)](infra/)
[![GCP](https://img.shields.io/badge/Cloud-Google_Cloud_Platform-4285F4?logo=google-cloud)](https://cloud.google.com/)
[![Airflow](https://img.shields.io/badge/Orquestração-Cloud_Composer_2_(Airflow)-017CEE?logo=apache-airflow)](dags/)
[![BigQuery](https://img.shields.io/badge/Data_Warehouse-BigQuery_Medalhão-669DF6?logo=google-bigquery)](dags/sql/)
[![Tests](https://img.shields.io/badge/pytest-9%20passed-brightgreen?logo=pytest)](tests/)

> **Arquitetura de referência Enterprise** para plataformas de dados na **Google Cloud Platform (GCP)**, combinando **Infraestrutura como Código (Terraform)** modularizada, orquestração **Multi-Tenant com Cloud Composer 2 (Apache Airflow)**, **Arquitetura Medalhão no BigQuery** com cargas **MERGE idempotentes** e **CI/CD automatizado** via GitHub Actions.

**Autor:** [Jonatan Oliveira](https://www.linkedin.com/in/jonatan-oliveira-pereira/) | [Linktree](https://linktr.ee/JonatanOliveira)

---

## 🏛️ Arquitetura End-to-End (IaC + Dados)

```mermaid
flowchart TB
    subgraph IaC ["🧱 Infraestrutura como Código (Terraform)"]
        TF[infra/main.tf] --> IAM[IAM Least Privilege\nService Accounts]
        TF --> GCS_MOD[GCS Landing Bucket\nLifecycle Nearline/Coldline]
        TF --> BQ_MOD[BigQuery Datasets\nBronze · Silver · Gold · Datasmart]
        TF --> COMP_MOD[Cloud Composer 2\nAirflow Workers + Env Vars]
    end

    subgraph Pipeline ["⚙️ Orquestração & Arquitetura Medalhão"]
        SRC1[(ERPs SQL Server\nMulti-Tenant)] -->|SQLServerToGCSOperator| GCS[(Cloud Storage\nParquet Particionado)]
        SRC2[(APIs REST / CRM)] -->|RestApiToGCSOperator| GCS
        GCS --> BRONZE[🟠 Bronze\nRaw Ingestion]
        BRONZE -->|MERGE + ROW_NUMBER| SILVER[🟡 Silver\nPadronizado & Deduplicado]
        SILVER -->|MERGE + Partição| GOLD[🟢 Gold\nFatos & Dimensões]
        GOLD --> DS[🔵 Datasmart\nBI & Agentes de IA]
    end

    subgraph CICD ["🚀 Esteira CI/CD (GitHub Actions)"]
        PR[Pull Request] --> TFC[terraform fmt & validate]
        PR --> PYTEST[pytest: Operators, SQL & Regras]
    end
```

---

## ✨ Destaques Técnicos

| Pilar | Implementação |
|---|---|
| **Terraform Modular (IaC)** | Módulos isolados para `iam`, `storage`, `bigquery` e `composer`, com variáveis por ambiente (`dev.tfvars` / `prod.tfvars`) |
| **FinOps by Design** | Lifecycle rules automáticas no GCS (Nearline em 30d, Coldline em 180d), labels de centro de custo e expiração em tabelas temporárias Bronze |
| **Segurança (Least Privilege)** | Service Account dedicada para o Composer com permissões estritas e resolução de credenciais via Secret Manager |
| **Operators Customizados** | `SQLServerToGCSOperator` (leitura em chunks para Parquet particionado) e `RestApiToGCSOperator` |
| **SQL Idempotente (BigQuery)** | Transformações Silver e Gold com `MERGE`, janela de reprocessamento particionada (`DATE_SUB`), deduplicação via `ROW_NUMBER()` e `ROUND(..., 2)` |
| **CI/CD & Qualidade** | GitHub Actions validando formatação/sintaxe HCL (`terraform validate`) e regras de SQL/Operators com `pytest` |

---

## 📁 Estrutura do Repositório

```
enterprise-gcp-lakehouse-terraform-airflow/
├── infra/
│   ├── main.tf                       # Composição dos módulos GCP
│   ├── providers.tf                  # Provider Google + Remote State GCS
│   ├── variables.tf                  # Variáveis com validação de ambiente
│   ├── environments/
│   │   ├── dev.tfvars                # Parâmetros de desenvolvimento
│   │   └── prod.tfvars               # Parâmetros de produção
│   └── modules/
│       ├── iam/main.tf               # Service Account + bindings mínimos
│       ├── storage/main.tf           # Bucket Landing + Lifecycle FinOps
│       ├── bigquery/main.tf          # Datasets Medalhão + Labels
│       └── composer/main.tf          # Cloud Composer 2 + Autoscaling
├── dags/
│   ├── operators/
│   │   └── custom_extractors.py      # SQLServerToGCSOperator & RestApiToGCSOperator
│   ├── pipelines/
│   │   └── medallion_pedidos_dag.py  # DAG Multi-Tenant com TaskGroups
│   └── sql/
│       ├── silver/merge_pedidos.sql  # Deduplicação e MERGE idempotente
│       └── gold/merge_fato_pedido.sql# Fato analítica particionada
├── tests/
│   └── test_lakehouse_architecture.py# Testes de Operators, SQL e Terraform
└── ci/
    └── workflows/
        ├── ci-terraform.yml          # Template CI Terraform (fmt + validate)
        └── ci-lakehouse.yml          # Template CI Python / SQL (pytest)
```

---

## 🚀 Como Validar Localmente

### 1. Rodar os testes de arquitetura, Operators e regras SQL

```bash
pip install pytest
pytest tests/ -v
```

### 2. Validar o Terraform (opcional, requer Terraform CLI instalado)

```bash
cd infra
terraform fmt -check -recursive
terraform init -backend=false
terraform validate
```

---

## 🔐 Governança & Boas Práticas

- **Zero credenciais versionadas:** conexões e tokens são resolvidos em tempo de execução via Google Secret Manager / Airflow Connections.
- **Reprocessamento seguro:** todas as cargas Silver e Gold utilizam `MERGE` filtrado por janela de partição (`dt_pedido`), evitando full table scan e duplicidade.
- **Separação de ambientes:** parâmetros isolados em `dev.tfvars` e `prod.tfvars`.
