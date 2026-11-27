"""
Parâmetros centralizados do Lakehouse NovaDist por ambiente (production / development / qa).
Padrão AIRFLOW_ENV: production | development | qa
"""
import os
import pendulum

local_tz = pendulum.timezone("America/Sao_Paulo")

AIRFLOW_ENV = os.getenv('AIRFLOW_ENV', 'development')

AIRFLOW_MANUAL_ONLY = os.getenv('AIRFLOW_MANUAL_ONLY', 'false').strip().lower() == 'true'

IS_LIVE_PRODUCTION = AIRFLOW_ENV == 'production' and not AIRFLOW_MANUAL_ONLY

EMAIL_RECIPIENT_LIST = [
    'data-platform@novadist.example.com',
    'engenharia-dados@novadist.example.com',
]

if AIRFLOW_ENV == 'production':
    CHUNK_SIZE = 200_000
    FECHT_SIZE = 1_000
    LOAD_DAYS_ADDITIONAL_LOADS = 0
    RETRY = 3
    TIME_TRY = 5
    GCS_BUCKET = 'novadist-lakehouse-landing-prod'
    BQ_PROJECT = 'novadist-lakehouse-prod'
    BQ_LOCATION = 'southamerica-east1'
    concurrency = 20
    max_runs = 1

elif AIRFLOW_ENV == 'development':
    CHUNK_SIZE = 50_000
    FECHT_SIZE = 500
    LOAD_DAYS_ADDITIONAL_LOADS = 0
    RETRY = 2
    TIME_TRY = 1
    GCS_BUCKET = 'novadist-lakehouse-landing-dev'
    BQ_PROJECT = 'novadist-lakehouse-dev'
    BQ_LOCATION = 'southamerica-east1'
    concurrency = 20
    max_runs = 1

else:  # qa
    CHUNK_SIZE = 50_000
    FECHT_SIZE = 500
    LOAD_DAYS_ADDITIONAL_LOADS = 0
    RETRY = 2
    TIME_TRY = 1
    GCS_BUCKET = 'novadist-lakehouse-landing-qa'
    BQ_PROJECT = 'novadist-lakehouse-qa'
    BQ_LOCATION = 'southamerica-east1'
    concurrency = 2
    max_runs = 1

BQ_BRONZE = 'bronze_novadist'
BQ_SILVER = 'silver_novadist'
BQ_GOLD = 'gold_novadist'
BQ_DATASMART = 'datasmart_novadist'
