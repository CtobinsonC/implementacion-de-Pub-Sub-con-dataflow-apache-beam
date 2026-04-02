"""
setup/create_resources.py
=========================
Script de configuración inicial del laboratorio.

Crea automáticamente todos los recursos GCP necesarios:
  - Pub/Sub Topic
  - Pub/Sub Subscription
  - BigQuery Dataset
  - BigQuery Tablas (orders_raw y orders_aggregated)
  - GCS Bucket para Dataflow (temp y staging)

Uso:
    python setup/create_resources.py
"""

import json
import sys
import os

# ── Agregar root al path para importar config ──────────────────────────────────
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config as cfg

from google.cloud import pubsub_v1
from google.cloud import bigquery
from google.cloud import storage
from google.api_core.exceptions import AlreadyExists, Conflict


# ─────────────────────────────────────────────────────────────────────────────
# Helpers de formato
# ─────────────────────────────────────────────────────────────────────────────
def print_header(title: str) -> None:
    print(f"\n{'═'*60}")
    print(f"  {title}")
    print(f"{'═'*60}")

def print_ok(msg: str)   -> None: print(f"  ✅ {msg}")
def print_skip(msg: str) -> None: print(f"  ⏭️  {msg} (ya existe)")
def print_err(msg: str)  -> None: print(f"  ❌ {msg}")
def print_info(msg: str) -> None: print(f"  ℹ️  {msg}")


# ─────────────────────────────────────────────────────────────────────────────
# 1. Pub/Sub
# ─────────────────────────────────────────────────────────────────────────────
def create_pubsub_resources() -> None:
    print_header("1. Creando recursos Pub/Sub")
    publisher   = pubsub_v1.PublisherClient()
    subscriber  = pubsub_v1.SubscriberClient()

    # Topic ───────────────────────────────────────────────────────────────────
    try:
        publisher.create_topic(request={"name": cfg.TOPIC_PATH})
        print_ok(f"Topic creado: {cfg.TOPIC_PATH}")
    except AlreadyExists:
        print_skip(f"Topic: {cfg.TOPIC_ID}")

    # Subscription ────────────────────────────────────────────────────────────
    try:
        subscriber.create_subscription(
            request={
                "name":  cfg.SUBSCRIPTION_PATH,
                "topic": cfg.TOPIC_PATH,
                "ack_deadline_seconds": 60,
                "message_retention_duration": {"seconds": 7200},  # 2 horas
            }
        )
        print_ok(f"Subscription creada: {cfg.SUBSCRIPTION_PATH}")
    except AlreadyExists:
        print_skip(f"Subscription: {cfg.SUBSCRIPTION_ID}")
    finally:
        subscriber.close()


# ─────────────────────────────────────────────────────────────────────────────
# 2. BigQuery
# ─────────────────────────────────────────────────────────────────────────────
def _load_schema(schema_file: str) -> list[bigquery.SchemaField]:
    """Lee un JSON de schema y lo convierte a SchemaField de BQ."""
    schema_path = os.path.join(
        os.path.dirname(__file__), "schema", schema_file
    )
    with open(schema_path, "r", encoding="utf-8") as f:
        raw = json.load(f)

    type_map = {
        "STRING": "STRING", "INTEGER": "INTEGER", "FLOAT": "FLOAT",
        "BOOLEAN": "BOOLEAN", "TIMESTAMP": "TIMESTAMP", "RECORD": "RECORD",
    }
    return [
        bigquery.SchemaField(
            name=field["name"],
            field_type=type_map.get(field["type"], "STRING"),
            mode=field.get("mode", "NULLABLE"),
            description=field.get("description", ""),
        )
        for field in raw["fields"]
    ]


def create_bigquery_resources() -> None:
    print_header("2. Creando recursos BigQuery")
    client = bigquery.Client(project=cfg.PROJECT_ID)

    # Dataset ─────────────────────────────────────────────────────────────────
    dataset_ref = bigquery.Dataset(f"{cfg.PROJECT_ID}.{cfg.DATASET_ID}")
    dataset_ref.location = "US"
    dataset_ref.description = (
        "Dataset del laboratorio Pub/Sub → Dataflow → BigQuery"
    )
    try:
        client.create_dataset(dataset_ref, timeout=30)
        print_ok(f"Dataset creado: {cfg.DATASET_ID}")
    except Conflict:
        print_skip(f"Dataset: {cfg.DATASET_ID}")

    # Tabla orders_raw ────────────────────────────────────────────────────────
    _create_table(
        client,
        table_id=cfg.TABLE_RAW,
        schema_file="orders_raw.json",
        description="Órdenes de e-commerce en tiempo real (datos crudos procesados por Beam)",
        partition_field="event_timestamp",
    )

    # Tabla orders_aggregated ─────────────────────────────────────────────────
    _create_table(
        client,
        table_id=cfg.TABLE_AGGREGATED,
        schema_file="orders_aggregated.json",
        description="Agregados por ventana de 60s — categoría y país",
        partition_field="window_start",
    )


def _create_table(
    client: bigquery.Client,
    table_id: str,
    schema_file: str,
    description: str,
    partition_field: str,
) -> None:
    full_table_id = f"{cfg.PROJECT_ID}.{cfg.DATASET_ID}.{table_id}"
    schema = _load_schema(schema_file)

    table = bigquery.Table(full_table_id, schema=schema)
    table.description = description
    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field=partition_field,
    )
    try:
        client.create_table(table)
        print_ok(f"Tabla creada: {full_table_id}")
        print_info(f"  Particionada por: {partition_field}")
    except Conflict:
        print_skip(f"Tabla: {table_id}")


# ─────────────────────────────────────────────────────────────────────────────
# 3. GCS Bucket para Dataflow
# ─────────────────────────────────────────────────────────────────────────────
def create_gcs_bucket() -> None:
    print_header("3. Creando GCS Bucket para Dataflow")
    bucket_name = f"{cfg.PROJECT_ID}-dataflow-temp"
    client = storage.Client(project=cfg.PROJECT_ID)

    try:
        bucket = client.create_bucket(bucket_name, location="US")
        print_ok(f"Bucket creado: gs://{bucket.name}")
        print_info("  Usado para temp/ y staging/ de Dataflow")
    except Conflict:
        print_skip(f"Bucket: gs://{bucket_name}")


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────
def main() -> None:
    print("\n🚀 Iniciando setup del laboratorio...")
    print(f"   Proyecto GCP : {cfg.PROJECT_ID}")
    print(f"   Región       : {cfg.REGION}")

    try:
        create_pubsub_resources()
        create_bigquery_resources()
        create_gcs_bucket()

        print_header("✅ Setup completado exitosamente")
        print_info(f"Topic      : {cfg.TOPIC_PATH}")
        print_info(f"Suscripción: {cfg.SUBSCRIPTION_PATH}")
        print_info(f"Dataset BQ : {cfg.PROJECT_ID}.{cfg.DATASET_ID}")
        print_info(f"Tabla raw  : {cfg.BQ_TABLE_RAW.replace(':', '.')}")
        print_info(f"Tabla agg  : {cfg.BQ_TABLE_AGG.replace(':', '.')}")
        print(f"\n{'═'*60}\n")

    except Exception as e:
        print_err(f"Error durante el setup: {e}")
        print_info("Verifica que tengas credenciales GCP activas:")
        print_info("  gcloud auth application-default login")
        sys.exit(1)


if __name__ == "__main__":
    main()
