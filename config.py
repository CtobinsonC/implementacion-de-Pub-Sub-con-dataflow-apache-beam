# =============================================================================
# config.py — Configuración Central del Laboratorio
# =============================================================================
# INSTRUCCIÓN: Modifica las variables de esta sección antes de ejecutar el lab.
# =============================================================================

# ── GCP ───────────────────────────────────────────────────────────────────────
PROJECT_ID  = "lab-pusub-dataflow-caleb"  # Tu proyecto GCP
REGION      = "us-central1"               # Región para Dataflow y recursos
# Zona explícita — si ves ZONE_RESOURCE_POOL_EXHAUSTED cambia a: b | c | f
WORKER_ZONE = "us-central1-b"

# ── Pub/Sub ───────────────────────────────────────────────────────────────────
TOPIC_ID        = "orders-topic"
SUBSCRIPTION_ID = "orders-subscription"

# ── BigQuery ──────────────────────────────────────────────────────────────────
DATASET_ID       = "ecommerce_streaming"
TABLE_RAW        = "orders_raw"
TABLE_AGGREGATED = "orders_aggregated"

# ── Dataflow ──────────────────────────────────────────────────────────────────
TEMP_LOCATION    = f"gs://{PROJECT_ID}-dataflow-temp/temp"
STAGING_LOCATION = f"gs://{PROJECT_ID}-dataflow-temp/staging"
JOB_NAME         = "orders-streaming-pipeline"
# e2-standard-2: más disponibilidad que n1 en labs/free tier
MACHINE_TYPE     = "e2-standard-2"

# ── Pipeline ──────────────────────────────────────────────────────────────────
WINDOW_SIZE_SECONDS = 60   # Tamaño de la ventana de tiempo para agregados
MAX_MESSAGES        = 500  # Máx mensajes que genera el publisher en total
PUBLISH_INTERVAL    = 0.5  # Segundos entre cada mensaje publicado

# ── Rutas internas (no modificar) ─────────────────────────────────────────────
TOPIC_PATH        = f"projects/{PROJECT_ID}/topics/{TOPIC_ID}"
SUBSCRIPTION_PATH = f"projects/{PROJECT_ID}/subscriptions/{SUBSCRIPTION_ID}"
BQ_TABLE_RAW      = f"{PROJECT_ID}:{DATASET_ID}.{TABLE_RAW}"
BQ_TABLE_AGG      = f"{PROJECT_ID}:{DATASET_ID}.{TABLE_AGGREGATED}"
