"""
pipeline/beam_pipeline.py
=========================
Pipeline de Apache Beam para procesar órdenes de e-commerce en tiempo real.

FLUJO DEL PIPELINE:
===================

  [Pub/Sub Topic]
       │
       ▼
  ReadFromPubSub
       │
       ▼
  ParseMessage          ← Decodifica bytes → dict Python
       │
  ValidateRecord        ← Filtra registros inválidos (dead-letter)
       │
       ├─────────────────────────────────── BRANCH A: Raw Data ──────────────┐
       │                                                                      │
       ▼                                                                      │
  EnrichRecord          ← Calcula total_amount, order_size, processed_at     │
       │                                                                      │
       ▼                                                                      ▼
  WriteToBigQuery       ← orders_raw                          [Invalid Records]
                                                                  (logs en console)
       │
       ▼
  BRANCH B: Aggregations
       │
  WindowIntoFixed(60s)  ← Ventana de tiempo fija de 60 segundos
       │
  GroupByKey            ← Agrupa por (category, country)
       │
  AggregateWindow       ← COUNT, SUM, AVG, MAX por ventana
       │
  WriteToBigQuery       ← orders_aggregated

Uso:
    # Modo local (DirectRunner) — para testing sin infraestructura cloud
    python pipeline/beam_pipeline.py --runner DirectRunner

    # Modo cloud (DataflowRunner) — deploy real en GCP
    python pipeline/beam_pipeline.py --runner DataflowRunner
"""

import argparse
import json
import logging
import sys
import os
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import (
    PipelineOptions,
    StandardOptions,
    GoogleCloudOptions,
    SetupOptions,
)
from apache_beam.transforms.window import FixedWindows
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config as cfg

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("beam_pipeline")

# Silenciar el warning de pip freeze del stager (inofensivo con uv)
logging.getLogger("apache_beam.runners.portability.stager").setLevel(logging.ERROR)


# ═════════════════════════════════════════════════════════════════════════════
# TRANSFORMACIONES (DoFn)
# ═════════════════════════════════════════════════════════════════════════════

class ParseMessageFn(beam.DoFn):
    """
    PASO 1: Parsear el mensaje de Pub/Sub.

    Recibe bytes (mensaje raw de Pub/Sub) y retorna un diccionario Python.
    Si el JSON es inválido, emite a la salida lateral 'parse_errors'.
    """

    PARSE_ERROR_TAG = "parse_errors"

    def process(self, element, *args, **kwargs):
        try:
            # element es bytes — decodificar y parsear JSON
            record = json.loads(element.decode("utf-8"))
            logger.debug(f"Mensaje parseado: {record.get('order_id', 'N/A')}")
            yield record
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            logger.warning(f"Error parseando mensaje: {e} | raw: {element[:100]}")
            yield beam.pvalue.TaggedOutput(
                self.PARSE_ERROR_TAG,
                {"raw": str(element[:200]), "error": str(e)},
            )


class ValidateRecordFn(beam.DoFn):
    """
    PASO 2: Validar campos requeridos y valores de negocio.

    Reglas de validación:
      - order_id, customer_id, product_id son obligatorios
      - quantity debe ser > 0
      - unit_price debe ser > 0

    Registros inválidos van a la salida lateral 'invalid_records'.
    """

    INVALID_TAG = "invalid_records"

    REQUIRED_FIELDS = ["order_id", "customer_id", "product_id", "quantity", "unit_price"]

    def process(self, element, *args, **kwargs):
        errors = []

        # Verificar campos requeridos
        for field in self.REQUIRED_FIELDS:
            value = element.get(field)
            if value is None or value == "":
                errors.append(f"Campo requerido ausente o nulo: '{field}'")

        # Validar quantity
        qty = element.get("quantity", 0)
        if isinstance(qty, (int, float)) and qty <= 0:
            errors.append(f"quantity inválida: {qty} (debe ser > 0)")

        # Validar unit_price
        price = element.get("unit_price", 0)
        if isinstance(price, (int, float)) and price <= 0:
            errors.append(f"unit_price inválido: {price} (debe ser > 0)")

        if errors:
            element["_validation_errors"] = errors
            logger.warning(
                f"Registro INVÁLIDO [{element.get('order_id', 'N/A')}]: {errors}"
            )
            yield beam.pvalue.TaggedOutput(self.INVALID_TAG, element)
        else:
            yield element


class EnrichRecordFn(beam.DoFn):
    """
    PASO 3: Enriquecer el registro con campos calculados.

    Transformaciones:
      - total_amount = quantity * unit_price
      - order_size   = clasificación según total_amount
      - processed_at = timestamp de procesamiento (UTC)
      - is_valid      = True (registros que llegaron aquí pasaron validación)
    """

    def process(self, element, *args, **kwargs):
        quantity    = float(element.get("quantity", 0))
        unit_price  = float(element.get("unit_price", 0))
        total       = round(quantity * unit_price, 2)

        element["total_amount"] = total
        element["is_valid"]     = True
        element["processed_at"] = datetime.now(timezone.utc).isoformat()

        # Clasificación de tamaño de orden
        if total < 50:
            element["order_size"] = "small"
        elif total <= 500:
            element["order_size"] = "medium"
        else:
            element["order_size"] = "large"

        logger.debug(
            f"Enriquecido: {element['order_id']} | "
            f"total=${total:.2f} | size={element['order_size']}"
        )
        yield element


class FormatForBigQueryFn(beam.DoFn):
    """
    PASO 4: Preparar el dict para inserción en BigQuery.

    Elimina campos internos y asegura tipos de datos correctos.
    """

    # Campos del schema de orders_raw (los únicos que BQ aceptará)
    BQ_FIELDS = {
        "order_id", "customer_id", "product_id", "product_name",
        "category", "quantity", "unit_price", "total_amount",
        "order_size", "country", "payment_method",
        "event_timestamp", "processed_at", "is_valid",
    }

    def process(self, element, *args, **kwargs):
        # Conservar solo los campos del schema de BQ
        row = {k: v for k, v in element.items() if k in self.BQ_FIELDS}

        # Asegurar tipos correctos
        row["quantity"]     = int(row.get("quantity", 0))
        row["unit_price"]   = float(row.get("unit_price", 0))
        row["total_amount"] = float(row.get("total_amount", 0))

        yield row


# ─────────────────────────────────────────────────────────────────────────────
# Transformaciones para Agregados (Branch B)
# ─────────────────────────────────────────────────────────────────────────────

class ExtractCategoryCountryKV(beam.DoFn):
    """
    Convierte cada registro en un par KV para el groupBy.

    Output: ((category, country), total_amount)
    """

    def process(self, element, *args, **kwargs):
        key   = (element.get("category", "Unknown"), element.get("country", "Unknown"))
        value = float(element.get("total_amount", 0))
        yield (key, value)


class AggregateWindowFn(beam.DoFn):
    """
    Agrega los valores de la ventana para un (category, country).

    Recibe: ((category, country), [total1, total2, ...])
    Emite:  dict con metricas agregadas + info de la ventana
    """

    def process(self, element, window=beam.DoFn.WindowParam):
        (category, country), amounts = element
        amounts_list = list(amounts)

        if not amounts_list:
            return

        row = {
            "window_start":    window.start.to_utc_datetime().isoformat(),
            "window_end":      window.end.to_utc_datetime().isoformat(),
            "category":        category,
            "country":         country,
            "total_orders":    len(amounts_list),
            "total_revenue":   round(sum(amounts_list), 2),
            "avg_order_value": round(sum(amounts_list) / len(amounts_list), 2),
            "max_order_value": round(max(amounts_list), 2),
        }
        logger.info(
            f"Ventana [{row['window_start']}] | "
            f"{category}/{country} | "
            f"{row['total_orders']} órdenes | "
            f"${row['total_revenue']:.2f} revenue"
        )
        yield row


# ═════════════════════════════════════════════════════════════════════════════
# CONSTRUCCIÓN DEL PIPELINE
# ═════════════════════════════════════════════════════════════════════════════

def build_pipeline_options(runner: str) -> PipelineOptions:
    """Construye las opciones del pipeline según el runner elegido."""

    if runner == "DataflowRunner":
        options = PipelineOptions([
            f"--project={cfg.PROJECT_ID}",
            f"--region={cfg.REGION}",
            f"--worker_zone={cfg.WORKER_ZONE}",       # Zona explícita (evita stockout)
            f"--runner={runner}",
            f"--job_name={cfg.JOB_NAME}",
            f"--temp_location={cfg.TEMP_LOCATION}",
            f"--staging_location={cfg.STAGING_LOCATION}",
            "--streaming",
            "--save_main_session",
            "--max_num_workers=2",
            f"--machine_type={cfg.MACHINE_TYPE}",     # e2-standard-2 (más disponible)
        ])

    else:
        # DirectRunner — ejecución local
        options = PipelineOptions([
            f"--runner={runner}",
            "--streaming",
            "--save_main_session",
        ])

    options.view_as(StandardOptions).streaming = True
    return options


def run_pipeline(runner: str = "DirectRunner") -> None:
    """Construye y ejecuta el pipeline Apache Beam."""

    logger.info(f"🚀 Iniciando pipeline con runner: {runner}")
    logger.info(f"   Proyecto  : {cfg.PROJECT_ID}")
    logger.info(f"   Topic     : {cfg.TOPIC_PATH}")
    logger.info(f"   Tabla raw : {cfg.BQ_TABLE_RAW}")
    logger.info(f"   Tabla agg : {cfg.BQ_TABLE_AGG}")
    if runner == "DirectRunner":
        logger.info("   ℹ️  DirectRunner: PrismRunner intentará primero y hará fallback automático")
        logger.info("   ℹ️  Presiona Ctrl+C para detener el pipeline cuando quieras")

    options = build_pipeline_options(runner)

    # Schema de BigQuery (para WriteToBigQuery con CREATE_IF_NEEDED)
    with open(
        os.path.join(os.path.dirname(__file__), "..", "setup", "schema", "orders_raw.json"),
        "r", encoding="utf-8",
    ) as f:
        raw_schema = json.load(f)

    with open(
        os.path.join(os.path.dirname(__file__), "..", "setup", "schema", "orders_aggregated.json"),
        "r", encoding="utf-8",
    ) as f:
        agg_schema = json.load(f)

    try:
        # ── Construcción del pipeline ──────────────────────────────────────────
        with beam.Pipeline(options=options) as p:

            # ── LECTURA desde Pub/Sub ──────────────────────────────────────────
            raw_messages = (
                p
                | "ReadFromPubSub" >> beam.io.ReadFromPubSub(
                    subscription=cfg.SUBSCRIPTION_PATH,
                    with_attributes=False,   # Solo el payload, no los atributos
                )
            )

            # ── PASO 1: Parsear JSON ───────────────────────────────────────────
            parsed = (
                raw_messages
                | "ParseMessage" >> beam.ParDo(ParseMessageFn()).with_outputs(
                    ParseMessageFn.PARSE_ERROR_TAG,
                    main="valid_json",
                )
            )
            parsed_ok     = parsed["valid_json"]
            parsed_errors = parsed[ParseMessageFn.PARSE_ERROR_TAG]

            # Log de errores de parseo
            parsed_errors | "LogParseErrors" >> beam.Map(
                lambda x: logger.warning(f"Parse error: {x}")
            )

            # ── PASO 2: Validar registros ──────────────────────────────────────
            validated = (
                parsed_ok
                | "ValidateRecord" >> beam.ParDo(ValidateRecordFn()).with_outputs(
                    ValidateRecordFn.INVALID_TAG,
                    main="valid_records",
                )
            )
            valid_records   = validated["valid_records"]
            invalid_records = validated[ValidateRecordFn.INVALID_TAG]

            # Log de registros inválidos (en producción: escribir a tabla dead-letter)
            invalid_records | "LogInvalidRecords" >> beam.Map(
                lambda x: logger.warning(
                    f"Registro inválido: {x.get('order_id')} | "
                    f"Errores: {x.get('_validation_errors')}"
                )
            )

            # ── PASO 3: Enriquecer datos ───────────────────────────────────────
            enriched = (
                valid_records
                | "EnrichRecord" >> beam.ParDo(EnrichRecordFn())
            )

            # ── PASO 4: Formatear para BQ y escribir en orders_raw ────────────
            (
                enriched
                | "FormatForBigQuery" >> beam.ParDo(FormatForBigQueryFn())
                | "WriteRawToBigQuery" >> WriteToBigQuery(
                    table=cfg.BQ_TABLE_RAW,
                    schema={"fields": raw_schema["fields"]},
                    write_disposition=BigQueryDisposition.WRITE_APPEND,
                    create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                    method="STREAMING_INSERTS",
                )
            )

            # ── BRANCH B: Agregados por ventana de tiempo ──────────────────────
            (
                enriched
                | "WindowIntoFixed" >> beam.WindowInto(
                    FixedWindows(cfg.WINDOW_SIZE_SECONDS)
                )
                | "ExtractKV" >> beam.ParDo(ExtractCategoryCountryKV())
                | "GroupByKey"  >> beam.GroupByKey()
                | "AggregateWindow" >> beam.ParDo(AggregateWindowFn())
                | "WriteAggToBigQuery" >> WriteToBigQuery(
                    table=cfg.BQ_TABLE_AGG,
                    schema={"fields": agg_schema["fields"]},
                    write_disposition=BigQueryDisposition.WRITE_APPEND,
                    create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                    method="STREAMING_INSERTS",
                )
            )

        logger.info("✅ Pipeline finalizado")

    except KeyboardInterrupt:
        print("\n")
        logger.info("⏹️  Pipeline detenido por el usuario (Ctrl+C)")
        logger.info("   Los datos procesados hasta este momento ya están en BigQuery.")
        logger.info("   Ejecuta: uv run python main.py (opción 5) para verificarlos.")


# ═════════════════════════════════════════════════════════════════════════════
# CLI
# ═════════════════════════════════════════════════════════════════════════════

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Pipeline Apache Beam: Pub/Sub → BigQuery",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Ejemplos:
  python pipeline/beam_pipeline.py                           # Local (DirectRunner)
  python pipeline/beam_pipeline.py --runner DataflowRunner   # En GCP Dataflow
        """,
    )
    parser.add_argument(
        "--runner",
        choices=["DirectRunner", "DataflowRunner"],
        default="DirectRunner",
        help="Runner de Apache Beam (default: DirectRunner)",
    )
    args = parser.parse_args()
    run_pipeline(runner=args.runner)


if __name__ == "__main__":
    main()
