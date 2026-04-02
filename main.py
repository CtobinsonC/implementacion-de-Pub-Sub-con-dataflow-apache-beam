"""
main.py — Entry Point del Laboratorio Pub/Sub → Dataflow → BigQuery
====================================================================
Menú interactivo para ejecutar las fases del laboratorio.

Uso:
    python main.py
"""

import sys
import os
import subprocess


# ─────────────────────────────────────────────────────────────────────────────
# Banner
# ─────────────────────────────────────────────────────────────────────────────
BANNER = r"""
╔═══════════════════════════════════════════════════════════════╗
║                                                               ║
║     🚀  LAB: Pub/Sub  ──▶  Dataflow  ──▶  BigQuery          ║
║                                                               ║
║     Tecnologías: Apache Beam · Google Cloud · Python          ║
║                                                               ║
╚═══════════════════════════════════════════════════════════════╝
"""

MENU = """
  ┌─────────────────────────────────────────────────────┐
  │  Selecciona la fase del laboratorio:                │
  │                                                     │
  │  [1] 🏗️  Crear recursos GCP                        │
  │         (Pub/Sub topic/sub, BQ dataset/tablas, GCS) │
  │                                                     │
  │  [2] 📡  Publicar eventos en Pub/Sub                │
  │         (Generador de órdenes de e-commerce)        │
  │                                                     │
  │  [3] ⚡  Ejecutar pipeline (DirectRunner — local)   │
  │         (Apache Beam en tu máquina)                 │
  │                                                     │
  │  [4] ☁️  Ejecutar pipeline (DataflowRunner — GCP)   │
  │         (Deploy real en Google Cloud Dataflow)      │
  │                                                     │
  │  [5] 📊  Consultas de verificación en BigQuery      │
  │                                                     │
  │  [0] 🚪  Salir                                      │
  └─────────────────────────────────────────────────────┘

  Opción: """


def print_config() -> None:
    """Muestra la configuración actual del lab."""
    try:
        import config as cfg
        print(f"\n  📋 Configuración actual:")
        print(f"     Proyecto GCP : {cfg.PROJECT_ID}")
        print(f"     Topic        : {cfg.TOPIC_ID}")
        print(f"     Subscription : {cfg.SUBSCRIPTION_ID}")
        print(f"     Dataset BQ   : {cfg.DATASET_ID}")
        print(f"     Región       : {cfg.REGION}")
        print()
    except ImportError:
        print("  ⚠️  No se pudo cargar config.py")


def run_phase(script: str, args: list[str] = None) -> None:
    """Ejecuta un script del laboratorio."""
    cmd = [sys.executable, script] + (args or [])
    print(f"\n  Ejecutando: {' '.join(cmd)}\n")
    try:
        subprocess.run(cmd, check=True)
    except subprocess.CalledProcessError as e:
        print(f"\n  ❌ El script finalizó con error (código {e.returncode})")
    except KeyboardInterrupt:
        print("\n\n  ⏹️  Proceso interrumpido por el usuario")


def verify_bigquery() -> None:
    """Ejecuta consultas de verificación en BigQuery."""
    try:
        import config as cfg
        from google.cloud import bigquery

        client = bigquery.Client(project=cfg.PROJECT_ID)

        queries = [
            (
                "📦 Total de órdenes procesadas (orders_raw)",
                f"""
                SELECT
                    COUNT(*)             AS total_ordenes,
                    COUNTIF(is_valid)    AS ordenes_validas,
                    COUNTIF(NOT is_valid OR is_valid IS NULL) AS ordenes_invalidas,
                    ROUND(SUM(total_amount), 2) AS revenue_total,
                    ROUND(AVG(total_amount), 2) AS ticket_promedio
                FROM `{cfg.PROJECT_ID}.{cfg.DATASET_ID}.{cfg.TABLE_RAW}`
                """
            ),
            (
                "📊 Órdenes por categoría (orders_raw)",
                f"""
                SELECT
                    category,
                    COUNT(*)                   AS total_ordenes,
                    ROUND(SUM(total_amount), 2) AS revenue,
                    ROUND(AVG(total_amount), 2) AS ticket_promedio,
                    COUNTIF(order_size = 'large') AS ordenes_grandes
                FROM `{cfg.PROJECT_ID}.{cfg.DATASET_ID}.{cfg.TABLE_RAW}`
                WHERE is_valid = TRUE
                GROUP BY category
                ORDER BY revenue DESC
                """
            ),
            (
                "🌎 Top países por revenue (orders_raw)",
                f"""
                SELECT
                    country,
                    COUNT(*)                    AS total_ordenes,
                    ROUND(SUM(total_amount), 2) AS revenue
                FROM `{cfg.PROJECT_ID}.{cfg.DATASET_ID}.{cfg.TABLE_RAW}`
                WHERE is_valid = TRUE
                GROUP BY country
                ORDER BY revenue DESC
                LIMIT 5
                """
            ),
            (
                "⏱️  Agregados por ventana de 60s (orders_aggregated)",
                f"""
                SELECT
                    window_start,
                    window_end,
                    category,
                    country,
                    total_orders,
                    ROUND(total_revenue, 2)   AS total_revenue,
                    ROUND(avg_order_value, 2) AS avg_order_value
                FROM `{cfg.PROJECT_ID}.{cfg.DATASET_ID}.{cfg.TABLE_AGGREGATED}`
                ORDER BY window_start DESC
                LIMIT 10
                """
            ),
        ]

        print(f"\n{'═'*65}")
        print(f"  📊 VERIFICACIÓN DE DATOS EN BIGQUERY")
        print(f"  Dataset: {cfg.PROJECT_ID}.{cfg.DATASET_ID}")
        print(f"{'═'*65}")

        for title, sql in queries:
            print(f"\n  {title}")
            print(f"  {'─'*60}")
            try:
                results = client.query(sql).result()
                rows = list(results)
                if rows:
                    # Encabezados
                    headers = list(rows[0].keys())
                    print("  " + " | ".join(f"{h:<22}" for h in headers))
                    print("  " + "─" * (25 * len(headers)))
                    for row in rows:
                        values = [str(row[h]) if row[h] is not None else "NULL" for h in headers]
                        print("  " + " | ".join(f"{v:<22}" for v in values))
                else:
                    print("  (Sin datos aún — ejecuta el generator y el pipeline primero)")
            except Exception as e:
                print(f"  ❌ Error en query: {e}")

        print(f"\n{'═'*65}\n")

    except ImportError as e:
        print(f"\n  ❌ Dependencia faltante: {e}")
        print(f"  💡 Instala las dependencias: pip install -r requirements.txt")


# ─────────────────────────────────────────────────────────────────────────────
# Main loop
# ─────────────────────────────────────────────────────────────────────────────
def main() -> None:
    print(BANNER)
    print_config()

    while True:
        try:
            choice = input(MENU).strip()
        except (KeyboardInterrupt, EOFError):
            print("\n\n  👋 ¡Hasta luego!\n")
            break

        if choice == "1":
            print("\n  🏗️  Fase 1: Crear recursos GCP")
            run_phase("setup/create_resources.py")

        elif choice == "2":
            print("\n  📡 Fase 2: Publicar eventos en Pub/Sub")
            try:
                n = input("  ¿Cuántos mensajes publicar? (Enter = 50): ").strip()
                n = n if n.isdigit() else "50"
                i = input("  ¿Intervalo en segundos? (Enter = 0.2): ").strip()
                i = i if i.replace(".", "").isdigit() else "0.2"
            except (KeyboardInterrupt, EOFError):
                continue
            run_phase("publisher/event_generator.py", ["--count", n, "--interval", i])

        elif choice == "3":
            print("\n  ⚡ Fase 3: Pipeline local (DirectRunner)")
            print("  ℹ️  El pipeline corre de forma continua. Presiona Ctrl+C para detenerlo.")
            print("  ℹ️  Asegúrate de tener el generador publicando mensajes en otra terminal.")
            run_phase("pipeline/beam_pipeline.py", ["--runner", "DirectRunner"])

        elif choice == "4":
            print("\n  ☁️  Fase 4: Pipeline en GCP (DataflowRunner)")
            print("  ⚠️  Esto desplegará un job real en Dataflow. ¡Genera costos!")
            try:
                confirm = input("  ¿Confirmas el deploy? (s/N): ").strip().lower()
            except (KeyboardInterrupt, EOFError):
                continue
            if confirm == "s":
                run_phase("pipeline/beam_pipeline.py", ["--runner", "DataflowRunner"])
            else:
                print("  Deploy cancelado.")

        elif choice == "5":
            print("\n  📊 Fase 5: Verificación en BigQuery")
            verify_bigquery()

        elif choice == "0":
            print("\n  👋 ¡Hasta luego!\n")
            break

        else:
            print("\n  ⚠️  Opción inválida. Elige entre 0 y 5.\n")


if __name__ == "__main__":
    main()
