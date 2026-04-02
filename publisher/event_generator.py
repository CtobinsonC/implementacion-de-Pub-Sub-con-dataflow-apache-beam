"""
publisher/event_generator.py
============================
Generador de eventos de órdenes de e-commerce para Pub/Sub.

Simula un sistema transaccional que publica eventos JSON en tiempo real
al topic de Pub/Sub configurado en config.py.

Uso:
    python publisher/event_generator.py [--count N] [--interval SECONDS]

Ejemplos:
    python publisher/event_generator.py                 # 500 mensajes, 0.5s intervalo
    python publisher/event_generator.py --count 100     # 100 mensajes
    python publisher/event_generator.py --interval 1.0  # 1 segundo entre mensajes
"""

import argparse
import json
import random
import sys
import os
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config as cfg

from faker import Faker
from google.cloud import pubsub_v1

fake = Faker(["es_MX", "en_US", "es_CO", "pt_BR"])

# ─────────────────────────────────────────────────────────────────────────────
# Datos del dominio
# ─────────────────────────────────────────────────────────────────────────────
PRODUCTS = [
    {"id": "PROD-001", "name": "Laptop Pro 16",          "category": "Electronics", "price": 1299.99},
    {"id": "PROD-002", "name": "Smartphone Ultra",        "category": "Electronics", "price":  899.00},
    {"id": "PROD-003", "name": "Auriculares Bluetooth",   "category": "Electronics", "price":   79.99},
    {"id": "PROD-004", "name": "Teclado Mecánico RGB",    "category": "Electronics", "price":  149.99},
    {"id": "PROD-005", "name": "Monitor 4K 27\"",         "category": "Electronics", "price":  599.99},
    {"id": "PROD-006", "name": "Camiseta Deportiva",      "category": "Clothing",    "price":   29.99},
    {"id": "PROD-007", "name": "Zapatos Running Pro",     "category": "Clothing",    "price":  119.99},
    {"id": "PROD-008", "name": "Mochila Ejecutiva",       "category": "Clothing",    "price":   89.99},
    {"id": "PROD-009", "name": "Robot de Cocina",         "category": "Home",        "price":  249.99},
    {"id": "PROD-010", "name": "Cafetera Espresso",       "category": "Home",        "price":  189.99},
    {"id": "PROD-011", "name": "Set de Sartenes",         "category": "Home",        "price":   69.99},
    {"id": "PROD-012", "name": "Libro: Clean Code",       "category": "Books",       "price":   39.99},
    {"id": "PROD-013", "name": "Libro: Designing Data",   "category": "Books",       "price":   44.99},
    {"id": "PROD-014", "name": "Pelota de Fútbol Pro",    "category": "Sports",      "price":   49.99},
    {"id": "PROD-015", "name": "Pesas Ajustables 20kg",   "category": "Sports",      "price":  199.99},
]

COUNTRIES        = ["Mexico", "Colombia", "Argentina", "Brasil", "Peru", "Chile", "Ecuador"]
PAYMENT_METHODS  = ["credit_card", "debit_card", "paypal", "bank_transfer", "crypto"]


# ─────────────────────────────────────────────────────────────────────────────
# Generación de eventos
# ─────────────────────────────────────────────────────────────────────────────
def generate_order_event(seq: int) -> dict:
    """Genera un evento de orden con datos realistas."""
    product  = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)
    country  = random.choice(COUNTRIES)

    # Simular ~5% de órdenes con datos inválidos (para probar validación en Beam)
    if random.random() < 0.05:
        return {
            "order_id":        f"ORD-INVALID-{seq:05d}",
            "customer_id":     None,           # Campo requerido faltante
            "product_id":      product["id"],
            "quantity":        -1,             # Cantidad inválida
            "unit_price":      product["price"],
            "event_timestamp": datetime.now(timezone.utc).isoformat(),
        }

    return {
        "order_id":        f"ORD-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{seq:05d}",
        "customer_id":     f"CUST-{random.randint(1000, 9999)}",
        "product_id":      product["id"],
        "product_name":    product["name"],
        "category":        product["category"],
        "quantity":        quantity,
        "unit_price":      product["price"],
        "country":         country,
        "payment_method":  random.choice(PAYMENT_METHODS),
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }


# ─────────────────────────────────────────────────────────────────────────────
# Publicación en Pub/Sub
# ─────────────────────────────────────────────────────────────────────────────
def publish_events(count: int, interval: float) -> None:
    publisher = pubsub_v1.PublisherClient()

    print(f"\n📡 Iniciando publicación de eventos en Pub/Sub")
    print(f"   Topic    : {cfg.TOPIC_PATH}")
    print(f"   Mensajes : {count}")
    print(f"   Intervalo: {interval}s")
    print(f"{'─'*50}")

    futures   = []
    sent_ok   = 0
    sent_err  = 0
    start_time = time.time()

    for seq in range(1, count + 1):
        event = generate_order_event(seq)
        data  = json.dumps(event, ensure_ascii=False).encode("utf-8")

        # Atributos del mensaje para filtrado en Pub/Sub
        attributes = {
            "source":   "event_generator",
            "version":  "1.0",
            "category": event.get("category", "unknown"),
        }

        try:
            future = publisher.publish(cfg.TOPIC_PATH, data=data, **attributes)
            futures.append((seq, future, event))
            sent_ok += 1

            # Imprimir progreso cada 10 mensajes
            if seq % 10 == 0 or seq == count:
                elapsed = time.time() - start_time
                rate    = seq / elapsed if elapsed > 0 else 0
                print(
                    f"  [{seq:>4}/{count}] "
                    f"✉️  {event.get('order_id', 'INVALID'):<28} "
                    f"| {event.get('category', 'N/A'):<12} "
                    f"| {rate:.1f} msg/s",
                    flush=True,
                )

        except Exception as e:
            print(f"  [{seq:>4}] ❌ Error publicando: {e}")
            sent_err += 1

        if interval > 0:
            time.sleep(interval)

    # Esperar confirmación de todos los futures (entrega asíncrona)
    print(f"\n⏳ Esperando confirmación de entrega...")
    for seq, future, event in futures:
        try:
            msg_id = future.result(timeout=30)
        except Exception as e:
            print(f"  ⚠️  Mensaje {seq} no confirmado: {e}")

    elapsed = time.time() - start_time
    print(f"\n{'═'*50}")
    print(f"  ✅ Publicación completada")
    print(f"  Enviados  : {sent_ok}")
    print(f"  Errores   : {sent_err}")
    print(f"  Tiempo    : {elapsed:.1f}s")
    print(f"  Velocidad : {sent_ok/elapsed:.1f} msg/s")
    print(f"{'═'*50}\n")


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────
def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generador de eventos de órdenes para el lab Pub/Sub → Dataflow"
    )
    parser.add_argument(
        "--count",
        type=int,
        default=cfg.MAX_MESSAGES,
        help=f"Número de mensajes a publicar (default: {cfg.MAX_MESSAGES})",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=cfg.PUBLISH_INTERVAL,
        help=f"Segundos entre mensajes (default: {cfg.PUBLISH_INTERVAL})",
    )
    args = parser.parse_args()
    publish_events(count=args.count, interval=args.interval)


if __name__ == "__main__":
    main()
