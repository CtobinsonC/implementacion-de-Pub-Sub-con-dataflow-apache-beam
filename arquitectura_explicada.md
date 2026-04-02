# 📐 Arquitectura del Lab — Explicación Detallada

---

## 1. El Flujo Completo, Paso a Paso

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                                                                             │
│  [event_generator.py]                                                       │
│   Simula un sistema                                                         │
│   transaccional (ERP,                                                       │
│   app móvil, web)          ──publica JSON──►  [Cloud Pub/Sub]              │
│                                                  orders-topic               │
│                                                      │                      │
│                                               orders-subscription           │
│                                                      │                      │
│                                                      ▼                      │
│                                            [Cloud Dataflow]                 │
│                                          (Apache Beam pipeline)             │
│                                                      │                      │
│                              ┌───────────────────────┤                      │
│                              │                       │                      │
│                              ▼                       ▼                      │
│                        [BigQuery]              [BigQuery]                   │
│                        orders_raw          orders_aggregated                │
│                     (cada transacción)    (resumen por 60s)                 │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Cada Componente Explicado

### 🟦 Cloud Pub/Sub — El "Buffer" del Sistema

**¿Qué es?**
Un servicio de mensajería asíncrona. Funciona como una cola que desacopla a quien produce datos de quien los consume.

**¿Por qué importa el desacoplamiento?**
```
SIN Pub/Sub:
  App → Dataflow   (si Dataflow cae, la App se bloquea o pierde datos)

CON Pub/Sub:
  App → Pub/Sub → Dataflow
         ↑
   Los mensajes se guardan hasta 7 días.
   Si Dataflow reinicia, retoma desde donde quedó.
   La App nunca se entера.
```

**Conceptos clave de Pub/Sub:**
- **Topic**: el canal de publicación (muchos pueden publicar)
- **Subscription**: el canal de consumo (muchos pueden suscribirse al mismo topic)
- **At-least-once delivery**: Pub/Sub garantiza que cada mensaje llegue AL MENOS una vez — tu pipeline debe manejar duplicados (idempotencia)
- **Acknowledge (ack)**: el consumidor debe confirmar que procesó el mensaje, si no lo hace en el deadline, Pub/Sub lo reenvía

---

### 🟨 Cloud Dataflow / Apache Beam — El Cerebro del Pipeline

**¿Qué es Apache Beam?**
Es el SDK (lenguaje de programación del pipeline). Escribes el código una vez y puede correr en:
- Tu laptop (DirectRunner)
- Google Cloud (DataflowRunner)
- Apache Flink, Apache Spark, etc.

**¿Qué es Cloud Dataflow?**
El servicio administrado de GCP que ejecuta tu código Beam. GCP gestiona los workers, el escalamiento, la tolerancia a fallos — tú solo pagas por uso.

**Las 4 primitivas de Beam que usaste:**

```python
# 1. PCollection — la colección de datos que fluye
#    No es una lista en memoria, es un stream infinito en tiempo real

# 2. PTransform — una transformación aplicada a la PCollection
beam.ParDo(MiFuncion())   # elemento por elemento
beam.Map(lambda x: ...)   # transformación simple
beam.GroupByKey()         # agrupar por clave (como un GROUP BY de SQL)
beam.WindowInto(...)      # dividir el stream en ventanas de tiempo

# 3. DoFn — la función que se ejecuta por cada elemento
class MiFuncion(beam.DoFn):
    def process(self, element):
        yield elemento_transformado

# 4. Pipeline — el grafo completo de transformaciones
with beam.Pipeline() as p:
    datos = p | "Leer" >> beam.io.ReadFromPubSub(...)
            | "Transformar" >> beam.ParDo(MiFuncion())
            | "Escribir" >> beam.io.WriteToBigQuery(...)
```

---

### 🔄 El Grafo Interno del Pipeline (DAG)

Un pipeline de Beam es un **DAG** (Directed Acyclic Graph — Grafo Acíclico Dirigido). No hay loops, solo flujos hacia adelante, con posibles bifurcaciones:

```
ReadFromPubSub
      │
      ▼
ParseMessage ────────────────────────────────► [parse_errors] → Log
      │
      ▼
ValidateRecord ──────────────────────────────► [invalid_records] → Log
      │
      ▼
EnrichRecord (calcula total_amount, order_size, processed_at)
      │
      ├─────────────────────────────────────────────────────────────────────┐
      │  BRANCH A (Raw)                          BRANCH B (Agregados)      │
      ▼                                                    ▼               │
FormatForBigQuery                              WindowInto(FixedWindows 60s)│
      │                                                    │               │
      ▼                                              GroupByKey            │
WriteToBigQuery                                  (category, country)       │
(orders_raw)                                          │                    │
                                               AggregateWindowFn           │
                                               (COUNT, SUM, AVG, MAX)      │
                                                    │                      │
                                               WriteToBigQuery             │
                                               (orders_aggregated)         │
└──────────────────────────────────────────────────────────────────────────┘
```

**Concepto importante:** Un pipeline de Beam puede tener múltiples salidas (branches) desde el mismo punto — esto se llama **fan-out** y es cómo puedes alimentar múltiples destinos simultáneamente sin procesar los datos dos veces.

---

### ⏱️ Ventanas de Tiempo (Windows) — El Concepto Más Difícil

En batch processing, procesas un archivo completo. En streaming, los datos llegan infinitamente — necesitas "cortar" el stream en pedazos para poder agregar.

**Fixed Windows (lo que implementaste):**
```
tiempo ──────────────────────────────────────────────►
       │    60s    │    60s    │    60s    │    60s    │
       └───────────┴───────────┴───────────┴───────────┘
        ventana 1   ventana 2   ventana 3   ventana 4

Cada ventana de 60s agrega TODOS los mensajes que caen en ese rango.
```

**Sliding Windows** (para el futuro):
```
Ventana que avanza cada 30s pero tiene 60s de tamaño:
│─────60s─────│
      │─────60s─────│
            │─────60s─────│
Útil para métricas tipo "promedio de los últimos 60 segundos, actualizado cada 30s"
```

**Session Windows** (para el futuro):
```
Se crea una ventana por "sesión de actividad" — si no hay actividad
por N segundos, la sesión cierra.
Útil para: sesiones de usuario, secuencias de clics, etc.
```

---

### 📊 BigQuery — El Almacén de Análisis

**¿Por qué BigQuery y no una base de datos relacional?**

| | Base de datos relacional (PostgreSQL, MySQL) | BigQuery |
|--|--|--|
| Diseñado para | Transacciones OLTP (inserts/updates frecuentes) | Análisis OLAP (queries sobre millones de filas) |
| Precio | Por instancia (pagas aunque esté idle) | Por query/storage (pagas lo que usas) |
| Escalamiento | Manual (réplicas, sharding) | Automático (petabytes sin configuración) |
| Streaming | Limitado | Streaming Inserts nativos |

**Particionamiento** (lo que implementaste):
```sql
-- orders_raw está particionada por event_timestamp
-- Esto significa que internamente BQ separa los datos por día:

orders_raw$20260401  ← solo datos del 1 de abril
orders_raw$20260402  ← solo datos del 2 de abril

-- Cuando haces una query con filtro de fecha, BQ solo lee la partición relevante
-- → 10x-100x más barato y rápido
SELECT * FROM orders_raw WHERE DATE(event_timestamp) = '2026-04-02'
--                              ↑ BQ solo lee 1 partición, no toda la tabla
```

---

## 3. Los Tres Problemas que Resolviste

### Problema 1: Event Time vs Processing Time
```
Evento generado:    23:59:58  ← event_timestamp
Llega a Pub/Sub:    00:00:01  ← publish_time (día siguiente!)
Beam lo procesa:    00:00:03  ← processed_at

¿A qué ventana pertenece? Al día anterior (por event_timestamp)
                            o al día actual (por publish_time)?
```
**Esto es "late data"** — datos que llegan tarde a la ventana a la que lógicamente pertenecen. En producción se maneja con **Watermarks**.

### Problema 2: Idempotencia y At-Least-Once
Pub/Sub puede entregar el mismo mensaje DOS veces (si el ack se pierde). Tu pipeline debe tolerar duplicados. En un banco, procesar dos veces una transferencia sería catastrófico.

### Problema 3: Dead-Letter Pattern
Los registros inválidos no bloquean el pipeline — van a una salida separada (en el lab: logs, en producción: tabla dead-letter para reprocessing manual).

---

## 4. Conceptos Críticos para la Vida Real

### ✅ Debes saber explicar:

| Concepto | Definición en una frase |
|----------|------------------------|
| **Pub/Sub Topic/Subscription** | Canal de mensajería que desacopla productores de consumidores |
| **At-least-once vs exactly-once** | Pub/Sub garantiza al menos una entrega; exactamente una requiere deduplicación |
| **DoFn & PTransform** | La unidad de transformación de Beam; se ejecuta en paralelo |
| **Fixed/Sliding/Session Windows** | Formas de agrupar un stream infinito en segmentos finitos para agregar |
| **Event Time vs Processing Time** | Cuándo ocurrió el evento vs cuándo el pipeline lo procesó |
| **Watermark** | El umbral que le dice a Beam "ya no esperes más datos atrasados para esta ventana" |
| **Dead-letter queue** | Destino para mensajes que no pueden procesarse; evita que bloqueen el pipeline |
| **Streaming Inserts en BQ** | API de BigQuery para insertar filas en tiempo real (latencia < 1s) |
| **DAG del pipeline** | El grafo de transformaciones — te lo muestra Dataflow visualmente |
| **DirectRunner vs DataflowRunner** | Local para testing vs cloud para producción |

---

## 5. Este Lab en una Entidad Bancaria 🏦

### Caso de Uso Real: Sistema de Monitoreo de Transacciones

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     ARQUITECTURA BANCARIA REAL                              │
│                                                                             │
│  [Core Banking System]  [App Móvil]  [ATM Network]  [POS Terminals]        │
│          │                  │              │               │                │
│          └──────────────────┴──────────────┴───────────────┘                │
│                             │                                               │
│                             ▼                                               │
│                      [Cloud Pub/Sub]                                        │
│                    transactions-topic                                       │
│                             │                                               │
│              ┌──────────────┼──────────────┐                               │
│              │              │              │                                │
│              ▼              ▼              ▼                                │
│        [Dataflow 1]   [Dataflow 2]   [Dataflow 3]                          │
│        Fraud           Enrichment     Regulatory                           │
│        Detection       Pipeline       Reporting                            │
│              │              │              │                                │
│              ▼              ▼              ▼                                │
│      [BigQuery]       [BigQuery]     [BigQuery]                            │
│      fraud_alerts   transactions    regulatory_                            │
│      (tiempo real)  _enriched       reports                                │
│              │                                                              │
│              ▼                                                              │
│       [Pub/Sub]                                                             │
│     alerts-topic                                                           │
│              │                                                              │
│              ▼                                                              │
│    [Cloud Functions]                                                        │
│    Notifica al cliente                                                      │
│    y bloquea la tarjeta                                                    │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

### Equivalencias Lab → Banco

| Tu Lab (E-commerce) | Banco |
|---------------------|-------|
| `event_generator.py` | Core Banking System, ATMs, App Móvil |
| Evento `order` | Transacción bancaria (débito, crédito, transferencia) |
| `orders-topic` | `transactions-topic` |
| `ValidateRecordFn` | Validar monto > 0, cuenta existe, no duplicado, no lista negra |
| `EnrichRecordFn` | Agregar: país del comercio, tipo de transacción, segmento de cliente, score de riesgo |
| `order_size` (small/medium/large) | Categoría de riesgo (bajo/medio/alto) |
| `orders_raw` | `transactions_enriched` (cada transacción procesada) |
| `orders_aggregated` | `fraud_velocity_metrics` (N transacciones en X minutos por cliente) |
| Dead-letter (logs) | `transactions_failed` (para revisión manual del equipo ops) |

---

### Pipeline de Detección de Fraude (cómo se implementaría)

El mismo patrón de ventanas que implementaste, aplicado a fraude:

```python
# Regla de velocidad: más de 5 transacciones en 60 segundos = sospechoso
class DetectVelocityFraudFn(beam.DoFn):
    def process(self, element, window=beam.DoFn.WindowParam):
        account_id, transactions = element
        tx_list = list(transactions)

        if len(tx_list) >= 5:
            yield {
                "account_id":    account_id,
                "window_start":  window.start.to_utc_datetime().isoformat(),
                "tx_count":      len(tx_list),
                "total_amount":  sum(t["amount"] for t in tx_list),
                "alert_type":    "VELOCITY_FRAUD",
                "risk_score":    min(100, len(tx_list) * 15),
            }

# En el pipeline:
(
    enriched_transactions
    | WindowInto(FixedWindows(60))
    | beam.Map(lambda tx: (tx["account_id"], tx))  # KV por cuenta
    | beam.GroupByKey()
    | beam.ParDo(DetectVelocityFraudFn())
    | WriteToBigQuery("fraud_alerts")              # → Dashboard de fraude
    | beam.io.WriteToPubSub("alerts-topic")        # → Notificación inmediata
)
```

---

### Los 3 pipelines que tendría un banco

**Pipeline 1 — Tiempo Real (< 1 segundo de latencia)**
- Detección de fraude por velocidad
- Bloqueo automático de tarjetas
- Notificaciones push al cliente
- **Ventanas:** 60 segundos, sliding

**Pipeline 2 — Near Real-Time (< 1 minuto)**
- Enriquecimiento de transacciones (geolocalización, categorización de comercio)
- Actualización del perfil de gasto del cliente
- Tableros operativos en tiempo real
- **Ventanas:** 5 minutos, fixed

**Pipeline 3 — Micro-batch (cada 15 minutos)**
- Reportes regulatorios (CNBV, SBS, Superfinanciera según el país)
- Conciliación con redes de pago (Visa, Mastercard)
- Actualización de límites de crédito
- **Ventanas:** 15 minutos, fixed

---

### Consideraciones bancarias que NO tiene el lab (pero debes conocer)

| Aspecto | Lab (simplificado) | Banco (producción) |
|---------|-------------------|-------------------|
| **Seguridad** | Credenciales de usuario | VPC privada, CMEK (llaves de cifrado propias), DLP para PII |
| **Duplicados** | No se maneja | Deduplicación por `transaction_id` con Cloud Bigtable |
| **Exactamente una vez** | At-least-once | Dataflow Exactly-Once mode (más caro) |
| **Cumplimiento** | Sin restricciones | GDPR, PCI-DSS, regulaciones locales bancarias |
| **Disaster Recovery** | No aplica | Multi-región, RPO/RTO definidos |
| **Monitoreo** | Logs en consola | Cloud Monitoring, alertas, SLAs de latencia |
| **Datos PII** | Nombres en claro | Tokenización de números de cuenta, masking |
| **Costos** | Lab (~$1) | Optimización continua, committed use discounts |

---

## 6. Resumen Visual de Todo el Aprendizaje

```
                    LO QUE APRENDISTE HOY
                    ━━━━━━━━━━━━━━━━━━━━━

  PUBLICAR          TRANSPORTAR        PROCESAR          ALMACENAR
  ─────────         ───────────        ────────          ─────────
  Generar           Pub/Sub            Apache Beam       BigQuery
  eventos JSON  ──► desacopla      ──► transforma    ──► analiza
  con Python        producer/consumer  en stream         en SQL

                         │
                         ▼
              CONCEPTOS QUE DEBES DOMINAR
              ────────────────────────────
              • Event Time vs Processing Time
              • Fixed / Sliding / Session Windows
              • Dead-Letter Queue Pattern
              • At-least-once vs Exactly-once
              • Watermarks y late data
              • Particionamiento en BigQuery
              • Fan-out en pipelines (múltiples destinos)

                         │
                         ▼
              EN UN BANCO SE APLICA A:
              ────────────────────────
              • Detección de fraude en tiempo real
              • Monitoreo de transacciones
              • Reportería regulatoria automatizada
              • Alertas y notificaciones al cliente
              • Conciliación con redes de pago
```
