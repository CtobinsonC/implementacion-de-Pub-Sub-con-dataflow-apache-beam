# 🧪 Guía Paso a Paso — Lab Pub/Sub → Dataflow → BigQuery

> **Proyecto GCP:** `lab-pusub-dataflow-caleb`  
> **Herramienta de dependencias:** `uv`  
> **Runner inicial:** DirectRunner (local) → DataflowRunner (cloud)

---

## FASE 0 — Preparación de GCP (una sola vez)

### 0.1 — Autenticarte con tu cuenta Google

Abre una terminal en tu proyecto y ejecuta:

```powershell
# Iniciar sesión (abre el navegador)
gcloud auth login

# Configurar credenciales para las librerías Python
gcloud auth application-default login

# Establecer el proyecto por defecto
gcloud config set project lab-pusub-dataflow-caleb
```

✅ **Verificación:**
```powershell
gcloud config get project
# Debe mostrar: lab-pusub-dataflow-caleb
```

---

### 0.2 — Habilitar las APIs necesarias

```powershell
gcloud services enable pubsub.googleapis.com
gcloud services enable dataflow.googleapis.com
gcloud services enable bigquery.googleapis.com
gcloud services enable storage.googleapis.com
```

> ⏱️ Cada API tarda ~10 segundos en habilitarse.

✅ **Verificación:**
```powershell
gcloud services list --enabled --filter="NAME:(pubsub OR dataflow OR bigquery OR storage)"
```
Debes ver las 4 APIs en estado `ENABLED`.

---

### 0.3 — Verificar permisos IAM

Tu cuenta necesita estos roles en el proyecto:

| Rol | Para qué sirve |
|-----|---------------|
| `Pub/Sub Editor` | Crear topics y subscriptions |
| `BigQuery Data Editor` | Crear datasets y tablas |
| `BigQuery Job User` | Ejecutar queries |
| `Dataflow Developer` | Lanzar jobs de Dataflow |
| `Storage Admin` | Crear bucket para staging |

```powershell
# Ver los roles que tienes asignados
gcloud projects get-iam-policy lab-pusub-dataflow-caleb \
  --flatten="bindings[].members" \
  --filter="bindings.members:$(gcloud config get account)"
```

> 💡 Si creaste el proyecto tú mismo, probablemente ya eres `Owner` y tienes todos los permisos.

---

## FASE 1 — Crear Recursos GCP

> **Script:** `setup/create_resources.py`  
> **Qué hace:** Crea el Topic, la Subscription, el Dataset de BigQuery, las 2 tablas y el bucket de GCS.

### Ejecutar:

```powershell
uv run python setup/create_resources.py
```

### Salida esperada:

```
🚀 Iniciando setup del laboratorio...
   Proyecto GCP : lab-pusub-dataflow-caleb
   Región       : us-central1

════════════════════════════════════════════════════════════
  1. Creando recursos Pub/Sub
════════════════════════════════════════════════════════════
  ✅ Topic creado: projects/lab-pusub-dataflow-caleb/topics/orders-topic
  ✅ Subscription creada: projects/lab-pusub-dataflow-caleb/subscriptions/orders-subscription

════════════════════════════════════════════════════════════
  2. Creando recursos BigQuery
════════════════════════════════════════════════════════════
  ✅ Dataset creado: ecommerce_streaming
  ✅ Tabla creada: lab-pusub-dataflow-caleb.ecommerce_streaming.orders_raw
  ℹ️  Particionada por: event_timestamp
  ✅ Tabla creada: lab-pusub-dataflow-caleb.ecommerce_streaming.orders_aggregated
  ℹ️  Particionada por: window_start

════════════════════════════════════════════════════════════
  3. Creando GCS Bucket para Dataflow
════════════════════════════════════════════════════════════
  ✅ Bucket creado: gs://lab-pusub-dataflow-caleb-dataflow-temp

════════════════════════════════════════════════════════════
  ✅ Setup completado exitosamente
════════════════════════════════════════════════════════════
```

> ⚠️ Si algún recurso ya existe, verás `⏭️  (ya existe)` — eso está bien, el script es idempotente.

### ✅ Verificar en la Consola GCP:

| Servicio | URL de verificación |
|----------|-------------------|
| Pub/Sub Topics | https://console.cloud.google.com/cloudpubsub/topic/list |
| BigQuery Dataset | https://console.cloud.google.com/bigquery |
| GCS Bucket | https://console.cloud.google.com/storage/browser |

---

## FASE 2 — Publicar Eventos a Pub/Sub

> **Script:** `publisher/event_generator.py`  
> **Qué hace:** Genera órdenes de e-commerce falsas con Faker y las publica en el topic de Pub/Sub.

### Ejecutar (Terminal A):

```powershell
# Publicar 100 mensajes con 0.2 segundos de intervalo
uv run python publisher/event_generator.py --count 100 --interval 0.2
```

### Parámetros disponibles:

| Parámetro | Default | Descripción |
|-----------|---------|-------------|
| `--count` | 500 | Número de mensajes a publicar |
| `--interval` | 0.5 | Segundos entre cada mensaje |

### Salida esperada:

```
📡 Iniciando publicación de eventos en Pub/Sub
   Topic    : projects/lab-pusub-dataflow-caleb/topics/orders-topic
   Mensajes : 100
   Intervalo: 0.2s
──────────────────────────────────────────────────
  [  10/100] ✉️  ORD-20240401-00010            | Electronics  | 4.8 msg/s
  [  20/100] ✉️  ORD-20240401-00020            | Clothing     | 4.9 msg/s
  [  30/100] ✉️  ORD-20240401-INVALID-00031    | unknown      | 4.8 msg/s  ← mensaje inválido (~5%)
  ...
  [ 100/100] ✉️  ORD-20240401-00100            | Home         | 4.9 msg/s

⏳ Esperando confirmación de entrega...

══════════════════════════════════════════════════
  ✅ Publicación completada
  Enviados  : 100
  Errores   : 0
  Tiempo    : 20.8s
  Velocidad : 4.8 msg/s
══════════════════════════════════════════════════
```

### ✅ Verificar en Pub/Sub:

```powershell
# Ver cuántos mensajes están pendientes en la subscription
gcloud pubsub subscriptions describe orders-subscription \
  --format="value(name, messageRetentionDuration)"
```

O en la consola: **Pub/Sub → Subscriptions → orders-subscription → Métricas**  
Busca la métrica `Undelivered message count`.

---

## FASE 3 — Ejecutar el Pipeline Apache Beam (Local)

> **Script:** `pipeline/beam_pipeline.py --runner DirectRunner`  
> **Qué hace:** Lee mensajes de Pub/Sub, los valida, enriquece y escribe en BigQuery.  
> **Runner:** DirectRunner = corre en tu máquina. No genera costo en GCP.

> ⚠️ **Importante:** El pipeline es streaming y corre indefinidamente. Ábrelo en una **Terminal B** mientras el generador corre en la Terminal A.

### Ejecutar (Terminal B):

```powershell
uv run python pipeline/beam_pipeline.py --runner DirectRunner
```

### Salida esperada (logs en consola):

```
2024-04-01 23:35:00 [INFO] beam_pipeline: 🚀 Iniciando pipeline con runner: DirectRunner
2024-04-01 23:35:00 [INFO] beam_pipeline:    Proyecto  : lab-pusub-dataflow-caleb
2024-04-01 23:35:00 [INFO] beam_pipeline:    Topic     : projects/.../topics/orders-topic
2024-04-01 23:35:00 [INFO] beam_pipeline:    Tabla raw : lab-pusub-dataflow-caleb:ecommerce_streaming.orders_raw
2024-04-01 23:35:00 [INFO] beam_pipeline:    Tabla agg : lab-pusub-dataflow-caleb:ecommerce_streaming.orders_aggregated
...
2024-04-01 23:35:05 [WARNING] Registro INVÁLIDO [ORD-INVALID-00031]: ['Campo requerido ausente: customer_id', 'quantity inválida: -1']
2024-04-01 23:35:10 [INFO] Ventana [2024-04-01T23:35:00] | Electronics/Mexico | 8 órdenes | $9841.20 revenue
2024-04-01 23:35:10 [INFO] Ventana [2024-04-01T23:35:00] | Clothing/Colombia  | 3 órdenes | $419.97 revenue
```

### Lo que está pasando internamente:

```
ReadFromPubSub      → Lee de orders-subscription
    ↓
ParseMessage        → bytes → dict Python
    ↓
ValidateRecord      → Filtra registros con campos nulos o valores negativos
    ├─ [inválidos]  → WARNING en el log (dead-letter pattern)
    ↓
EnrichRecord        → Agrega: total_amount, order_size, processed_at
    ↓
    ├─ BRANCH A → FormatForBigQuery → WriteToBigQuery (orders_raw)
    └─ BRANCH B → WindowInto(60s) → GroupByKey → AggregateWindow
                  → WriteToBigQuery (orders_aggregated)
```

### Detener el pipeline:

```
Ctrl + C
```

---

## FASE 4 — Verificar Datos en BigQuery

Mientras el pipeline está corriendo (o después de detenerlo), verifica los datos:

### Opción A — Usando el menú del lab:

```powershell
uv run python main.py
# Selecciona opción 5
```

### Opción B — BigQuery Console (recomendado para visualizar mejor):

Abre: https://console.cloud.google.com/bigquery

**Query 1 — Ver órdenes procesadas (raw):**
```sql
SELECT
    order_id,
    customer_id,
    category,
    country,
    quantity,
    unit_price,
    total_amount,     -- ← Calculado por Beam
    order_size,       -- ← Clasificado por Beam
    processed_at
FROM `lab-pusub-dataflow-caleb.ecommerce_streaming.orders_raw`
ORDER BY processed_at DESC
LIMIT 20;
```

**Query 2 — Resumen por categoría:**
```sql
SELECT
    category,
    COUNT(*) AS total_ordenes,
    ROUND(SUM(total_amount), 2) AS revenue_total,
    ROUND(AVG(total_amount), 2) AS ticket_promedio,
    COUNTIF(order_size = 'large') AS ordenes_grandes
FROM `lab-pusub-dataflow-caleb.ecommerce_streaming.orders_raw`
WHERE is_valid = TRUE
GROUP BY category
ORDER BY revenue_total DESC;
```

**Query 3 — Ver agregados por ventana de 60s:**
```sql
SELECT
    window_start,
    window_end,
    category,
    country,
    total_orders,
    ROUND(total_revenue, 2) AS revenue,
    ROUND(avg_order_value, 2) AS ticket_promedio,
    ROUND(max_order_value, 2) AS orden_maxima
FROM `lab-pusub-dataflow-caleb.ecommerce_streaming.orders_aggregated`
ORDER BY window_start DESC;
```

**Query 4 — Validación (inválidos vs válidos):**
```sql
SELECT
    is_valid,
    COUNT(*) AS total,
    ROUND(AVG(total_amount), 2) AS avg_amount
FROM `lab-pusub-dataflow-caleb.ecommerce_streaming.orders_raw`
GROUP BY is_valid;
```

---

## FASE 5 — Deploy a Cloud Dataflow (Opcional)

> 💰 **Costo estimado:** ~$0.30–0.50 USD por 30 minutos de ejecución.  
> ✅ **Prerrequisito:** El bucket GCS ya fue creado en la Fase 1.

### Ejecutar:

```powershell
uv run python pipeline/beam_pipeline.py --runner DataflowRunner
```

### Qué ocurre tras ejecutar el comando:

1. Beam **sube el código** al bucket de staging en GCS
2. **Lanza el job** en Dataflow (puede tomar 3-5 minutos en iniciar)
3. El pipeline corre en la nube — puedes **cerrar tu terminal local**

### Monitorear el job:

👉 Abre: https://console.cloud.google.com/dataflow/jobs

Verás:
- El **DAG visual** del pipeline (todos los pasos conectados)
- Métricas en tiempo real: throughput, latencia, elementos procesados
- Logs de cada worker

### Cancelar el job cuando termines:

```powershell
# Obtener el ID del job activo y cancelarlo
$JOB_ID = gcloud dataflow jobs list `
  --region=us-central1 `
  --status=active `
  --format="value(id)" | Select-Object -First 1

gcloud dataflow jobs cancel $JOB_ID --region=us-central1
```

---

## 🧹 Limpieza de Recursos (al terminar el lab)

Para evitar costos continuos, elimina los recursos cuando termines:

```powershell
# Eliminar subscription y topic de Pub/Sub
gcloud pubsub subscriptions delete orders-subscription
gcloud pubsub topics delete orders-topic

# Eliminar el bucket de GCS (y su contenido)
gsutil rm -r gs://lab-pusub-dataflow-caleb-dataflow-temp

# Eliminar el dataset de BigQuery (y todas sus tablas)
bq rm -r -f lab-pusub-dataflow-caleb:ecommerce_streaming
```

> 💡 Las tablas de BigQuery **no generan costo de procesamiento** hasta que ejecutas queries. Solo el almacenamiento ($0.02/GB/mes) — probablemente < $0.01 por este lab.

---

## 📊 Resumen de lo que practicaste

| Concepto | Implementado en |
|----------|----------------|
| Pub/Sub como receptor de streaming | `event_generator.py` → topic |
| Suscripción pull desde Dataflow | `ReadFromPubSub(subscription=...)` |
| Pipeline Apache Beam con PTransforms | `beam_pipeline.py` |
| Outputs laterales (dead-letter pattern) | `ValidateRecordFn` con `TaggedOutput` |
| Transformación y enriquecimiento de datos | `EnrichRecordFn` |
| Ventanas de tiempo fijas (Fixed Windows) | `WindowInto(FixedWindows(60))` |
| Agregaciones por ventana | `GroupByKey` + `AggregateWindowFn` |
| Escritura en BigQuery Streaming | `WriteToBigQuery(method="STREAMING_INSERTS")` |
| DirectRunner vs DataflowRunner | Argumento `--runner` |
| Tablas particionadas en BigQuery | Partición por `event_timestamp` y `window_start` |
