# 🚀 Lab: Pipeline en Tiempo Real — Pub/Sub → Dataflow → BigQuery

> **Laboratorio práctico de Data Engineering en GCP**  
> Implementa un pipeline de streaming completo usando Pub/Sub, Apache Beam y BigQuery.

---

## 🏗️ Arquitectura

```
┌─────────────────────────────────────────────────────────────────────┐
│                                                                     │
│  [Python Generator]  ──►  [Cloud Pub/Sub]  ──►  [Cloud Dataflow]   │
│   event_generator.py        orders-topic       beam_pipeline.py    │
│   (Faker + JSON)         (orders-subscription)   (Apache Beam)     │
│                                                       │             │
│                                          ┌────────────┴──────────┐  │
│                                          ▼                       ▼  │
│                                   [BigQuery]               [BigQuery]│
│                                   orders_raw           orders_aggregated│
│                               (datos enriquecidos)   (agregados 60s) │
└─────────────────────────────────────────────────────────────────────┘
```

## 🗂️ Estructura del Proyecto

```
lab-pubsub_dataflow/
├── config.py                        # ⚙️  Configuración central (EDITAR AQUÍ)
├── requirements.txt                 # 📦 Dependencias Python
├── main.py                          # 🎮 Menú interactivo del lab
│
├── publisher/
│   └── event_generator.py           # 📡 Genera y publica eventos a Pub/Sub
│
├── pipeline/
│   └── beam_pipeline.py             # ⚡ Pipeline Apache Beam (núcleo del lab)
│
└── setup/
    ├── create_resources.py          # 🏗️  Crea todos los recursos GCP
    └── schema/
        ├── orders_raw.json          # 📋 Schema tabla BigQuery (raw)
        └── orders_aggregated.json   # 📋 Schema tabla BigQuery (agregados)
```

---

## 📋 Prerrequisitos

### 1. Python 3.12 + Dependencias (con `uv`)

Este lab usa **`uv`** para gestión de dependencias. El archivo `.python-version` ya está
configurado a Python 3.12 (requerido por `apache-beam`).

```powershell
# Instalar dependencias y crear entorno automáticamente
uv sync

# Verificar que se usó Python 3.12
uv run python --version
```

> ⏱️ `uv` es mucho más rápido que pip — la instalación tarda ~30-60 segundos.

> 💡 Todos los comandos del lab deben ejecutarse con el prefijo `uv run`:
> ```powershell
> uv run python main.py
> uv run python setup/create_resources.py
> uv run python publisher/event_generator.py
> uv run python pipeline/beam_pipeline.py
> ```

### 3. Autenticación GCP

```powershell
# Iniciar sesión con tu cuenta Google
gcloud auth login

# Configurar credenciales para las librerías Python
gcloud auth application-default login

# Configurar el proyecto por defecto
gcloud config set project lab-pusub-dataflow-caleb
```

### 4. Verificar APIs habilitadas en GCP

Asegúrate de tener estas APIs activas en tu proyecto:

```powershell
gcloud services enable pubsub.googleapis.com
gcloud services enable dataflow.googleapis.com
gcloud services enable bigquery.googleapis.com
gcloud services enable storage.googleapis.com
```

---

## 🚦 Guía Paso a Paso

### Fase 1 — Configuración (5 min)

Edita `config.py` si tu Project ID es diferente:

```python
PROJECT_ID = "lab-pusub-dataflow-caleb"   # ← Tu proyecto GCP
REGION     = "us-central1"
```

### Fase 2 — Crear Infraestructura GCP (5 min)

```powershell
python setup/create_resources.py
```

**¿Qué crea este script?**
| Recurso | Nombre |
|---------|--------|
| Pub/Sub Topic | `orders-topic` |
| Pub/Sub Subscription | `orders-subscription` |
| BigQuery Dataset | `ecommerce_streaming` |
| BigQuery Tabla | `ecommerce_streaming.orders_raw` |
| BigQuery Tabla | `ecommerce_streaming.orders_aggregated` |
| GCS Bucket | `lab-pusub-dataflow-caleb-dataflow-temp` |

**Verifica en la consola GCP:**
- [Pub/Sub Topics](https://console.cloud.google.com/cloudpubsub/topic/list)
- [BigQuery](https://console.cloud.google.com/bigquery)

---

### Fase 3 — Publicar Eventos a Pub/Sub (5 min)

Abre una **terminal nueva** y ejecuta:

```powershell
# Publicar 100 mensajes con 0.2s de intervalo
python publisher/event_generator.py --count 100 --interval 0.2
```

**¿Qué hace el generador?**
- Genera eventos JSON de órdenes de e-commerce (15 productos, 7 países)
- ~5% de mensajes son intencionalmente **inválidos** (para probar la validación en Beam)
- Los publica de forma asíncrona al topic de Pub/Sub

**Verifica en la consola:**  
[Pub/Sub → Mensajes sin confirmar](https://console.cloud.google.com/cloudpubsub/subscription/list)

---

### Fase 4 — Ejecutar Pipeline Apache Beam (Local) (20 min)

> 🎓 **Esta es la parte más importante del lab** — aquí está toda la lógica de Dataflow.

En otra terminal (mientras el generador publica), ejecuta:

```powershell
python pipeline/beam_pipeline.py --runner DirectRunner
```

**¿Qué hace el pipeline?**

```
ReadFromPubSub          ← Lee mensajes de la subscription
    │
ParseMessage            ← Decode bytes → dict Python (errors → log)
    │
ValidateRecord          ← Valida campos requeridos y valores
    │
    ├── [INVÁLIDOS] → Log de advertencia (dead-letter pattern)
    │
EnrichRecord            ← Calcula total_amount, order_size, processed_at
    │
    ├── BRANCH A: FormatForBigQuery → WriteToBigQuery (orders_raw)
    │
    └── BRANCH B: WindowInto(60s) → GroupByKey → AggregateWindow
                     → WriteToBigQuery (orders_aggregated)
```

**Detener el pipeline:** `Ctrl + C`

---

### Fase 5 — Verificar Datos en BigQuery (10 min)

```powershell
python main.py  # Opción 5
```

O directamente en BigQuery Console:

```sql
-- Ver órdenes procesadas
SELECT
    category,
    country,
    order_size,
    quantity,
    unit_price,
    total_amount,   -- ← Calculado por Beam
    processed_at
FROM `lab-pusub-dataflow-caleb.ecommerce_streaming.orders_raw`
ORDER BY processed_at DESC
LIMIT 20;
```

```sql
-- Ver agregados por ventana de 60s
SELECT
    window_start,
    window_end,
    category,
    country,
    total_orders,
    ROUND(total_revenue, 2) AS revenue,
    ROUND(avg_order_value, 2) AS ticket_promedio
FROM `lab-pusub-dataflow-caleb.ecommerce_streaming.orders_aggregated`
ORDER BY window_start DESC;
```

---

### Fase 6 — Deploy a Cloud Dataflow (Opcional) (30 min)

> ⚠️ **Genera costos** (~$0.30-0.50 por 30 minutos). Cancela el job cuando termines.

```powershell
python pipeline/beam_pipeline.py --runner DataflowRunner
```

**Monitorear el job:**
- [Consola de Dataflow](https://console.cloud.google.com/dataflow/jobs)
- Verás el DAG del pipeline visualmente
- Métricas en tiempo real (throughput, latencia, errores)

**Cancelar el job cuando termines:**
```powershell
gcloud dataflow jobs cancel $(gcloud dataflow jobs list --region=us-central1 --status=active --format="value(id)" | head -1) --region=us-central1
```

---

## 🧪 Conceptos Clave Practicados

| Concepto | Dónde se implementa |
|----------|---------------------|
| **Pub/Sub como receptor de streaming** | `publisher/event_generator.py` |
| **Suscripción tipo pull** | `ReadFromPubSub(subscription=...)` |
| **PTransforms personalizados** | `ParseMessageFn`, `ValidateRecordFn`, `EnrichRecordFn` |
| **Outputs laterales (side outputs)** | `.with_outputs()` + `TaggedOutput` en ValidateRecord |
| **Dead-letter pattern** | Mensajes inválidos aislados y logueados |
| **Fixed Windows (ventanas fijas)** | `WindowInto(FixedWindows(60))` |
| **GroupByKey + Aggregation** | Agregados por `(category, country)` por ventana |
| **WriteToBigQuery Streaming** | `method="STREAMING_INSERTS"` |
| **DirectRunner vs DataflowRunner** | Argumento `--runner` en el pipeline |

---

## ⚠️ Troubleshooting

### Error: `ModuleNotFoundError: No module named 'apache_beam'`
```powershell
# Asegúrate de activar el venv
.venv\Scripts\activate
pip install -r requirements.txt
```

### Error: `google.auth.exceptions.DefaultCredentialsError`
```powershell
gcloud auth application-default login
```

### Error: `403 Permission denied` en BigQuery o Pub/Sub
```powershell
# Verifica que el proyecto esté correcto
gcloud config get project

# Verifica los permisos del usuario en IAM Console
# Roles necesarios: Pub/Sub Editor, BigQuery Data Editor, Dataflow Developer
```

### El pipeline no lee mensajes (subscription vacía)
1. Verifica que el generador esté corriendo en otra terminal
2. Confirma que el topic y subscription existan:
   ```powershell
   gcloud pubsub topics list
   gcloud pubsub subscriptions list
   ```

---

## 💡 Menú Interactivo

```powershell
python main.py
```

```
╔═══════════════════════════════════════════════════════════════╗
║     🚀  LAB: Pub/Sub  ──▶  Dataflow  ──▶  BigQuery          ║
╚═══════════════════════════════════════════════════════════════╝

  [1] 🏗️  Crear recursos GCP
  [2] 📡  Publicar eventos en Pub/Sub
  [3] ⚡  Ejecutar pipeline (DirectRunner — local)
  [4] ☁️  Ejecutar pipeline (DataflowRunner — GCP)
  [5] 📊  Consultas de verificación en BigQuery
  [0] 🚪  Salir
```

---

## 📚 Referencias

- [Apache Beam Programming Guide](https://beam.apache.org/documentation/programming-guide/)
- [Pub/Sub Python Client](https://cloud.google.com/pubsub/docs/pubsub-dataflow)
- [Dataflow Streaming](https://cloud.google.com/dataflow/docs/guides/streaming-overview)
- [BigQuery Write API](https://cloud.google.com/bigquery/docs/write-api)
