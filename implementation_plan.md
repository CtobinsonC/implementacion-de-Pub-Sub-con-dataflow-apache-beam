# Lab: Pipeline en Tiempo Real — Pub/Sub → Dataflow (Apache Beam) → BigQuery

## Contexto

Este laboratorio simula un pipeline de datos en tiempo real para una empresa de e-commerce que necesita procesar eventos de órdenes de compra. Los datos son publicados continuamente en Pub/Sub, procesados y transformados por un job de Dataflow (Apache Beam) y almacenados en BigQuery para análisis.

## Arquitectura

```
[Generador de Eventos (Python)]
          │
          ▼
    [Cloud Pub/Sub]
     (Topic: orders-topic)
          │
          ▼
  [Dataflow / Apache Beam]
  - Parsear JSON
  - Validar campos
  - Enriquecer datos (calcular total, timestamp UTC)
  - Ventana de tiempo (Fixed Window 60s) para agregados
          │
     ┌────┴────┐
     ▼         ▼
[BigQuery]  [BigQuery]
orders_raw  orders_aggregated
(tabla raw) (agregados por ventana)
```

## Estructura de Archivos a Crear

```
lab-pubsub_dataflow/
├── publisher/
│   └── event_generator.py        # Genera y publica eventos falsos a Pub/Sub
├── pipeline/
│   └── beam_pipeline.py          # Pipeline principal de Apache Beam / Dataflow
├── setup/
│   ├── create_resources.py       # Script para crear Topic, Subscription, Dataset, Tablas BQ
│   └── schema/
│       ├── orders_raw.json       # Schema BigQuery tabla órdenes raw
│       └── orders_aggregated.json # Schema BigQuery tabla agregados
├── config.py                     # Configuración central (project_id, topic, dataset, etc.)
├── requirements.txt              # Dependencias del proyecto
├── main.py                       # Entry point actualizado con menú CLI
└── README.md                     # Guía completa del laboratorio
```

## Escenario de Datos: Órdenes de E-Commerce

### Evento publicado en Pub/Sub (JSON)
```json
{
  "order_id": "ORD-20240401-7823",
  "customer_id": "CUST-4521",
  "product_id": "PROD-123",
  "product_name": "Laptop Pro 16",
  "category": "Electronics",
  "quantity": 2,
  "unit_price": 1299.99,
  "country": "Mexico",
  "payment_method": "credit_card",
  "event_timestamp": "2024-04-01T23:00:00Z"
}
```

### Transformaciones en Beam Pipeline
1. **Parsear** el mensaje JSON del Pub/Sub
2. **Validar** campos obligatorios (order_id, customer_id, unit_price, quantity)
3. **Enriquecer**: calcular `total_amount = quantity * unit_price`
4. **Clasificar**: agregar campo `order_size` (small/medium/large) según total_amount
5. **Escribir en BigQuery** tabla `orders_raw`
6. **Ventana de tiempo** de 60 segundos → agregar por `category` y `country` → escribir en `orders_aggregated`

## Componentes a Implementar

### 1. `config.py`
Configuración centralizada con variables que el alumno modifica (project_id, region, etc.)

### 2. `setup/create_resources.py`
Script interactivo que crea automáticamente:
- Pub/Sub Topic
- Pub/Sub Subscription
- BigQuery Dataset
- Tablas con schema definido

### 3. `publisher/event_generator.py`
- Genera N eventos aleatorios con Faker o datos hardcodeados
- Publica en lotes a Pub/Sub con intervalo configurable
- Muestra contador de mensajes enviados

### 4. `pipeline/beam_pipeline.py`
- Pipeline Apache Beam con PTransforms organizados
- Soporte para modo local (DirectRunner) y cloud (DataflowRunner)
- Manejo de errores (dead letter queue pattern)
- Logging estructurado

### 5. `main.py` (actualizado)
Menú CLI para ejecutar cada componente del lab:
```
1. Crear recursos GCP
2. Iniciar generador de eventos
3. Ejecutar pipeline (modo local/cloud)
4. Ver estadísticas en BigQuery
```

## Fases del Laboratorio

### Fase 1 — Configuración (15 min)
- Instalar dependencias
- Configurar credenciales GCP
- Editar config.py con project_id

### Fase 2 — Crear Infraestructura (10 min)
- Ejecutar `create_resources.py`
- Verificar en consola GCP

### Fase 3 — Publicar Mensajes (15 min)
- Ejecutar event_generator.py
- Verificar mensajes en Pub/Sub console

### Fase 4 — Pipeline Apache Beam Local (20 min)
- Entender el código del pipeline
- Ejecutar con DirectRunner
- Verificar datos en BigQuery

### Fase 5 — Pipeline en Dataflow (30 min)
- Deploy a Dataflow (DataflowRunner)
- Monitorear en consola de Dataflow
- Observar DAG del pipeline
- Ver datos en BigQuery en tiempo real

### Fase 6 — Consultas y Análisis (20 min)
- Consultas SQL en BigQuery
- Ver datos raw y agregados

## Open Questions

> [!IMPORTANT]
> ¿Ya tienes un proyecto GCP configurado con `gcloud auth application-default login`?  
> Necesitaré tu **Project ID** para pre-rellenar el config.py

> [!NOTE]
> El laboratorio funcionará en modo **DirectRunner** (local) sin necesidad de cuenta GCP activa, usando emuladores locales. ¿Quieres incluir también las instrucciones para el emulador de Pub/Sub?

> [!IMPORTANT]
> ¿Usas Python 3.12 o inferior? La dependencia `apache-beam` aún no soporta Python 3.14 (que indica tu pyproject.toml). Necesitaremos ajustar la versión de Python.

## Verificación

- Ejecutar pipeline en DirectRunner y verificar escritura en BigQuery
- Confirmar que los schemas de las tablas corresponden con los datos
- Validar transformaciones (total_amount, order_size) en los datos escritos
