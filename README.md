# Snowflake + Airflow: hands-on data pipeline

Personal project to learn Snowflake hands-on, built over two weeks in December 2026.
It ends in an end-to-end pipeline: **REST API → raw layer (VARIANT) → stream → incremental MERGE → orchestrated with Airflow**, with data quality checks and tests.

*Versión en español: [README.es.md](README.es.md). Code comments and the day-by-day scripts are in Spanish.*

**Stack:** Snowflake · Apache Airflow 3.4 · Python 3.14 · pytest · WSL (Ubuntu)

## Main project: Argentine exchange rates pipeline

An Airflow DAG ([`airflow/dags/dolar_a_snowflake.py`](airflow/dags/dolar_a_snowflake.py)) runs Monday to Friday at 11:00, 14:00 and 17:00 (Buenos Aires time) during market hours:

```
dolarapi.com ─► extract ─► RAW_DOLAR ─► RAW_DOLAR_STREAM ─► MERGE ─► DOLAR_COTIZACIONES
 (REST API)    (Python)   (raw JSON in    (only unprocessed   (key: type   (one row per real
                           VARIANT)        loads)              + timestamp) price, no duplicates)
```

| Task | What it does |
|---|---|
| `crear_objetos` | Creates tables and stream if missing (`IF NOT EXISTS`; the stream is never replaced, to keep its offset) |
| `extraer` | Calls the API with `requests` |
| `cargar` | Inserts the raw response into `RAW_DOLAR` (VARIANT + load timestamp) |
| `validar_raw` | Fails if the latest load is empty |
| `hay_novedades` | Short-circuit on `SYSTEM$STREAM_HAS_DATA`: skips the rest when there is nothing new |
| `transformar` | `MERGE` using `LATERAL FLATTEN` and `QUALIFY` to deduplicate |
| `validar_limpia` | Fails on duplicate business keys or if the stream was not fully consumed |
| `controles_calidad` | 5 data quality checks: nulls, impossible prices, buy > sell, unexpected categories, jumps > 10 % (`LAG`) |

**Highlights**
- **Idempotent:** a load with no price changes inserts 0 rows. 28 raw snapshots collapsed into 11 real prices.
- **Two test layers:** unit tests (`pytest airflow/tests`) check DAG integrity without touching Snowflake; integration tests (`pytest -m integracion airflow/tests`) compile every SQL statement of the DAG against Snowflake with `EXPLAIN`, catching typos or missing columns before a run.
- **Security:** key-pair authentication (`SNOWFLAKE_JWT`); the private key and `.env` are git-ignored. A read-only role with future grants was tested for least privilege.
- **Cost control:** X-Small warehouse with auto-suspend and a 10-credit monthly resource monitor.
- **Resilience:** retries with delay; tasks recovered on their own after a network drop.

## Repository layout

```
airflow/dags/      Airflow DAG (the pipeline)
airflow/tests/     pytest unit and integration tests
sql/               pipeline SQL: raw -> stream -> MERGE, and data quality checks
python/            standalone ingestion scripts (key-pair connection, API load)
docs/              setup guide: Airflow 3.4 on WSL + Snowflake connection
learning/          Snowflake fundamentals I practiced before the project (Spanish)
```

## Snowflake fundamentals practiced (`learning/`)

| File | Topic |
|---|---|
| [01_setup_sql_basico.sql](learning/01_setup_sql_basico.sql) | Warehouse, database, schema, tables, basic SQL |
| [02_stage_copy_into_json.sql](learning/02_stage_copy_into_json.sql) | File formats, stages, COPY INTO, JSON with VARIANT |
| [03_merge.sql](learning/03_merge.sql) | MERGE (upsert) |
| [04_streams_tasks.sql](learning/04_streams_tasks.sql) | Incremental loads with STREAM + TASK |
| [05_performance_costos.sql](learning/05_performance_costos.sql) | Warehouse sizing, query profile, spilling, cost, resource monitor |
| [06_time_travel_roles.sql](learning/06_time_travel_roles.sql) | Time Travel, UNDROP, zero-copy clone, RBAC |
| [08_python_api.sql](learning/08_python_api.sql) | Key-pair auth and loading an API into VARIANT |

## Key takeaways

- **Separated storage and compute:** warehouses are compute only, billed per second while running.
- **Performance:** a bigger warehouse does not help light queries. On a query spilling 8 GB, moving from XS to S made it 4x faster *and* cheaper.
- **Streams + MERGE** give incremental processing: the stream tracks what is new, and a successful DML advances its offset.
- **Secondary roles** (`ALL` by default) can widen a session's privileges; use `USE SECONDARY ROLES NONE` to test a role.
- With key-pair auth, the Airflow Snowflake connection needs `authenticator = SNOWFLAKE_JWT` on recent connector versions.
