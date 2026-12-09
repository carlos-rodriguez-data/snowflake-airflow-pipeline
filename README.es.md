# Snowflake hands-on

*English version: [README.md](README.md)*

Proyecto personal para aprender Snowflake a nivel práctico, con scripts SQL por día.
El objetivo final es un pipeline propio: **API → stage → tabla cruda (VARIANT) → MERGE incremental → orquestado con Airflow**.

Entorno: cuenta de prueba de Snowflake, warehouse `mi_wh` (X-Small, `AUTO_SUSPEND = 60`), base `practica.demo`.

## Mini proyecto: cotizaciones del dólar

Pipeline orquestado con **Airflow 3.4** ([DAG](airflow/dags/dolar_a_snowflake.py)) que corre de lunes a viernes a las 11, 14 y 17 hs:

```
dolarapi.com ─► extraer ─► RAW_DOLAR ─► RAW_DOLAR_STREAM ─► MERGE ─► DOLAR_COTIZACIONES
  (API REST)    (Python)   (JSON crudo     (solo cargas      (casa +      (1 fila por precio
                            en VARIANT)     sin procesar)     fecha)       real, sin duplicados)
```

| Tarea | Qué hace |
|---|---|
| `crear_objetos` | Crea tablas y stream si no existen (`IF NOT EXISTS`, nunca `REPLACE` el stream) |
| `extraer` | Llama a la API con `requests` |
| `cargar` | Inserta la respuesta cruda en `RAW_DOLAR` (VARIANT + hora de carga) |
| `validar_raw` | Falla si la última carga vino vacía |
| `hay_novedades` | `SYSTEM$STREAM_HAS_DATA`: si no hay cargas nuevas, saltea el resto |
| `transformar` | `MERGE` con `LATERAL FLATTEN` y `QUALIFY` para deduplicar |
| `validar_limpia` | Falla si hay claves duplicadas o si el stream quedó con datos |
| `controles_calidad` | 5 controles de datos (nulos, precios imposibles, compra > venta, casas inesperadas, saltos > 10 %) |

- **Idempotente:** una carga sin cambios de precio inserta 0 filas. De 28 fotos crudas quedaron 11 precios reales.
- **Tests unitarios:** `pytest airflow/tests` revisa, sin conectarse, que el DAG cargue y que las tareas estén en orden.
- **Tests de integración:** `pytest -m integracion airflow/tests` compila con `EXPLAIN` todo el SQL del DAG contra Snowflake (sintaxis, tablas, columnas) sin ejecutarlo.
- **Seguridad:** conexión con key-pair (`SNOWFLAKE_JWT`); la clave privada y el `.env` no se suben.
- **Costos:** warehouse X-Small con auto-suspend y resource monitor de 10 créditos por mes.

## Estructura

```
airflow/dags/      DAG de Airflow (el pipeline)
airflow/tests/     tests unitarios y de integración con pytest
sql/               SQL del pipeline: raw -> stream -> MERGE, y controles de calidad
python/            scripts de ingesta sueltos (conexión key-pair, carga de la API)
docs/              guía de instalación: Airflow 3.4 en WSL + conexión a Snowflake
learning/          fundamentos de Snowflake que practiqué antes del proyecto
```

| Archivo | Tema |
|---|---|
| [learning/01_setup_sql_basico.sql](learning/01_setup_sql_basico.sql) | Warehouse, base, schema, tabla y SQL básico |
| [learning/02_stage_copy_into_json.sql](learning/02_stage_copy_into_json.sql) | File format, stage, COPY INTO y JSON con VARIANT |
| [learning/03_merge.sql](learning/03_merge.sql) | MERGE (upsert) |
| [learning/04_streams_tasks.sql](learning/04_streams_tasks.sql) | Carga incremental con STREAM + TASK |
| [learning/05_performance_costos.sql](learning/05_performance_costos.sql) | Tamaños de warehouse, query profile, spilling, costo y resource monitor |
| [learning/06_time_travel_roles.sql](learning/06_time_travel_roles.sql) | Time Travel, UNDROP, zero-copy clone y roles (RBAC) |
| [learning/08_python_api.sql](learning/08_python_api.sql) | Key-pair y carga de una API en VARIANT |
| [sql/01_raw_stream_merge.sql](sql/01_raw_stream_merge.sql) | Pipeline: raw → stream → MERGE a tabla limpia |
| [sql/02_calidad_datos.sql](sql/02_calidad_datos.sql) | Controles de calidad de datos |
| [docs/setup_airflow_wsl.md](docs/setup_airflow_wsl.md) | Instalación de Airflow y conexión a Snowflake |

## Lo que aprendí

- **Storage y compute separados:** el warehouse es solo cómputo; se paga por segundo mientras está prendido.
- **COPY INTO es idempotente:** guarda qué archivos ya cargó y no los repite.
- **Stream + Task:** el stream decide *qué* procesar (solo los cambios) y la task decide *cuándo*. Si el stream está vacío, la task se saltea y no gasta créditos.
- **Performance:** agrandar el warehouse no ayuda con consultas livianas. En una consulta con 8 GB de spilling, pasar de XS a S la hizo 4 veces más rápida y además más barata.
- **Time Travel:** permite consultar y recuperar datos del pasado, y los clones no duplican almacenamiento.
- **Resource monitor:** un tope mensual de créditos que avisa al 50 y 80 % y suspende el warehouse al 100 %.
- **Roles (RBAC):** los permisos van a roles y los roles a usuarios. Un rol de solo lectura necesita USAGE en warehouse, base y schema, más SELECT en las tablas. Con future grants las tablas nuevas quedan cubiertas. Ojo: los roles secundarios (`ALL` por defecto) suman los permisos de otros roles del usuario, así que para probar un rol conviene `USE SECONDARY ROLES NONE`.
- **Python + API:** conexión con key-pair (la clave privada y el `.env` quedan fuera de GitHub). La respuesta de la API se guarda cruda en VARIANT y se limpia con `FLATTEN` en SQL.
- **Airflow:** el mismo script, partido en tareas con dependencias, reintentos y horario. Con key-pair hay que fijar `authenticator = SNOWFLAKE_JWT` en la conexión.
- **Mini proyecto:** de 28 filas crudas a 11 precios reales. La clave del MERGE es `casa + fechaActualizacion`, y una carga sin cambios no inserta nada (idempotente).
