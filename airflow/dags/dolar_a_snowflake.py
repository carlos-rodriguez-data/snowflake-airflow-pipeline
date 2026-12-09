"""DAG: cotizaciones del dólar (dolarapi.com) -> Snowflake, de punta a punta.

  crear_objetos -> extraer -> cargar -> validar_raw
                -> hay_novedades -> transformar -> validar_limpia -> controles_calidad

- RAW_DOLAR: una "foto" de la API por corrida (JSON en VARIANT).
- RAW_DOLAR_STREAM: marca qué cargas todavía no se procesaron.
- DOLAR_COTIZACIONES: tabla limpia, una fila por casa + fechaActualizacion.
Usa la conexión de Airflow "snowflake_default" (key-pair).
"""
import json

import pendulum
import requests
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sdk import dag, task

URL = "https://dolarapi.com/v1/dolares"
CONN_ID = "snowflake_default"

# IF NOT EXISTS en todo: nunca hacer CREATE OR REPLACE del stream acá,
# porque se perdería el registro de qué cargas ya se procesaron.
CREAR_OBJETOS = [
    """
    CREATE TABLE IF NOT EXISTS raw_dolar (
        payload    VARIANT,
        fuente     STRING,
        cargado_en TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dolar_cotizaciones (
        casa          STRING,
        nombre        STRING,
        compra        NUMBER(12,2),
        venta         NUMBER(12,2),
        actualizado   TIMESTAMP_TZ,
        primera_carga TIMESTAMP_LTZ,
        ultima_carga  TIMESTAMP_LTZ
    )
    """,
    """
    CREATE STREAM IF NOT EXISTS raw_dolar_stream ON TABLE raw_dolar
        APPEND_ONLY = TRUE
        SHOW_INITIAL_ROWS = TRUE
    """,
]

# El mismo MERGE del día 10
MERGE_SQL = """
MERGE INTO dolar_cotizaciones t
USING (
    WITH filas AS (
        SELECT f.value:casa::STRING                     AS casa,
               f.value:nombre::STRING                   AS nombre,
               f.value:compra::NUMBER(12,2)             AS compra,
               f.value:venta::NUMBER(12,2)              AS venta,
               f.value:fechaActualizacion::TIMESTAMP_TZ AS actualizado,
               s.cargado_en
        FROM raw_dolar_stream s,
             LATERAL FLATTEN(input => s.payload) f
    )
    SELECT casa, nombre, compra, venta, actualizado,
           MIN(cargado_en) OVER (PARTITION BY casa, actualizado) AS primera_carga,
           MAX(cargado_en) OVER (PARTITION BY casa, actualizado) AS ultima_carga
    FROM filas
    QUALIFY ROW_NUMBER() OVER (PARTITION BY casa, actualizado ORDER BY cargado_en DESC) = 1
) n
ON t.casa = n.casa AND t.actualizado = n.actualizado
WHEN MATCHED THEN UPDATE SET
    t.ultima_carga = GREATEST(t.ultima_carga, n.ultima_carga)
WHEN NOT MATCHED THEN INSERT
    (casa, nombre, compra, venta, actualizado, primera_carga, ultima_carga)
    VALUES (n.casa, n.nombre, n.compra, n.venta, n.actualizado, n.primera_carga, n.ultima_carga)
"""

# Controles de calidad: cada consulta busca datos MALOS; si devuelve filas, falla.
# (mismo patrón que los tests de dbt)
CASAS_ESPERADAS = ("oficial", "blue", "bolsa", "contadoconliqui", "mayorista", "cripto", "tarjeta")
CONTROLES = {
    "nulos en columnas obligatorias": """
        SELECT * FROM dolar_cotizaciones
        WHERE casa IS NULL OR actualizado IS NULL OR compra IS NULL OR venta IS NULL
    """,
    "precios cero o negativos": """
        SELECT * FROM dolar_cotizaciones WHERE compra <= 0 OR venta <= 0
    """,
    "compra mayor que venta": """
        SELECT * FROM dolar_cotizaciones WHERE compra > venta
    """,
    "casas inesperadas": f"""
        SELECT DISTINCT casa FROM dolar_cotizaciones
        WHERE casa NOT IN {CASAS_ESPERADAS}
    """,
    "saltos de más del 10 %": """
        SELECT casa, actualizado, venta,
               LAG(venta) OVER (PARTITION BY casa ORDER BY actualizado) AS venta_anterior,
               ROUND(100 * (venta / venta_anterior - 1), 2) AS variacion_pct
        FROM dolar_cotizaciones
        QUALIFY ABS(variacion_pct) > 10
    """,
}


@dag(
    dag_id="dolar_a_snowflake",
    # Lunes a viernes a las 11, 14 y 17 hs de Buenos Aires (durante el mercado),
    # para ver cómo se mueve el dólar en el día. ~2-3 créditos por mes.
    schedule="0 11,14,17 * * 1-5",
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Argentina/Buenos_Aires"),
    catchup=False,  # no recuperar las corridas "perdidas" desde start_date
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    tags=["snowflake", "practica"],
)
def dolar_a_snowflake():
    crear_objetos = SQLExecuteQueryOperator(
        task_id="crear_objetos",
        conn_id=CONN_ID,
        sql=CREAR_OBJETOS,
    )

    @task
    def extraer() -> list:
        respuesta = requests.get(URL, timeout=30)
        respuesta.raise_for_status()
        datos = respuesta.json()
        print(f"La API devolvió {len(datos)} cotizaciones")
        return datos  # viaja a la próxima tarea por XCom (es chico)

    @task
    def cargar(datos: list) -> None:
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        hook.run(
            "INSERT INTO raw_dolar (payload, fuente) "
            "SELECT PARSE_JSON(%(payload)s), %(fuente)s",
            parameters={"payload": json.dumps(datos), "fuente": URL},
        )

    @task
    def validar_raw() -> None:
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        filas = hook.get_first(
            "SELECT ARRAY_SIZE(payload) FROM raw_dolar ORDER BY cargado_en DESC LIMIT 1"
        )[0]
        if not filas:
            raise ValueError("La última carga vino vacía")
        print(f"Última carga OK: {filas} cotizaciones")

    # Si el stream está vacío, saltea transformar y validar_limpia (quedan "skipped").
    @task.short_circuit
    def hay_novedades() -> bool:
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        hay = hook.get_first("SELECT SYSTEM$STREAM_HAS_DATA('RAW_DOLAR_STREAM')")[0]
        print(f"¿Hay cargas sin procesar en el stream? {hay}")
        return bool(hay)

    transformar = SQLExecuteQueryOperator(
        task_id="transformar",
        conn_id=CONN_ID,
        sql=MERGE_SQL,
    )

    @task
    def validar_limpia() -> None:
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        duplicados = hook.get_first(
            """
            SELECT COUNT(*) FROM (
                SELECT casa, actualizado FROM dolar_cotizaciones
                GROUP BY casa, actualizado HAVING COUNT(*) > 1
            )
            """
        )[0]
        if duplicados:
            raise ValueError(f"Hay {duplicados} claves duplicadas en DOLAR_COTIZACIONES")

        pendientes = hook.get_first("SELECT COUNT(*) FROM raw_dolar_stream")[0]
        if pendientes:
            raise ValueError(f"El stream quedó con {pendientes} cargas sin procesar")

        total, casas = hook.get_first(
            "SELECT COUNT(*), COUNT(DISTINCT casa) FROM dolar_cotizaciones"
        )
        print(f"Tabla limpia OK: {total} precios de {casas} casas, sin duplicados")

    @task
    def controles_calidad() -> None:
        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        fallidos = []
        for nombre, sql in CONTROLES.items():
            filas = hook.get_records(sql)
            estado = "OK" if not filas else f"FALLA ({len(filas)} filas)"
            print(f"[{estado}] {nombre}")
            if filas:
                print(f"    ejemplo: {filas[0]}")
                fallidos.append(nombre)
        if fallidos:
            raise ValueError(f"Fallaron {len(fallidos)} controles: {', '.join(fallidos)}")

    (
        crear_objetos
        >> cargar(extraer())
        >> validar_raw()
        >> hay_novedades()
        >> transformar
        >> validar_limpia()
        >> controles_calidad()
    )


dolar_a_snowflake()
