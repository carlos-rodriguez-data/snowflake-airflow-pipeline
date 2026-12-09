"""Lee las cotizaciones del dólar de dolarapi.com y las guarda crudas en Snowflake.

Patrón "raw": la respuesta de la API se guarda tal cual en una columna VARIANT,
con la fecha de carga y la fuente. La limpieza se hace después, en SQL.
"""
import json

import requests

from conexion import get_connection

URL = "https://dolarapi.com/v1/dolares"

# 1) Extraer: pedir los datos a la API
respuesta = requests.get(URL, timeout=30)
respuesta.raise_for_status()  # si la API falla, cortamos acá
datos = respuesta.json()
print(f"La API devolvió {len(datos)} cotizaciones")

# 2) Cargar: guardar el JSON crudo en Snowflake
conn = get_connection()
try:
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_dolar (
            payload    VARIANT,
            fuente     STRING,
            cargado_en TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
        )
        """
    )
    # PARSE_JSON convierte el texto en VARIANT. Los %s son parámetros:
    # el conector los escapa, así no armamos SQL concatenando strings.
    cur.execute(
        "INSERT INTO raw_dolar (payload, fuente) SELECT PARSE_JSON(%s), %s",
        (json.dumps(datos), URL),
    )
    cur.execute("SELECT COUNT(*) FROM raw_dolar")
    print(f"Cargas acumuladas en RAW_DOLAR: {cur.fetchone()[0]}")
finally:
    conn.close()
