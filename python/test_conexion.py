"""Prueba la conexión a Snowflake con key-pair, leyendo la configuración del .env."""
import os

import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

conn = snowflake.connector.connect(
    account=os.environ["SNOWFLAKE_ACCOUNT"],
    user=os.environ["SNOWFLAKE_USER"],
    private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"],
    role=os.environ["SNOWFLAKE_ROLE"],
    warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
    database=os.environ["SNOWFLAKE_DATABASE"],
    schema=os.environ["SNOWFLAKE_SCHEMA"],
)

try:
    cur = conn.cursor()
    cur.execute(
        "SELECT CURRENT_VERSION(), CURRENT_USER(), CURRENT_ROLE(), "
        "CURRENT_WAREHOUSE(), CURRENT_DATABASE(), CURRENT_SCHEMA()"
    )
    version, user, role, wh, db, schema = cur.fetchone()
    print(f"Conectado a Snowflake {version}")
    print(f"Usuario: {user} | Rol: {role} | Warehouse: {wh} | {db}.{schema}")

    cur.execute("SELECT COUNT(*) FROM clientes")
    print(f"Filas en CLIENTES: {cur.fetchone()[0]}")
finally:
    conn.close()
