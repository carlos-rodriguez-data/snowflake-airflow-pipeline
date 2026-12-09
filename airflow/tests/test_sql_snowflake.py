"""Tests de integración: validan el SQL del DAG contra Snowflake SIN ejecutarlo.

Usan EXPLAIN: Snowflake compila la consulta (revisa sintaxis, que existan las
tablas, el stream y las columnas) y devuelve el plan, pero no lee ni escribe datos.
Necesitan la conexión de Airflow `snowflake_default`, así que se corren aparte:

    pytest -v -m integracion airflow/tests
"""
import importlib.util
import os
from pathlib import Path

import pytest
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

ARCHIVO_DAG = Path(__file__).resolve().parents[1] / "dags" / "dolar_a_snowflake.py"


def cargar_modulo_dag():
    spec = importlib.util.spec_from_file_location("dolar_a_snowflake", ARCHIVO_DAG)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


DAG = cargar_modulo_dag()

pytestmark = pytest.mark.integracion


@pytest.fixture(scope="module")
def hook():
    # En Airflow 3, fuera de una tarea el hook no lee las conexiones de la base de
    # Airflow. La copiamos a una variable de entorno AIRFLOW_CONN_..., que sí lee.
    from airflow.models.connection import Connection
    from airflow.utils.session import create_session

    with create_session() as session:
        conn = session.query(Connection).filter_by(conn_id=DAG.CONN_ID).one()
        os.environ[f"AIRFLOW_CONN_{DAG.CONN_ID.upper()}"] = conn.as_json()
    return SnowflakeHook(snowflake_conn_id=DAG.CONN_ID)


def explain(hook, sql):
    # Si algo no existe o está mal escrito, Snowflake tira error acá
    return hook.get_records("EXPLAIN " + sql)


def test_existen_los_objetos(hook):
    tablas = {fila[1] for fila in hook.get_records("SHOW TABLES IN SCHEMA PRACTICA.DEMO")}
    assert {"RAW_DOLAR", "DOLAR_COTIZACIONES"} <= tablas
    streams = {fila[1] for fila in hook.get_records("SHOW STREAMS IN SCHEMA PRACTICA.DEMO")}
    assert "RAW_DOLAR_STREAM" in streams


def test_merge_compila(hook):
    assert explain(hook, DAG.MERGE_SQL)


@pytest.mark.parametrize("nombre", list(DAG.CONTROLES))
def test_controles_compilan(hook, nombre):
    assert explain(hook, DAG.CONTROLES[nombre])


def test_insert_de_carga_compila(hook):
    assert explain(
        hook,
        "INSERT INTO raw_dolar (payload, fuente) SELECT PARSE_JSON('[]'), 'test'",
    )
