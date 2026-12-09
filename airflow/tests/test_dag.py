"""Tests de integridad del DAG: se corren con `pytest` antes de subir cambios.

No se conectan a Snowflake: solo revisan que el DAG cargue y esté bien armado.
"""
from pathlib import Path

import pytest
from airflow.models import DagBag

CARPETA_DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(CARPETA_DAGS))


def test_sin_errores_de_importacion(dagbag):
    assert dagbag.import_errors == {}, f"Errores al importar: {dagbag.import_errors}"


def test_dag_existe(dagbag):
    assert "dolar_a_snowflake" in dagbag.dags


def test_tareas_esperadas(dagbag):
    dag = dagbag.dags["dolar_a_snowflake"]
    assert set(dag.task_ids) == {
        "crear_objetos", "extraer", "cargar", "validar_raw",
        "hay_novedades", "transformar", "validar_limpia", "controles_calidad",
    }


def test_orden_de_tareas(dagbag):
    dag = dagbag.dags["dolar_a_snowflake"]
    cadena = ["cargar", "validar_raw", "hay_novedades", "transformar",
              "validar_limpia", "controles_calidad"]
    for anterior, siguiente in zip(cadena, cadena[1:]):
        assert siguiente in dag.get_task(anterior).downstream_task_ids, (
            f"{siguiente} debería correr después de {anterior}"
        )
    assert "cargar" in dag.get_task("extraer").downstream_task_ids
    assert "cargar" in dag.get_task("crear_objetos").downstream_task_ids


def test_configuracion_basica(dagbag):
    dag = dagbag.dags["dolar_a_snowflake"]
    assert dag.catchup is False
    assert dag.default_args.get("retries", 0) >= 1
    assert "snowflake" in dag.tags
