"""Carga NB_Utils desde la carpeta que sincroniza la integración Git de Fabric."""
import importlib.util
from pathlib import Path

import pytest

NB_UTILS = Path(__file__).resolve().parents[1] / "fabric" / "datos" / "NB_Utils.Notebook" / "notebook-content.py"


@pytest.fixture(scope="session")
def nb_utils():
    """Importa el notebook como un módulo de Python.

    NB_Utils puede tener funciones de Spark (que reciben y devuelven DataFrames). Lo único que no debe tener es
    código que se ejecute al cargarse, como leer tablas o usar notebookutils fuera de una función.
    """
    if not NB_UTILS.exists():
        pytest.skip("NB_Utils todavía no está en el repositorio (créalo en WS_Datos_DEV y confirma el cambio a Git)")
    spec = importlib.util.spec_from_file_location("nb_utils", NB_UTILS)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


@pytest.fixture(scope="session")
def spark():
    """Sesión de Spark local para probar las funciones que trabajan con DataFrames."""
    from pyspark.sql import SparkSession

    sesion = (SparkSession.builder.master("local[1]").appName("pruebas_nb_utils")
              .config("spark.ui.enabled", "false").getOrCreate())
    yield sesion
    sesion.stop()
