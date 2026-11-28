"""
Configuración común de pytest.

Las pruebas usan una SparkSession local (pyspark), sin Databricks ni Delta:
validan la lógica de src/ (limpieza, reglas de calidad y agregados), que es
independiente de dónde se guarden las tablas.
"""

import os
import sys

import pytest

# Hace importable el paquete src/runcycle.
RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(RAIZ, "src"))


@pytest.fixture(scope="session")
def spark():
    # Spark lanza procesos Python aparte para ejecutar el código de las filas.
    # Si no se le indica cuál, usa el "python" del PATH; en Windows suele ser
    # otro intérprete (o el alias de Microsoft Store) en lugar del del entorno
    # virtual, y cada collect() falla con Py4JJavaError. Se fija el mismo
    # intérprete que ejecuta pytest (se sobrescribe aunque ya esté definido en
    # el sistema, para que siempre sea el del entorno virtual).
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    from pyspark.sql import SparkSession

    sesion = (
        SparkSession.builder.master("local[1]")
        .appName("runcycle-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Igual que en Databricks serverless: con ANSI activo un cast erróneo
        # fallaría, así que las pruebas comprueban que usamos try_cast.
        .config("spark.sql.ansi.enabled", "true")
        # Si el proceso Python de Spark se cae, muestra su traza de Python en
        # el error en lugar de solo "Python worker exited unexpectedly".
        .config("spark.python.worker.faulthandler.enabled", "true")
        .getOrCreate()
    )
    yield sesion
    sesion.stop()


def pedido(**cambios):
    """Pedido válido de ejemplo (todo texto, como llega a bronze) con cambios opcionales."""
    base = {
        "pedido_id": "P000001", "cliente_id": "C0001", "fecha_pedido": "2026-11-10",
        "producto": "Zapatilla Trail Pro", "categoria": "zapatillas", "talla": "42",
        "cantidad": "1", "importe": "119.90", "estado": "entregado",
    }
    base.update(cambios)
    return base


@pytest.fixture
def crear_lote(spark):
    """Crea un DataFrame de bronze (con _fila y metadatos) a partir de dicts."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    def _crear(filas, batch_id="lote_test", load_date="2026-11-20"):
        columnas = list(filas[0].keys())
        esquema = StructType(
            [StructField(c, StringType(), True) for c in columnas] + [StructField("_fila", LongType(), False)]
        )
        datos = [tuple(f[c] for c in columnas) + (i + 1,) for i, f in enumerate(filas)]
        df = spark.createDataFrame(datos, schema=esquema)
        return (
            df.withColumn("batch_id", F.lit(batch_id))
            .withColumn("load_date", F.to_date(F.lit(load_date)))
            .withColumn("source_file", F.lit("test.csv"))
        )

    return _crear
