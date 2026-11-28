"""
Pruebas del generador de datos y prueba de integración generador + reglas.

La última prueba genera los lotes completos, les aplica las reglas de calidad
y comprueba que el número de rechazos coincide con el `resumen.json` que
escribe el generador. Es la misma comprobación que hace el notebook
04_validacion en Databricks.
"""

import csv
import json
import os

import pytest
from pyspark.sql import functions as F

from runcycle import generador_datos
from runcycle.calidad import evaluar_reglas, normalizar_pedidos


@pytest.fixture(scope="module")
def lotes(tmp_path_factory):
    salida = tmp_path_factory.mktemp("lotes")
    generador_datos.generar(str(salida), semilla=750)
    return salida


def test_genera_los_ficheros_de_cada_lote(lotes):
    for lote in ("lote_1", "lote_2"):
        for fichero in ("clientes.csv", "pedidos.csv", "resumen.json"):
            assert os.path.isfile(os.path.join(lotes, lote, fichero))


def test_es_reproducible(lotes, tmp_path):
    generador_datos.generar(str(tmp_path), semilla=750)
    for lote in ("lote_1", "lote_2"):
        with open(os.path.join(lotes, lote, "pedidos.csv"), encoding="utf-8") as a, \
                open(os.path.join(tmp_path, lote, "pedidos.csv"), encoding="utf-8") as b:
            assert a.read() == b.read()


def test_columnas_de_pedidos(lotes):
    with open(os.path.join(lotes, "lote_1", "pedidos.csv"), encoding="utf-8") as f:
        assert next(csv.reader(f)) == generador_datos.COLUMNAS_PEDIDOS


@pytest.mark.parametrize("lote", ["lote_1", "lote_2"])
def test_rechazos_coinciden_con_resumen(spark, lotes, lote):
    with open(os.path.join(lotes, lote, "resumen.json"), encoding="utf-8") as f:
        resumen = json.load(f)

    df = (
        spark.read.option("header", True).csv(os.path.join(str(lotes), lote, "pedidos.csv"))
        .withColumn("_fila", F.monotonically_increasing_id())
    )
    evaluado = evaluar_reglas(normalizar_pedidos(df), resumen["load_date"])

    assert evaluado.count() == resumen["filas_pedidos"]
    assert evaluado.filter(F.col("motivo_rechazo") != "").count() == resumen["rechazos_esperados"]
