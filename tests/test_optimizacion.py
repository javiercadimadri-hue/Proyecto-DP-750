"""Pruebas del estudio de rendimiento (src/runcycle/optimizacion.py)."""

from decimal import Decimal

from pyspark.sql import Row

from runcycle.optimizacion import (
    filas_al_join,
    ingresos_cliente_antes,
    ingresos_cliente_despues,
    mismos_resultados,
)


def _datos(spark):
    pedidos = spark.createDataFrame([
        Row(pedido_id="P1", cliente_id="C1", estado="entregado", importe=Decimal("10.00")),
        Row(pedido_id="P2", cliente_id="C1", estado="enviado", importe=Decimal("20.00")),
        Row(pedido_id="P3", cliente_id="C1", estado="devuelto", importe=Decimal("99.00")),
        Row(pedido_id="P4", cliente_id="C2", estado="pendiente", importe=Decimal("5.50")),
        Row(pedido_id="P5", cliente_id="C3", estado="entregado", importe=Decimal("7.00")),
    ])
    clientes = spark.createDataFrame([
        Row(cliente_id="C1", nombre="Lucía", email="l@example.com", ciudad="Madrid"),
        Row(cliente_id="C2", nombre="Pablo", email="p@example.com", ciudad="Bilbao"),
    ])
    return pedidos, clientes


def test_antes_y_despues_dan_el_mismo_resultado(spark):
    pedidos, clientes = _datos(spark)
    assert mismos_resultados(ingresos_cliente_antes(pedidos, clientes), ingresos_cliente_despues(pedidos, clientes))


def test_despues_reduce_las_filas_que_entran_al_join(spark):
    pedidos, _ = _datos(spark)
    assert filas_al_join(pedidos) == {"antes": 4, "despues": 3}
