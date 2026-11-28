"""
Estudio de rendimiento de gold.ingresos_cliente (antes y después).

Operación estudiada: ingresos por cliente, que une silver.pedidos con
silver.clientes y agrega por cliente.

* ANTES: une primero las dos tablas completas (todas las columnas) y agrega
  después. Al join llegan todas las filas de pedidos que son venta.
* DESPUÉS: la versión que usa el pipeline (transformaciones.ingresos_cliente).
  Agrega antes por cliente_id y solo lee las columnas necesarias, así que al
  join llega una fila por cliente.

Las dos devuelven exactamente el mismo resultado. Todo es de solo lectura.
"""

import statistics
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from runcycle.config import ESTADOS_NO_VENTA
from runcycle.transformaciones import ingresos_cliente


def ingresos_cliente_antes(pedidos: DataFrame, clientes: DataFrame) -> DataFrame:
    """Versión original: join de las tablas completas y agregación después."""
    return (
        pedidos.alias("p")
        .join(clientes.alias("c"), F.col("p.cliente_id") == F.col("c.cliente_id"), "left")
        .filter(~F.col("p.estado").isin(*ESTADOS_NO_VENTA))
        .groupBy(F.col("p.cliente_id").alias("cliente_id"), F.col("c.nombre").alias("nombre"),
                 F.col("c.ciudad").alias("ciudad"))
        .agg(
            F.count("*").alias("num_pedidos"),
            F.sum("p.importe").cast("decimal(14,2)").alias("ingresos_totales"),
        )
        .withColumn("ticket_medio", (F.col("ingresos_totales") / F.col("num_pedidos")).cast("decimal(10,2)"))
        .select("cliente_id", "nombre", "ciudad", "num_pedidos", "ingresos_totales", "ticket_medio")
        .orderBy(F.col("ingresos_totales").desc())
    )


def ingresos_cliente_despues(pedidos: DataFrame, clientes: DataFrame) -> DataFrame:
    """Versión revisada: la misma función que usa el pipeline."""
    return ingresos_cliente(pedidos, clientes)


def filas_al_join(pedidos: DataFrame) -> dict:
    """Filas de pedidos que entran al join en cada versión."""
    ventas = pedidos.filter(~F.col("estado").isin(*ESTADOS_NO_VENTA))
    return {
        "antes": ventas.count(),
        "despues": ventas.select("cliente_id").distinct().count(),
    }


def mismos_resultados(a: DataFrame, b: DataFrame) -> bool:
    """True si los dos DataFrames tienen exactamente las mismas filas (en cualquier orden)."""
    def filas(df):
        return sorted(tuple(str(v) for v in r) for r in df.collect())
    return a.columns == b.columns and filas(a) == filas(b)


def medir(construir, repeticiones: int = 5) -> dict:
    """
    Ejecuta `construir()` (que devuelve un DataFrame) varias veces y mide el
    tiempo de traer el resultado completo. La primera ejecución calienta la
    caché y no se cuenta.
    """
    construir().collect()
    tiempos = []
    for _ in range(repeticiones):
        inicio = time.perf_counter()
        construir().collect()
        tiempos.append(time.perf_counter() - inicio)
    return {
        "mediana_s": round(statistics.median(tiempos), 3),
        "min_s": round(min(tiempos), 3),
        "max_s": round(max(tiempos), 3),
    }
