# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Agregados de negocio en gold
# MAGIC
# MAGIC Recalcula las tablas de gold a partir de silver (sobrescritura completa: con este volumen es lo más simple y siempre coherente):
# MAGIC
# MAGIC * `gold.ventas_diarias_categoria`: pedidos, unidades e ingresos por día y categoría (sin cancelados ni devueltos).
# MAGIC * `gold.devoluciones_producto`: entregados, devueltos y tasa de devolución por producto.
# MAGIC * `gold.ingresos_cliente`: pedidos, ingresos totales y ticket medio por cliente.

# COMMAND ----------

dbutils.widgets.text("catalogo", "runcycle_dp750", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

# COMMAND ----------

import os
import sys

ruta_src = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if ruta_src not in sys.path:
    sys.path.insert(0, ruta_src)

from runcycle.config import Tablas
from runcycle.delta_utils import sobrescribir
from runcycle.transformaciones import devoluciones_producto, ingresos_cliente, ventas_diarias_categoria

tablas = Tablas(catalogo)

# COMMAND ----------

pedidos = spark.table(tablas.pedidos)
clientes = spark.table(tablas.clientes)

sobrescribir(ventas_diarias_categoria(pedidos), tablas.ventas_diarias_categoria)
sobrescribir(devoluciones_producto(pedidos), tablas.devoluciones_producto)
sobrescribir(ingresos_cliente(pedidos, clientes), tablas.ingresos_cliente)

for t in (tablas.ventas_diarias_categoria, tablas.devoluciones_producto, tablas.ingresos_cliente):
    print(f"{t}: {spark.table(t).count()} filas")

# COMMAND ----------

display(spark.table(tablas.ventas_diarias_categoria).orderBy("fecha", ascending=False).limit(20))

# COMMAND ----------

display(spark.table(tablas.devoluciones_producto))

# COMMAND ----------

display(spark.table(tablas.ingresos_cliente).limit(20))
