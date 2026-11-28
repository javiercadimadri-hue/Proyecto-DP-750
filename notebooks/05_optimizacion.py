# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Estudio de rendimiento de gold.ingresos_cliente
# MAGIC
# MAGIC Compara dos formas de calcular los ingresos por cliente sobre las tablas de silver:
# MAGIC
# MAGIC * **Antes:** une `silver.pedidos` y `silver.clientes` completas y agrega después.
# MAGIC * **Después:** agrega primero por `cliente_id`, con solo las columnas necesarias, y une el resultado con `clientes`. Es la versión que usa el pipeline.
# MAGIC
# MAGIC Registra el tamaño de los datos, el plan de ejecución, las filas que entran al join y el tiempo de cada versión. Solo lee; no modifica ninguna tabla.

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
from runcycle.optimizacion import (
    filas_al_join,
    ingresos_cliente_antes,
    ingresos_cliente_despues,
    medir,
    mismos_resultados,
)

tablas = Tablas(catalogo)
pedidos = spark.table(tablas.pedidos)
clientes = spark.table(tablas.clientes)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Datos de partida

# COMMAND ----------

for t in (tablas.pedidos, tablas.clientes):
    d = spark.sql(f"DESCRIBE DETAIL {t}").select("numFiles", "sizeInBytes").first()
    print(f"{t}: {spark.table(t).count()} filas, {len(spark.table(t).columns)} columnas, "
          f"{d['numFiles']} ficheros, {d['sizeInBytes']} bytes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Planes de ejecución

# COMMAND ----------

print("ANTES")
ingresos_cliente_antes(pedidos, clientes).explain(mode="formatted")

# COMMAND ----------

print("DESPUÉS")
ingresos_cliente_despues(pedidos, clientes).explain(mode="formatted")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Comparación

# COMMAND ----------

iguales = mismos_resultados(ingresos_cliente_antes(pedidos, clientes), ingresos_cliente_despues(pedidos, clientes))
filas = filas_al_join(pedidos)
t_antes = medir(lambda: ingresos_cliente_antes(pedidos, clientes))
t_despues = medir(lambda: ingresos_cliente_despues(pedidos, clientes))

print(f"Mismo resultado: {iguales}")
print(f"{'':10}{'filas al join':>15}{'mediana (s)':>14}{'mín (s)':>10}{'máx (s)':>10}")
print(f"{'ANTES':10}{filas['antes']:>15}{t_antes['mediana_s']:>14}{t_antes['min_s']:>10}{t_antes['max_s']:>10}")
print(f"{'DESPUÉS':10}{filas['despues']:>15}{t_despues['mediana_s']:>14}{t_despues['min_s']:>10}{t_despues['max_s']:>10}")
