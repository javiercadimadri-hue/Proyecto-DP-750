# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Calidad y MERGE a silver
# MAGIC
# MAGIC Para el lote indicado:
# MAGIC
# MAGIC 1. **Clientes:** limpieza (email, fecha), una fila por `cliente_id` y `MERGE INTO silver.clientes`.
# MAGIC 2. **Pedidos:** limpieza del ruido de formato y reglas de calidad R1-R5.
# MAGIC    * Válidos → `MERGE INTO silver.pedidos` por `pedido_id` (inserta nuevos, actualiza cambios de estado).
# MAGIC    * Rechazados → `silver.pedidos_quarantine` con `motivo_rechazo`.
# MAGIC
# MAGIC | Regla | Motivo |
# MAGIC |---|---|
# MAGIC | R1 `pedido_id` y `cliente_id` obligatorios | `ID_NULO` |
# MAGIC | R2 importe numérico y > 0 | `IMPORTE_INVALIDO` |
# MAGIC | R3 fecha válida y no posterior a `load_date` | `FECHA_INVALIDA` |
# MAGIC | R4 estado en {pendiente, enviado, entregado, devuelto, cancelado} | `ESTADO_INVALIDO` |
# MAGIC | R5 sin duplicados por `pedido_id` en el lote | `DUPLICADO` |

# COMMAND ----------

dbutils.widgets.text("catalogo", "runcycle_dp750", "Catálogo")
dbutils.widgets.text("batch_id", "lote_1", "Lote (batch_id)")
dbutils.widgets.text("load_date", "2026-11-20", "Fecha de carga (AAAA-MM-DD)")

catalogo = dbutils.widgets.get("catalogo")
batch_id = dbutils.widgets.get("batch_id")
load_date = dbutils.widgets.get("load_date")

# COMMAND ----------

import os
import sys

ruta_src = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if ruta_src not in sys.path:
    sys.path.insert(0, ruta_src)

from runcycle.calidad import (
    evaluar_reglas,
    normalizar_pedidos,
    preparar_cuarentena,
    preparar_silver,
    separar_validos_rechazados,
)
from runcycle.config import Tablas
from runcycle.delta_utils import merge_por_clave, reemplazar_lote
from runcycle.transformaciones import limpiar_clientes

tablas = Tablas(catalogo)

# COMMAND ----------

# MAGIC %md ## Clientes

# COMMAND ----------

clientes_bronze = spark.table(tablas.clientes_raw).filter(f"batch_id = '{batch_id}'")
clientes_silver = limpiar_clientes(clientes_bronze)

metricas_clientes = merge_por_clave(
    clientes_silver, tablas.clientes, clave="cliente_id",
    columnas_cambio=["nombre", "email", "ciudad", "fecha_alta"],
)
print(f"{tablas.clientes}: {metricas_clientes}")

# COMMAND ----------

# MAGIC %md ## Pedidos: reglas de calidad

# COMMAND ----------

pedidos_bronze = spark.table(tablas.pedidos_raw).filter(f"batch_id = '{batch_id}'")
evaluados = evaluar_reglas(normalizar_pedidos(pedidos_bronze), load_date)
validos, rechazados = separar_validos_rechazados(evaluados)

n_bronze, n_validos, n_rechazados = pedidos_bronze.count(), validos.count(), rechazados.count()
print(f"bronze={n_bronze}  válidos={n_validos}  rechazados={n_rechazados}")
assert n_bronze == n_validos + n_rechazados, "Se han perdido filas al separar válidos y rechazados"

# COMMAND ----------

# Rechazos por motivo (captura para el informe).
display(rechazados.groupBy("motivo_rechazo").count().orderBy("count", ascending=False))

# COMMAND ----------

# MAGIC %md ## Cuarentena y MERGE INTO silver.pedidos

# COMMAND ----------

reemplazar_lote(preparar_cuarentena(rechazados), tablas.pedidos_quarantine, batch_id)

metricas_pedidos = merge_por_clave(
    preparar_silver(validos), tablas.pedidos, clave="pedido_id",
    columnas_cambio=["cliente_id", "fecha_pedido", "producto", "categoria", "talla", "cantidad", "importe", "estado"],
)
print(f"{tablas.pedidos}: {metricas_pedidos}")

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {tablas.pedidos}").select("version", "timestamp", "operation", "operationMetrics"))
