# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Verificación del lote
# MAGIC
# MAGIC Última tarea del job. Si alguna comprobación falla lanza un error y el job queda en **Failed**:
# MAGIC
# MAGIC 1. Recuento: filas del lote en bronze = válidos + filas en cuarentena, y todos los válidos están en `silver.pedidos`.
# MAGIC 2. Sin duplicados de `pedido_id` en `silver.pedidos`.
# MAGIC 3. Las filas en cuarentena coinciden con los rechazos esperados del `resumen.json` del generador.
# MAGIC 4. Gold no está vacío.
# MAGIC
# MAGIC Además muestra `DESCRIBE HISTORY` de `silver.pedidos` para ver cada carga como una versión Delta.

# COMMAND ----------

dbutils.widgets.text("catalogo", "runcycle_dp750", "Catálogo")
dbutils.widgets.text("batch_id", "lote_1", "Lote (batch_id)")
dbutils.widgets.text("load_date", "2026-11-20", "Fecha de carga (AAAA-MM-DD)")
catalogo = dbutils.widgets.get("catalogo")
batch_id = dbutils.widgets.get("batch_id")
load_date = dbutils.widgets.get("load_date")

# COMMAND ----------

import json
import os
import sys

ruta_src = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if ruta_src not in sys.path:
    sys.path.insert(0, ruta_src)

from runcycle.calidad import evaluar_reglas, normalizar_pedidos, separar_validos_rechazados
from runcycle.config import Tablas, ruta_lote

tablas = Tablas(catalogo)

# COMMAND ----------

# Se recalculan los válidos del lote con las mismas reglas de src/ y se
# comprueba que todos están en silver y que el resto está en cuarentena.
bronze_lote = spark.table(tablas.pedidos_raw).filter(f"batch_id = '{batch_id}'")
validos, _ = separar_validos_rechazados(evaluar_reglas(normalizar_pedidos(bronze_lote), load_date))

n_bronze = bronze_lote.count()
n_validos_lote = validos.count()
n_cuarentena = spark.table(tablas.pedidos_quarantine).filter(f"batch_id = '{batch_id}'").count()
validos_fuera_de_silver = validos.join(spark.table(tablas.pedidos), "pedido_id", "left_anti").count()
duplicados = spark.sql(f"""
    SELECT COUNT(*) AS n FROM (
        SELECT pedido_id FROM {tablas.pedidos} GROUP BY pedido_id HAVING COUNT(*) > 1
    )
""").first()["n"]

esperados = None
ruta_resumen = ruta_lote(catalogo, batch_id, "resumen.json")
if os.path.exists(ruta_resumen):
    with open(ruta_resumen, encoding="utf-8") as f:
        esperados = json.load(f)["rechazos_esperados"]

comprobaciones = {
    "bronze = válidos + cuarentena": n_bronze == n_validos_lote + n_cuarentena and n_bronze > 0,
    "todos los válidos están en silver": validos_fuera_de_silver == 0,
    "sin duplicados en silver.pedidos": duplicados == 0,
    "cuarentena = rechazos esperados": esperados is None or n_cuarentena == esperados,
    "gold no vacío": spark.table(tablas.ventas_diarias_categoria).count() > 0,
}

print(f"Lote {batch_id}: bronze={n_bronze}, válidos={n_validos_lote}, cuarentena={n_cuarentena}, "
      f"rechazos esperados={esperados}, duplicados en silver={duplicados}")
for nombre, ok in comprobaciones.items():
    print(f"[{'OK' if ok else 'FALLO'}] {nombre}")

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {tablas.pedidos}").select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

fallos = [n for n, ok in comprobaciones.items() if not ok]
if fallos:
    raise AssertionError(f"Verificación del {batch_id} fallida: {fallos}")
print("Verificación correcta")
