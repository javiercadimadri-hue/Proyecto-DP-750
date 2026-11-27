# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Generar datos sintéticos de RunCycle Store
# MAGIC
# MAGIC Genera los dos lotes de CSV (`lote_1` inicial y `lote_2` incremental) y los deja en el volumen de Unity Catalog:
# MAGIC
# MAGIC ```
# MAGIC /Volumes/<catalogo>/<esquema>/<volumen>/lote_1/{clientes.csv, pedidos.csv, resumen.json}
# MAGIC /Volumes/<catalogo>/<esquema>/<volumen>/lote_2/{clientes.csv, pedidos.csv, resumen.json}
# MAGIC ```
# MAGIC
# MAGIC **Requisitos:** haber ejecutado antes `sql/01_catalogo_y_tablas.sql`.
# MAGIC **Cómputo:** serverless.
# MAGIC
# MAGIC La lógica está en `src/runcycle/generador_datos.py`; este notebook solo lee los parámetros y la llama.
# MAGIC Con la misma semilla se generan siempre los mismos datos, así que se puede relanzar sin miedo: sobrescribe los ficheros con el mismo contenido.

# COMMAND ----------

# Parámetros (widgets). Nada de rutas ni nombres escritos a mano en el código.
dbutils.widgets.text("catalogo", "runcycle_dp750", "Catálogo")
dbutils.widgets.text("esquema", "bronze", "Esquema del volumen")
dbutils.widgets.text("volumen", "landing", "Volumen")
dbutils.widgets.text("semilla", "750", "Semilla aleatoria")

catalogo = dbutils.widgets.get("catalogo")
esquema = dbutils.widgets.get("esquema")
volumen = dbutils.widgets.get("volumen")
semilla = int(dbutils.widgets.get("semilla"))

ruta_volumen = f"/Volumes/{catalogo}/{esquema}/{volumen}"
print(f"Destino: {ruta_volumen}")

# COMMAND ----------

# Hace importable la carpeta src/ del repositorio (este notebook vive en notebooks/).
import os
import sys

ruta_src = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if ruta_src not in sys.path:
    sys.path.append(ruta_src)

from runcycle.generador_datos import generar

# COMMAND ----------

# Genera y escribe los dos lotes en el volumen.
resumen_1, resumen_2 = generar(ruta_volumen, semilla)

for r in (resumen_1, resumen_2):
    print(f"{r['batch_id']}: {r['filas_clientes']} clientes, {r['filas_pedidos']} pedidos, "
          f"{r['rechazos_esperados']} rechazos esperados")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Comprobación
# MAGIC Lista los ficheros del volumen y muestra unas filas de cada CSV (captura para el informe).

# COMMAND ----------

for lote in ("lote_1", "lote_2"):
    display(dbutils.fs.ls(f"{ruta_volumen}/{lote}/"))

# COMMAND ----------

# Se lee todo como texto, igual que hará bronze, para ver los errores tal cual llegan.
pedidos_lote_1 = spark.read.option("header", True).csv(f"{ruta_volumen}/lote_1/pedidos.csv")
display(pedidos_lote_1)

# COMMAND ----------

pedidos_lote_2 = spark.read.option("header", True).csv(f"{ruta_volumen}/lote_2/pedidos.csv")
display(pedidos_lote_2)

# COMMAND ----------

# Resumen de lo que se ha inyectado en el lote 2 (cambios de estado, duplicados y errores).
import json

with open(f"{ruta_volumen}/lote_2/resumen.json", encoding="utf-8") as f:
    print(json.dumps(json.load(f), ensure_ascii=False, indent=2))
