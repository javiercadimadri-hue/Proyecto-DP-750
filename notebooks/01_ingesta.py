# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingesta a bronze
# MAGIC
# MAGIC Lee `clientes.csv` y `pedidos.csv` del lote indicado en el volumen de aterrizaje y los guarda **tal cual** (todo como texto) en:
# MAGIC
# MAGIC * `<catalogo>.bronze.clientes_raw`
# MAGIC * `<catalogo>.bronze.pedidos_raw`
# MAGIC
# MAGIC Añade columnas de auditoría: `batch_id`, `load_date`, `source_file`, `ingested_at` y `_fila`.
# MAGIC Volver a lanzar el mismo lote **sustituye** sus filas (no duplica).
# MAGIC
# MAGIC **Parámetros:** `catalogo`, `batch_id`, `load_date`. En el Lakeflow Job llegan como parámetros del job.

# COMMAND ----------

dbutils.widgets.text("catalogo", "runcycle_dp750", "Catálogo")
dbutils.widgets.text("batch_id", "lote_1", "Lote (batch_id)")
dbutils.widgets.text("load_date", "2026-11-20", "Fecha de carga (AAAA-MM-DD)")

catalogo = dbutils.widgets.get("catalogo")
batch_id = dbutils.widgets.get("batch_id")
load_date = dbutils.widgets.get("load_date")
print(f"catalogo={catalogo} batch_id={batch_id} load_date={load_date}")

# COMMAND ----------

# Hace importable src/ (este notebook vive en notebooks/ dentro del repo o del bundle).
import os
import sys

ruta_src = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if ruta_src not in sys.path:
    sys.path.insert(0, ruta_src)

from runcycle.config import Tablas, ruta_lote
from runcycle.ingesta import anadir_metadatos, escribir_bronze, leer_csv_texto

tablas = Tablas(catalogo)

# COMMAND ----------

# Si el lote no existe, el job debe fallar aquí con un mensaje claro
# (es el caso que se usa para demostrar los reintentos y el fallo del job).
try:
    dbutils.fs.ls(ruta_lote(catalogo, batch_id))
except Exception as e:
    raise FileNotFoundError(f"No existe el lote {batch_id} en {ruta_lote(catalogo, batch_id)}") from e

resumen = {}
for nombre, destino in (("clientes", tablas.clientes_raw), ("pedidos", tablas.pedidos_raw)):
    origen = ruta_lote(catalogo, batch_id, f"{nombre}.csv")
    df = anadir_metadatos(leer_csv_texto(spark, origen), batch_id, load_date, origen)
    escribir_bronze(df, destino, batch_id)
    resumen[destino] = spark.table(destino).filter(f"batch_id = '{batch_id}'").count()

for destino, filas in resumen.items():
    print(f"{destino}: {filas} filas del {batch_id}")

# COMMAND ----------

display(spark.table(tablas.pedidos_raw).filter(f"batch_id = '{batch_id}'").limit(20))

# COMMAND ----------

# Recuento por lote (útil para comparar carga 1 y carga 2).
display(spark.sql(f"""
    SELECT batch_id, COUNT(*) AS filas
    FROM {tablas.pedidos_raw}
    GROUP BY batch_id ORDER BY batch_id
"""))
