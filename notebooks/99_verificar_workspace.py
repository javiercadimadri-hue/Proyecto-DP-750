# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Verificar que el workspace coincide con el repositorio
# MAGIC
# MAGIC Notebook de control (no forma parte del pipeline). Recorre la carpeta del proyecto en el
# MAGIC workspace, exporta cada objeto en formato SOURCE y calcula su SHA-256 (16 primeros
# MAGIC caracteres). También muestra la definición actual de los jobs del proyecto.
# MAGIC
# MAGIC Los hashes se comparan con los de los ficheros del repo (`sha256sum`). Solo lee; no modifica nada.

# COMMAND ----------

import base64
import hashlib
import json

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ExportFormat, ObjectType

w = WorkspaceClient()
usuario = w.current_user.me().user_name
raiz = f"/Users/{usuario}/RunCycle-DP750"
NOMBRES_JOBS = ["runcycle_generar_datos", "runcycle_pipeline"]

# COMMAND ----------


def recorrer(ruta):
    """Devuelve todos los objetos (no carpetas) bajo una ruta del workspace."""
    for obj in w.workspace.list(ruta):
        if obj.object_type == ObjectType.DIRECTORY:
            yield from recorrer(obj.path)
        else:
            yield obj


filas = []
for obj in sorted(recorrer(raiz), key=lambda o: o.path):
    exportado = w.workspace.export(obj.path, format=ExportFormat.SOURCE)
    contenido = base64.b64decode(exportado.content or "")
    filas.append(
        (
            obj.path[len(raiz) + 1 :],
            obj.object_type.value,
            len(contenido),
            hashlib.sha256(contenido).hexdigest()[:16],
        )
    )

print(f"Objetos en el workspace: {len(filas)}")
for ruta, tipo, tamano, hash_ in filas:
    print(f"HASH|{ruta}|{tipo}|{tamano}|{hash_}")

# COMMAND ----------

for job in w.jobs.list():
    if job.settings.name in NOMBRES_JOBS:
        definicion = w.jobs.get(job.job_id).settings.as_dict()
        texto = json.dumps(definicion, sort_keys=True, ensure_ascii=False)
        print(f"JOB|{job.job_id}|{texto.replace(usuario, '<tu_usuario>')}")
