"""
Escritura en Delta Lake: MERGE INTO incremental, cuarentena y gold.

El MERGE se escribe en SQL (`MERGE INTO ... USING ...`) a propósito: es la
sentencia que pide el enunciado y se ve igual en el historial de la tabla
(`DESCRIBE HISTORY`) que si se lanzara desde el SQL Editor.
"""

from pyspark.sql import DataFrame


def crear_tabla_si_no_existe(df: DataFrame, tabla: str) -> None:
    """Crea una tabla Delta vacía con el esquema de `df` si todavía no existe."""
    spark = df.sparkSession
    if not spark.catalog.tableExists(tabla):
        df.limit(0).write.format("delta").saveAsTable(tabla)


def merge_por_clave(df: DataFrame, tabla: str, clave: str, columnas_cambio) -> dict:
    """
    MERGE INTO incremental de `df` en `tabla` por la clave de negocio `clave`.

    * WHEN MATCHED y alguna de `columnas_cambio` es distinta -> UPDATE.
      (`<=>` es la igualdad que trata NULL = NULL como cierto.)
    * WHEN NOT MATCHED -> INSERT.
    * Las filas iguales no se tocan, así que reprocesar un lote es idempotente.

    Devuelve las métricas de la operación (filas insertadas y actualizadas).
    """
    spark = df.sparkSession
    crear_tabla_si_no_existe(df, tabla)

    vista = f"_origen_merge_{tabla.replace('.', '_')}"
    df.createOrReplaceTempView(vista)

    hay_cambio = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in columnas_cambio)
    resultado = spark.sql(f"""
        MERGE INTO {tabla} AS t
        USING {vista} AS s
        ON t.{clave} = s.{clave}
        WHEN MATCHED AND ({hay_cambio}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    fila = resultado.collect()[0].asDict() if resultado.columns else {}
    return {
        "insertadas": int(fila.get("num_inserted_rows", 0) or 0),
        "actualizadas": int(fila.get("num_updated_rows", 0) or 0),
    }


def reemplazar_lote(df: DataFrame, tabla: str, batch_id: str) -> None:
    """Sustituye las filas de un lote (replaceWhere). Usado para la cuarentena."""
    escritor = df.write.format("delta").mode("overwrite")
    if df.sparkSession.catalog.tableExists(tabla):
        escritor = escritor.option("replaceWhere", f"batch_id = '{batch_id}'")
    escritor.saveAsTable(tabla)


def sobrescribir(df: DataFrame, tabla: str) -> None:
    """Recalcula una tabla gold completa (overwrite con nuevo esquema si cambia)."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(tabla)
