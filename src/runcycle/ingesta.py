"""
Capa bronze: lectura de los CSV de un lote y escritura tal cual llegan.

Bronze guarda todas las columnas como texto (sin inferir tipos) para no perder
nada de lo que llega, y añade columnas de auditoría:

    batch_id     lote de origen (lote_1, lote_2, ...)
    load_date    fecha de carga del lote
    source_file  fichero del que sale la fila
    ingested_at  momento de la ingesta
    _fila        número de fila dentro del fichero (sirve para deduplicar
                 quedándose con la última aparición)
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from runcycle.delta_utils import reemplazar_lote


def leer_csv_texto(spark: SparkSession, ruta: str) -> DataFrame:
    """Lee un CSV con cabecera y todas las columnas como string."""
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "PERMISSIVE")
        .csv(ruta)
    )


def anadir_metadatos(df: DataFrame, batch_id: str, load_date: str, source_file: str) -> DataFrame:
    """Añade las columnas de auditoría de bronze."""
    orden = Window.orderBy(F.monotonically_increasing_id())
    return (
        df.withColumn("_fila", F.row_number().over(orden))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("load_date", F.to_date(F.lit(load_date)))
        .withColumn("source_file", F.lit(source_file))
        .withColumn("ingested_at", F.current_timestamp())
    )


def escribir_bronze(df: DataFrame, tabla: str, batch_id: str) -> None:
    """
    Escribe el lote en la tabla bronze sustituyendo solo las filas de ese lote.

    Con `replaceWhere` volver a procesar un lote no duplica filas: se borran
    las de ese batch_id y se insertan las nuevas en una sola transacción Delta.
    La primera vez la tabla no existe y se crea.
    """
    reemplazar_lote(df, tabla, batch_id)
