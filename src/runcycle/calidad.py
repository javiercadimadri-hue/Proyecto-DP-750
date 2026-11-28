"""
Limpieza y reglas de calidad de los pedidos (bronze -> silver / cuarentena).

Flujo:
    1. normalizar_pedidos: limpia el "ruido de formato" (espacios, mayúsculas,
       importes "89,90 EUR", fechas DD/MM/AAAA) y crea columnas tipadas.
       Si un valor no se puede convertir, la columna tipada queda a NULL.
    2. evaluar_reglas: añade `motivo_rechazo` con los códigos de las reglas
       que incumple cada fila (vacío si es válida).
    3. separar_validos_rechazados: parte el DataFrame en dos.

Reglas (ver README):
    R1 ID_NULO           pedido_id y cliente_id obligatorios
    R2 IMPORTE_INVALIDO  importe numérico y > 0
    R3 FECHA_INVALIDA    fecha interpretable y no posterior a load_date
    R4 ESTADO_INVALIDO   estado dentro del catálogo cerrado
    R5 DUPLICADO         una sola fila por pedido_id dentro del lote

Las conversiones usan try_cast / try_to_timestamp para que un dato erróneo dé
NULL en vez de romper el job (en Databricks serverless el modo ANSI está
activo y un cast normal fallaría).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from runcycle.config import ESTADOS_VALIDOS

COLUMNAS_PEDIDO = [
    "pedido_id", "cliente_id", "fecha_pedido", "producto", "categoria",
    "talla", "cantidad", "importe", "estado",
]


def _texto_limpio(col):
    """trim y cadena vacía -> NULL."""
    limpio = F.trim(F.col(col))
    return F.when(limpio == "", None).otherwise(limpio)


def normalizar_importe_texto(col):
    """'89,90 EUR' / ' 89,90 ' -> '89.90' (texto listo para convertir a número)."""
    sin_moneda = F.regexp_replace(F.upper(F.trim(F.col(col))), "EUR", "")
    normalizado = F.regexp_replace(F.trim(sin_moneda), ",", ".")
    return F.when(normalizado == "", None).otherwise(normalizado)


def parsear_fecha(col):
    """'2026-11-24' o '24/11/2026' -> DATE; formato o fecha imposible -> NULL."""
    texto = F.trim(F.col(col))
    iso = F.expr(f"try_to_timestamp(trim(`{col}`), 'yyyy-MM-dd')")
    es = F.expr(f"try_to_timestamp(trim(`{col}`), 'dd/MM/yyyy')")
    return F.when(texto.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(iso)) \
        .when(texto.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(es))


def normalizar_pedidos(df: DataFrame) -> DataFrame:
    """
    Limpia el ruido de formato y añade columnas tipadas.

    Mantiene las columnas originales en texto (con sufijo _raw) para poder
    guardarlas tal cual en la cuarentena.
    """
    for c in COLUMNAS_PEDIDO:
        df = df.withColumn(f"{c}_raw", F.col(c))

    df = (
        df.withColumn("pedido_id", _texto_limpio("pedido_id"))
        .withColumn("cliente_id", _texto_limpio("cliente_id"))
        .withColumn("producto", _texto_limpio("producto"))
        .withColumn("categoria", F.lower(_texto_limpio("categoria")))
        .withColumn("talla", _texto_limpio("talla"))
        .withColumn("estado", F.lower(_texto_limpio("estado")))
        .withColumn("_importe_txt", normalizar_importe_texto("importe"))
        .withColumn("importe", F.expr("try_cast(_importe_txt AS DECIMAL(10,2))"))
        .withColumn("cantidad", F.expr("try_cast(trim(cantidad) AS INT)"))
        .withColumn("fecha_pedido", parsear_fecha("fecha_pedido"))
        .drop("_importe_txt")
    )
    return df


def evaluar_reglas(df: DataFrame, load_date: str) -> DataFrame:
    """
    Añade `motivo_rechazo` (códigos separados por ';') según las reglas R1-R5.

    R5 se evalúa dentro del lote: la primera aparición de cada pedido_id (por
    número de fila `_fila`) es la buena y las siguientes son DUPLICADO.
    Requiere haber pasado antes por `normalizar_pedidos`.
    """
    fecha_carga = F.to_date(F.lit(load_date))
    orden = Window.partitionBy("pedido_id").orderBy("_fila")

    df = df.withColumn("_ocurrencia", F.row_number().over(orden))

    motivos = F.array(
        F.when(F.col("pedido_id").isNull() | F.col("cliente_id").isNull(), F.lit("ID_NULO")),
        F.when(F.col("importe").isNull() | (F.col("importe") <= 0), F.lit("IMPORTE_INVALIDO")),
        F.when(F.col("fecha_pedido").isNull() | (F.col("fecha_pedido") > fecha_carga), F.lit("FECHA_INVALIDA")),
        F.when(F.col("estado").isNull() | ~F.col("estado").isin(*ESTADOS_VALIDOS), F.lit("ESTADO_INVALIDO")),
        F.when(F.col("pedido_id").isNotNull() & (F.col("_ocurrencia") > 1), F.lit("DUPLICADO")),
    )
    return (
        df.withColumn("motivo_rechazo", F.concat_ws(";", F.filter(motivos, lambda m: m.isNotNull())))
        .drop("_ocurrencia")
    )


def separar_validos_rechazados(df: DataFrame):
    """Devuelve (validos, rechazados) según `motivo_rechazo`."""
    es_valido = F.col("motivo_rechazo") == ""
    return df.filter(es_valido), df.filter(~es_valido)


def preparar_silver(validos: DataFrame) -> DataFrame:
    """Columnas finales de silver.pedidos para los registros válidos."""
    return validos.select(
        "pedido_id", "cliente_id", "fecha_pedido", "producto", "categoria", "talla",
        "cantidad", "importe", "estado", "batch_id", "load_date",
        F.current_timestamp().alias("updated_at"),
    )


def preparar_cuarentena(rechazados: DataFrame) -> DataFrame:
    """Fila original (en texto) + motivo del rechazo + datos del lote."""
    return rechazados.select(
        *[F.col(f"{c}_raw").alias(c) for c in COLUMNAS_PEDIDO],
        "motivo_rechazo", "batch_id", "load_date", "source_file",
        F.current_timestamp().alias("rejected_at"),
    )
