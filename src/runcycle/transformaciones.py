"""
Transformaciones de clientes (silver) y agregados de negocio (gold).

Son funciones puras sobre DataFrames, sin rutas ni nombres de tablas, para
poder probarlas con pytest en local.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from runcycle.calidad import parsear_fecha
from runcycle.config import ESTADOS_NO_VENTA


# -----------------------------------------------------------------------------
# Silver: clientes
# -----------------------------------------------------------------------------

def limpiar_clientes(df: DataFrame) -> DataFrame:
    """
    Normaliza clientes y deja una fila por cliente_id.

    * email en minúsculas; vacío -> NULL (se admite: no es obligatorio).
    * fecha_alta tipada (admite AAAA-MM-DD y DD/MM/AAAA).
    * Si un cliente aparece varias veces en el lote se queda la última fila,
      que es la información más reciente (por ejemplo, un cambio de ciudad).
    * Se descartan filas sin cliente_id.
    """
    ultima = Window.partitionBy("cliente_id").orderBy(F.col("_fila").desc())
    return (
        df.withColumn("cliente_id", F.trim("cliente_id"))
        .filter(F.col("cliente_id").isNotNull() & (F.col("cliente_id") != ""))
        .withColumn("nombre", F.trim("nombre"))
        .withColumn("email", F.lower(F.trim("email")))
        .withColumn("email", F.when(F.col("email") == "", None).otherwise(F.col("email")))
        .withColumn("ciudad", F.trim("ciudad"))
        .withColumn("fecha_alta", parsear_fecha("fecha_alta"))
        .withColumn("_rn", F.row_number().over(ultima))
        .filter(F.col("_rn") == 1)
        .select(
            "cliente_id", "nombre", "email", "ciudad", "fecha_alta", "batch_id", "load_date",
            F.current_timestamp().alias("updated_at"),
        )
    )


# -----------------------------------------------------------------------------
# Gold
# -----------------------------------------------------------------------------

def _es_venta():
    return ~F.col("estado").isin(*ESTADOS_NO_VENTA)


def ventas_diarias_categoria(pedidos: DataFrame) -> DataFrame:
    """Pedidos, unidades e ingresos por día y categoría (sin cancelados ni devueltos)."""
    return (
        pedidos.filter(_es_venta())
        .groupBy(F.col("fecha_pedido").alias("fecha"), "categoria")
        .agg(
            F.count("*").alias("num_pedidos"),
            F.sum("cantidad").alias("unidades"),
            F.sum("importe").cast("decimal(14,2)").alias("ingresos"),
        )
        .orderBy("fecha", "categoria")
    )


def devoluciones_producto(pedidos: DataFrame) -> DataFrame:
    """
    Tasa de devolución por producto.

    tasa_devolucion = devueltos / (entregados + devueltos), es decir, sobre los
    pedidos que llegaron al cliente.
    """
    return (
        pedidos.groupBy("producto", "categoria")
        .agg(
            F.sum(F.when(F.col("estado") == "entregado", 1).otherwise(0)).alias("entregados"),
            F.sum(F.when(F.col("estado") == "devuelto", 1).otherwise(0)).alias("devueltos"),
        )
        .withColumn(
            "tasa_devolucion",
            F.when(
                (F.col("entregados") + F.col("devueltos")) > 0,
                F.round(F.col("devueltos") / (F.col("entregados") + F.col("devueltos")), 4),
            ).otherwise(F.lit(0.0)),
        )
        .orderBy(F.col("tasa_devolucion").desc(), "producto")
    )


def ingresos_cliente(pedidos: DataFrame, clientes: DataFrame) -> DataFrame:
    """Número de pedidos, ingresos totales y ticket medio por cliente (solo ventas)."""
    por_cliente = (
        pedidos.filter(_es_venta())
        .groupBy("cliente_id")
        .agg(
            F.count("*").alias("num_pedidos"),
            F.sum("importe").cast("decimal(14,2)").alias("ingresos_totales"),
        )
        .withColumn("ticket_medio", (F.col("ingresos_totales") / F.col("num_pedidos")).cast("decimal(10,2)"))
    )
    return (
        por_cliente.join(clientes.select("cliente_id", "nombre", "ciudad"), "cliente_id", "left")
        .select("cliente_id", "nombre", "ciudad", "num_pedidos", "ingresos_totales", "ticket_medio")
        .orderBy(F.col("ingresos_totales").desc())
    )
