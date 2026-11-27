"""
Nombres de objetos de Unity Catalog y rutas del proyecto.

Todo se construye a partir del nombre del catálogo, que llega como parámetro
(widget del notebook o variable del bundle). Así el mismo código funciona en
cualquier workspace sin tocarlo: basta con cambiar el parámetro `catalogo`.
"""

# Estados de pedido permitidos (regla R4).
ESTADOS_VALIDOS = ("pendiente", "enviado", "entregado", "devuelto", "cancelado")

# Estados que no cuentan como venta en gold.
ESTADOS_NO_VENTA = ("cancelado", "devuelto")


def tabla(catalogo, esquema, nombre):
    """Nombre completo de tres niveles: catalogo.esquema.tabla."""
    return f"{catalogo}.{esquema}.{nombre}"


def ruta_volumen(catalogo, esquema="bronze", volumen="landing"):
    """Ruta del volumen de aterrizaje: /Volumes/<catalogo>/<esquema>/<volumen>."""
    return f"/Volumes/{catalogo}/{esquema}/{volumen}"


def ruta_lote(catalogo, batch_id, fichero=None):
    """Carpeta (o fichero) de un lote dentro del volumen de aterrizaje."""
    base = f"{ruta_volumen(catalogo)}/{batch_id}"
    return f"{base}/{fichero}" if fichero else base


class Tablas:
    """Nombres completos de todas las tablas del pipeline para un catálogo."""

    def __init__(self, catalogo):
        self.catalogo = catalogo
        self.clientes_raw = tabla(catalogo, "bronze", "clientes_raw")
        self.pedidos_raw = tabla(catalogo, "bronze", "pedidos_raw")
        self.clientes = tabla(catalogo, "silver", "clientes")
        self.pedidos = tabla(catalogo, "silver", "pedidos")
        self.pedidos_quarantine = tabla(catalogo, "silver", "pedidos_quarantine")
        self.ventas_diarias_categoria = tabla(catalogo, "gold", "ventas_diarias_categoria")
        self.devoluciones_producto = tabla(catalogo, "gold", "devoluciones_producto")
        self.ingresos_cliente = tabla(catalogo, "gold", "ingresos_cliente")
