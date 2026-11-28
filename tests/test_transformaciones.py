"""Pruebas de clientes (silver) y agregados de gold (src/runcycle/transformaciones.py)."""

from decimal import Decimal

from conftest import pedido
from runcycle.calidad import evaluar_reglas, normalizar_pedidos, separar_validos_rechazados
from runcycle.transformaciones import (
    devoluciones_producto,
    ingresos_cliente,
    limpiar_clientes,
    ventas_diarias_categoria,
)


def cliente(**cambios):
    base = {"cliente_id": "C0001", "nombre": "Lucía García", "email": "lucia@example.com",
            "ciudad": "Madrid", "fecha_alta": "2025-03-01"}
    base.update(cambios)
    return base


def pedidos_validos(crear_lote, filas):
    df = evaluar_reglas(normalizar_pedidos(crear_lote(filas)), "2026-11-20")
    validos, _ = separar_validos_rechazados(df)
    return validos


# --- Clientes ---------------------------------------------------------------

def test_clientes_se_queda_la_ultima_version(crear_lote):
    df = limpiar_clientes(crear_lote([cliente(), cliente(ciudad="Bilbao"), cliente(cliente_id="C0002")]))
    filas = {r["cliente_id"]: r for r in df.collect()}
    assert len(filas) == 2
    assert filas["C0001"]["ciudad"] == "Bilbao"


def test_clientes_email_y_fecha(crear_lote):
    df = limpiar_clientes(crear_lote([
        cliente(email="LUCIA@EXAMPLE.COM", fecha_alta="01/03/2025"),
        cliente(cliente_id="C0002", email=""),
    ]))
    filas = {r["cliente_id"]: r for r in df.collect()}
    assert filas["C0001"]["email"] == "lucia@example.com"
    assert str(filas["C0001"]["fecha_alta"]) == "2025-03-01"
    assert filas["C0002"]["email"] is None


def test_clientes_sin_id_se_descartan(crear_lote):
    df = limpiar_clientes(crear_lote([cliente(cliente_id=" "), cliente()]))
    assert [r["cliente_id"] for r in df.collect()] == ["C0001"]


# --- Gold -------------------------------------------------------------------

def test_ventas_diarias_excluye_cancelados_y_devueltos(crear_lote):
    validos = pedidos_validos(crear_lote, [
        pedido(pedido_id="P1", importe="100", cantidad="2"),
        pedido(pedido_id="P2", importe="50", cantidad="1"),
        pedido(pedido_id="P3", importe="70", estado="cancelado"),
        pedido(pedido_id="P4", importe="30", estado="devuelto"),
        pedido(pedido_id="P5", importe="20", categoria="ropa"),
    ])
    filas = {(str(r["fecha"]), r["categoria"]): r for r in ventas_diarias_categoria(validos).collect()}
    zap = filas[("2026-11-10", "zapatillas")]
    assert zap["num_pedidos"] == 2
    assert zap["unidades"] == 3
    assert zap["ingresos"] == Decimal("150.00")
    assert filas[("2026-11-10", "ropa")]["ingresos"] == Decimal("20.00")


def test_tasa_de_devolucion(crear_lote):
    validos = pedidos_validos(crear_lote, [
        pedido(pedido_id="P1", estado="entregado"),
        pedido(pedido_id="P2", estado="entregado"),
        pedido(pedido_id="P3", estado="entregado"),
        pedido(pedido_id="P4", estado="devuelto"),
        pedido(pedido_id="P5", estado="pendiente"),
    ])
    fila = devoluciones_producto(validos).collect()[0]
    assert (fila["entregados"], fila["devueltos"]) == (3, 1)
    assert fila["tasa_devolucion"] == 0.25


def test_ingresos_por_cliente(crear_lote):
    validos = pedidos_validos(crear_lote, [
        pedido(pedido_id="P1", importe="100"),
        pedido(pedido_id="P2", importe="50"),
        pedido(pedido_id="P3", importe="999", estado="cancelado"),
        pedido(pedido_id="P4", cliente_id="C0002", importe="10"),
    ])
    clientes = limpiar_clientes(crear_lote([cliente(), cliente(cliente_id="C0002", nombre="Hugo")]))
    filas = {r["cliente_id"]: r for r in ingresos_cliente(validos, clientes).collect()}
    assert filas["C0001"]["num_pedidos"] == 2
    assert filas["C0001"]["ingresos_totales"] == Decimal("150.00")
    assert filas["C0001"]["ticket_medio"] == Decimal("75.00")
    assert filas["C0001"]["nombre"] == "Lucía García"
    assert filas["C0002"]["ingresos_totales"] == Decimal("10.00")
