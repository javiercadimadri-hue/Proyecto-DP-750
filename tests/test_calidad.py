"""Pruebas de limpieza y reglas de calidad de pedidos (src/runcycle/calidad.py)."""

from decimal import Decimal

import pytest

from conftest import pedido
from runcycle.calidad import (
    evaluar_reglas,
    normalizar_pedidos,
    preparar_cuarentena,
    separar_validos_rechazados,
)


def procesar(crear_lote, filas, load_date="2026-11-20"):
    df = crear_lote(filas, load_date=load_date)
    return evaluar_reglas(normalizar_pedidos(df), load_date)


def motivos(df):
    return {r["_fila"]: r["motivo_rechazo"] for r in df.select("_fila", "motivo_rechazo").collect()}


# --- Limpieza del ruido de formato (no son rechazos) -------------------------

def test_pedido_valido_no_tiene_motivo(crear_lote):
    df = procesar(crear_lote, [pedido()])
    assert motivos(df) == {1: ""}


@pytest.mark.parametrize("texto, esperado", [
    ("89,90 EUR", Decimal("89.90")),
    ("89.90", Decimal("89.90")),
    (" 64,50 ", Decimal("64.50")),
    ("119,9 eur", Decimal("119.90")),
])
def test_importe_con_formato_espanol_se_limpia(crear_lote, texto, esperado):
    df = procesar(crear_lote, [pedido(importe=texto)])
    fila = df.collect()[0]
    assert fila["importe"] == esperado
    assert fila["motivo_rechazo"] == ""


@pytest.mark.parametrize("texto", ["2026-11-10", "10/11/2026"])
def test_fecha_en_dos_formatos(crear_lote, texto):
    fila = procesar(crear_lote, [pedido(fecha_pedido=texto)]).collect()[0]
    assert str(fila["fecha_pedido"]) == "2026-11-10"
    assert fila["motivo_rechazo"] == ""


@pytest.mark.parametrize("texto", ["ENTREGADO", " entregado ", "Entregado"])
def test_estado_se_normaliza(crear_lote, texto):
    fila = procesar(crear_lote, [pedido(estado=texto)]).collect()[0]
    assert fila["estado"] == "entregado"
    assert fila["motivo_rechazo"] == ""


def test_talla_vacia_es_valida(crear_lote):
    fila = procesar(crear_lote, [pedido(talla="")]).collect()[0]
    assert fila["talla"] is None
    assert fila["motivo_rechazo"] == ""


# --- Reglas R1 a R5 ---------------------------------------------------------

@pytest.mark.parametrize("cambio", [{"pedido_id": ""}, {"cliente_id": ""}, {"cliente_id": None}])
def test_r1_identificadores_obligatorios(crear_lote, cambio):
    df = procesar(crear_lote, [pedido(**cambio)])
    assert "ID_NULO" in motivos(df)[1]


@pytest.mark.parametrize("importe", ["-89.90", "0.00", "N/D", "gratis", ""])
def test_r2_importe_invalido(crear_lote, importe):
    df = procesar(crear_lote, [pedido(importe=importe)])
    assert motivos(df)[1] == "IMPORTE_INVALIDO"


@pytest.mark.parametrize("fecha", ["31/02/2026", "2026-13-05", "ayer", "2027-01-15"])
def test_r3_fecha_invalida_o_futura(crear_lote, fecha):
    df = procesar(crear_lote, [pedido(fecha_pedido=fecha)], load_date="2026-11-20")
    assert motivos(df)[1] == "FECHA_INVALIDA"


def test_r3_fecha_igual_a_load_date_es_valida(crear_lote):
    df = procesar(crear_lote, [pedido(fecha_pedido="2026-11-20")], load_date="2026-11-20")
    assert motivos(df)[1] == ""


@pytest.mark.parametrize("estado", ["perdido", "en_reparto", "???"])
def test_r4_estado_fuera_de_catalogo(crear_lote, estado):
    df = procesar(crear_lote, [pedido(estado=estado)])
    assert motivos(df)[1] == "ESTADO_INVALIDO"


def test_r5_duplicado_se_queda_la_primera_fila(crear_lote):
    df = procesar(crear_lote, [pedido(), pedido(), pedido(pedido_id="P000002")])
    assert motivos(df) == {1: "", 2: "DUPLICADO", 3: ""}


def test_varios_motivos_se_concatenan(crear_lote):
    df = procesar(crear_lote, [pedido(importe="abc", estado="perdido")])
    assert motivos(df)[1] == "IMPORTE_INVALIDO;ESTADO_INVALIDO"


# --- Separación válidos / cuarentena ----------------------------------------

def test_separacion_no_pierde_filas(crear_lote):
    filas = [
        pedido(pedido_id="P1"),
        pedido(pedido_id="P2", importe="0"),
        pedido(pedido_id="P3", estado="perdido"),
        pedido(pedido_id="P1"),
        pedido(pedido_id="P4", fecha_pedido="15/11/2026", importe="24,90 EUR"),
    ]
    df = procesar(crear_lote, filas)
    validos, rechazados = separar_validos_rechazados(df)
    assert validos.count() + rechazados.count() == len(filas)
    assert sorted(r["pedido_id"] for r in validos.collect()) == ["P1", "P4"]
    assert rechazados.count() == 3


def test_cuarentena_guarda_la_fila_original(crear_lote):
    df = procesar(crear_lote, [pedido(importe="89,90 EUR", estado="perdido")])
    _, rechazados = separar_validos_rechazados(df)
    fila = preparar_cuarentena(rechazados).collect()[0]
    assert fila["importe"] == "89,90 EUR"      # texto original, sin limpiar
    assert fila["estado"] == "perdido"
    assert fila["motivo_rechazo"] == "ESTADO_INVALIDO"
    assert fila["batch_id"] == "lote_test"
