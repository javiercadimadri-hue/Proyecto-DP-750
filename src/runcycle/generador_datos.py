"""
Generador de datos sintéticos de RunCycle Store.

Crea dos lotes de ficheros CSV con clientes y pedidos de una tienda online
de running y ciclismo:

    <salida>/lote_1/clientes.csv   carga inicial
    <salida>/lote_1/pedidos.csv
    <salida>/lote_2/clientes.csv   carga incremental
    <salida>/lote_2/pedidos.csv

y un resumen.json por lote con los errores que se han inyectado, para poder
comprobar después que el pipeline los detecta.

Los datos llevan errores intencionados de dos tipos:

* Ruido de formato, que la capa silver debe LIMPIAR (no son rechazos):
  importes como "89,90 EUR", fechas DD/MM/AAAA, estados en mayúsculas o con
  espacios, emails en mayúsculas, tallas nulas en accesorios.
* Errores de calidad, que deben ir a CUARENTENA (reglas R1 a R5 del README):
  identificadores nulos, importes no numéricos o <= 0, fechas imposibles o
  futuras, estados fuera del catálogo y filas duplicadas.

Solo usa la librería estándar, así funciona igual en local y en Databricks.
Con la misma semilla genera siempre los mismos datos (reproducible).

Uso en local:
    python src/runcycle/generador_datos.py --salida data/sample

Uso en Databricks: notebooks/00_generar_datos.py
"""

import argparse
import csv
import json
import os
import random
from datetime import date, timedelta

# -----------------------------------------------------------------------------
# Configuración del escenario
# -----------------------------------------------------------------------------

# Fecha de carga de cada lote. Ningún pedido válido puede ser posterior.
LOAD_DATE_LOTE_1 = date(2026, 11, 20)
LOAD_DATE_LOTE_2 = date(2026, 11, 24)

# Volumen de cada lote.
N_CLIENTES_LOTE_1 = 2000
N_PEDIDOS_LOTE_1 = 15000
N_CLIENTES_NUEVOS_LOTE_2 = 150
N_CLIENTES_CAMBIO_CIUDAD_LOTE_2 = 30
N_PEDIDOS_NUEVOS_LOTE_2 = 2500
N_CAMBIOS_ESTADO_LOTE_2 = 400
N_REENVIADOS_LOTE_2 = 50

# Primer día de pedidos del lote 1 (histórico del año hasta la carga).
INICIO_PEDIDOS_LOTE_1 = date(2026, 1, 1)

# Errores de calidad inyectados: código -> número de filas afectadas.
# Son en torno a un 3 % de los pedidos del lote 1 y un 2 % del lote 2.
ERRORES_LOTE_1 = {
    "ID_NULO_CLIENTE": 60, "ID_NULO_PEDIDO": 25,
    "IMPORTE_NEGATIVO": 40, "IMPORTE_CERO": 30, "IMPORTE_TEXTO": 50,
    "FECHA_IMPOSIBLE": 45, "FECHA_FUTURA": 35,
    "ESTADO_INVALIDO": 55,
}
DUPLICADOS_LOTE_1 = 120
ERRORES_LOTE_2 = {
    "ID_NULO_CLIENTE": 10, "IMPORTE_NEGATIVO": 5, "IMPORTE_TEXTO": 12,
    "FECHA_IMPOSIBLE": 8, "FECHA_FUTURA": 6, "ESTADO_INVALIDO": 9,
}
DUPLICADOS_LOTE_2 = 45

# Ruido en clientes (no son rechazos: silver los limpia o deduplica).
CLIENTES_EMAIL_NULO = 40
CLIENTES_EMAIL_MAYUSCULAS = 25
CLIENTES_REPETIDOS = 10

COLUMNAS_CLIENTES = ["cliente_id", "nombre", "email", "ciudad", "fecha_alta"]
COLUMNAS_PEDIDOS = [
    "pedido_id", "cliente_id", "fecha_pedido", "producto", "categoria",
    "talla", "cantidad", "importe", "estado",
]

# Catálogo de productos: (producto, categoría, precio unitario, tallas).
# Una lista de tallas vacía significa que el producto no tiene talla.
PRODUCTOS = [
    ("Zapatilla Trail Pro", "zapatillas", 119.90, ["40", "41", "42", "43", "44"]),
    ("Zapatilla Asfalto Lite", "zapatillas", 89.90, ["38", "39", "40", "41", "42", "43"]),
    ("Zapatilla Carbono Race", "zapatillas", 179.00, ["40", "41", "42", "43"]),
    ("Camiseta técnica Dry", "ropa", 24.90, ["S", "M", "L", "XL"]),
    ("Maillot Ciclismo Aero", "ropa", 64.50, ["S", "M", "L", "XL"]),
    ("Culotte con badana", "ropa", 59.90, ["S", "M", "L", "XL"]),
    ("Chaqueta cortavientos", "ropa", 79.00, ["S", "M", "L"]),
    ("Casco Ruta MIPS", "accesorios", 99.00, ["S", "M", "L"]),
    ("Luz delantera USB", "accesorios", 29.90, []),
    ("Bidón 750 ml", "accesorios", 8.50, []),
    ("Reloj GPS Run", "accesorios", 199.00, []),
    ("Cubierta 700x28", "recambios", 39.90, []),
    ("Cadena 11v", "recambios", 32.00, []),
    ("Pastillas de freno disco", "recambios", 18.90, []),
]

ESTADOS = ["pendiente", "enviado", "entregado", "devuelto", "cancelado"]
# Peso de cada estado en los pedidos nuevos (la mayoría ya entregados).
PESOS_ESTADOS = [10, 20, 55, 8, 7]

NOMBRES = [
    "Lucía", "Hugo", "Martina", "Pablo", "Sofía", "Daniel", "Paula", "Álvaro",
    "Carmen", "Javier", "Elena", "Sergio", "Irene", "Marcos", "Nerea", "Iván",
]
APELLIDOS = [
    "García", "Martínez", "López", "Sánchez", "Pérez", "Gómez", "Ruiz",
    "Díaz", "Moreno", "Navarro", "Romero", "Torres", "Ortega", "Castro",
]
CIUDADES = [
    "Madrid", "Barcelona", "Valencia", "Sevilla", "Bilbao", "Zaragoza",
    "Málaga", "Valladolid", "Pamplona", "Granada", "Oviedo", "Palma",
]


# -----------------------------------------------------------------------------
# Utilidades de formato
# -----------------------------------------------------------------------------

def _sin_tildes(texto):
    """Quita tildes para construir emails ficticios."""
    tabla = str.maketrans("áéíóúÁÉÍÓÚñÑ", "aeiouAEIOUnN")
    return texto.translate(tabla)


def _fecha_iso(d):
    return d.strftime("%Y-%m-%d")


def _fecha_es(d):
    return d.strftime("%d/%m/%Y")


def _fecha_mixta(rng, d, prob_es=0.2):
    """Devuelve la fecha en formato ISO o, a veces, en formato español."""
    return _fecha_es(d) if rng.random() < prob_es else _fecha_iso(d)


def _importe_mixto(rng, valor, prob_texto=0.12):
    """Importe con punto decimal o, a veces, como texto '89,90 EUR'."""
    if rng.random() < prob_texto:
        return f"{valor:.2f}".replace(".", ",") + " EUR"
    return f"{valor:.2f}"


def _estado_ruidoso(rng, estado, prob_ruido=0.08):
    """Estado correcto pero con mayúsculas o espacios (silver lo normaliza)."""
    if rng.random() < prob_ruido:
        return rng.choice([estado.upper(), f" {estado} ", estado.capitalize()])
    return estado


# -----------------------------------------------------------------------------
# Generación de entidades
# -----------------------------------------------------------------------------

def _nuevo_cliente(rng, numero, load_date):
    nombre = rng.choice(NOMBRES)
    apellido = rng.choice(APELLIDOS)
    alta = load_date - timedelta(days=rng.randint(30, 900))
    email = f"{_sin_tildes(nombre).lower()}.{_sin_tildes(apellido).lower()}{numero}@example.com"
    return {
        "cliente_id": f"C{numero:04d}",
        "nombre": f"{nombre} {apellido}",
        "email": email,
        "ciudad": rng.choice(CIUDADES),
        "fecha_alta": _fecha_mixta(rng, alta, prob_es=0.25),
    }


def _nuevo_pedido(rng, numero, clientes_ids, desde, hasta):
    producto, categoria, precio, tallas = rng.choice(PRODUCTOS)
    cantidad = rng.choices([1, 2, 3], weights=[75, 20, 5])[0]
    fecha = desde + timedelta(days=rng.randint(0, (hasta - desde).days))
    return {
        "pedido_id": f"P{numero:06d}",
        "cliente_id": rng.choice(clientes_ids),
        "fecha_pedido": _fecha_mixta(rng, fecha),
        "producto": producto,
        "categoria": categoria,
        "talla": rng.choice(tallas) if tallas else "",
        "cantidad": str(cantidad),
        "importe": _importe_mixto(rng, round(precio * cantidad, 2)),
        "estado": _estado_ruidoso(rng, rng.choices(ESTADOS, weights=PESOS_ESTADOS)[0]),
    }


# -----------------------------------------------------------------------------
# Inyección de errores de calidad (van a cuarentena)
# -----------------------------------------------------------------------------

def _inyectar_errores(rng, pedidos, errores, load_date):
    """
    Estropea pedidos distintos, uno por error, y devuelve un registro de qué
    se ha hecho a cada pedido_id (útil para verificar la cuarentena).

    `errores` es una lista de códigos de motivo (ver reglas R1 a R4).
    """
    elegidos = rng.sample(range(len(pedidos)), len(errores))
    registro = []
    for idx, motivo in zip(elegidos, errores):
        p = pedidos[idx]
        original_id = p["pedido_id"]
        if motivo == "ID_NULO_CLIENTE":
            p["cliente_id"] = ""
        elif motivo == "ID_NULO_PEDIDO":
            p["pedido_id"] = ""
        elif motivo == "IMPORTE_NEGATIVO":
            p["importe"] = "-" + p["importe"].lstrip("-")
        elif motivo == "IMPORTE_CERO":
            p["importe"] = "0.00"
        elif motivo == "IMPORTE_TEXTO":
            p["importe"] = rng.choice(["N/D", "gratis", "abc"])
        elif motivo == "FECHA_IMPOSIBLE":
            p["fecha_pedido"] = rng.choice(["31/02/2026", "2026-13-05", "ayer"])
        elif motivo == "FECHA_FUTURA":
            p["fecha_pedido"] = _fecha_iso(load_date + timedelta(days=rng.randint(30, 90)))
        elif motivo == "ESTADO_INVALIDO":
            p["estado"] = rng.choice(["perdido", "en_reparto", "???"])
        else:
            raise ValueError(f"Motivo de error desconocido: {motivo}")
        registro.append({"pedido_id_original": original_id, "error": motivo})
    return registro


def _lista_errores(conteo):
    """Convierte {codigo: n} en una lista con cada código repetido n veces."""
    return [codigo for codigo, n in conteo.items() for _ in range(n)]


def _duplicar(rng, pedidos, n):
    """Añade n copias exactas de pedidos válidos (regla R5)."""
    candidatos = [p for p in pedidos if p["pedido_id"]]
    copias = [dict(p) for p in rng.sample(candidatos, n)]
    pedidos.extend(copias)
    rng.shuffle(pedidos)
    return [c["pedido_id"] for c in copias]


# -----------------------------------------------------------------------------
# Lotes
# -----------------------------------------------------------------------------

def generar_lote_1(rng):
    """Carga inicial: clientes y pedidos desde enero de 2026 hasta la víspera de la carga."""
    clientes = [_nuevo_cliente(rng, i, LOAD_DATE_LOTE_1) for i in range(1, N_CLIENTES_LOTE_1 + 1)]

    # Ruido en clientes: emails nulos, emails en mayúsculas y clientes repetidos.
    muestra = rng.sample(clientes, CLIENTES_EMAIL_NULO + CLIENTES_EMAIL_MAYUSCULAS)
    for c in muestra[:CLIENTES_EMAIL_NULO]:
        c["email"] = ""
    for c in muestra[CLIENTES_EMAIL_NULO:]:
        c["email"] = c["email"].upper()
    clientes.extend(dict(c) for c in rng.sample(clientes, CLIENTES_REPETIDOS))
    rng.shuffle(clientes)

    ids = [c["cliente_id"] for c in clientes]
    pedidos = [
        _nuevo_pedido(rng, i, ids, INICIO_PEDIDOS_LOTE_1, LOAD_DATE_LOTE_1 - timedelta(days=1))
        for i in range(1, N_PEDIDOS_LOTE_1 + 1)
    ]

    errores = _inyectar_errores(rng, pedidos, _lista_errores(ERRORES_LOTE_1), LOAD_DATE_LOTE_1)
    duplicados = _duplicar(rng, pedidos, DUPLICADOS_LOTE_1)

    resumen = {
        "batch_id": "lote_1",
        "load_date": _fecha_iso(LOAD_DATE_LOTE_1),
        "filas_clientes": len(clientes),
        "filas_pedidos": len(pedidos),
        "errores_inyectados": errores,
        "copias_duplicadas": duplicados,
        "rechazos_esperados": len(errores) + len(duplicados),
    }
    return clientes, pedidos, resumen


def generar_lote_2(rng, clientes_lote_1, pedidos_lote_1):
    """
    Carga incremental:
      * Clientes nuevos y clientes del lote 1 que cambian de ciudad.
      * Pedidos nuevos, numerados a continuación de los del lote 1.
      * Cambios de estado de pedidos del lote 1 (los resuelve el MERGE).
      * Pedidos del lote 1 reenviados sin cambios (el MERGE no debe tocarlos).
      * Copias duplicadas y nuevos errores de calidad.
    """
    ultimo = N_CLIENTES_LOTE_1
    clientes = [_nuevo_cliente(rng, ultimo + i, LOAD_DATE_LOTE_2) for i in range(1, N_CLIENTES_NUEVOS_LOTE_2 + 1)]

    unicos_lote_1 = {c["cliente_id"]: c for c in clientes_lote_1}
    for c in rng.sample(sorted(unicos_lote_1.values(), key=lambda x: x["cliente_id"]), N_CLIENTES_CAMBIO_CIUDAD_LOTE_2):
        cambio = dict(c)
        cambio["ciudad"] = rng.choice([x for x in CIUDADES if x != c["ciudad"]])
        clientes.append(cambio)

    ids = sorted(unicos_lote_1) + [c["cliente_id"] for c in clientes[:N_CLIENTES_NUEVOS_LOTE_2]]
    pedidos = [
        _nuevo_pedido(rng, N_PEDIDOS_LOTE_1 + i, ids, LOAD_DATE_LOTE_1, LOAD_DATE_LOTE_2 - timedelta(days=1))
        for i in range(1, N_PEDIDOS_NUEVOS_LOTE_2 + 1)
    ]
    errores = _inyectar_errores(rng, pedidos, _lista_errores(ERRORES_LOTE_2), LOAD_DATE_LOTE_2)

    # Pedidos válidos del lote 1 (una sola vez, sin errores) para actualizarlos.
    vistos, validos_l1 = set(), []
    for p in pedidos_lote_1:
        pid = p["pedido_id"]
        if pid and pid not in vistos and _es_valido(p, LOAD_DATE_LOTE_1):
            validos_l1.append(p)
        vistos.add(pid)

    transiciones = {"pendiente": "enviado", "enviado": "entregado", "entregado": "devuelto"}
    candidatos = [p for p in validos_l1 if p["estado"].strip().lower() in transiciones]
    cambios = []
    for p in rng.sample(candidatos, N_CAMBIOS_ESTADO_LOTE_2):
        nuevo = dict(p)
        antes = p["estado"].strip().lower()
        nuevo["estado"] = transiciones[antes]
        pedidos.append(nuevo)
        cambios.append({"pedido_id": p["pedido_id"], "antes": antes, "despues": nuevo["estado"]})

    ya_usados = {c["pedido_id"] for c in cambios}
    reenviados = [dict(p) for p in rng.sample([p for p in validos_l1 if p["pedido_id"] not in ya_usados], N_REENVIADOS_LOTE_2)]
    pedidos.extend(reenviados)

    duplicados = _duplicar(rng, pedidos, DUPLICADOS_LOTE_2)

    resumen = {
        "batch_id": "lote_2",
        "load_date": _fecha_iso(LOAD_DATE_LOTE_2),
        "filas_clientes": len(clientes),
        "filas_pedidos": len(pedidos),
        "pedidos_nuevos": N_PEDIDOS_NUEVOS_LOTE_2,
        "cambios_de_estado": cambios,
        "reenviados_sin_cambios": [p["pedido_id"] for p in reenviados],
        "errores_inyectados": errores,
        "copias_duplicadas": duplicados,
        "rechazos_esperados": len(errores) + len(duplicados),
    }
    return clientes, pedidos, resumen


def _es_valido(p, load_date):
    """Comprobación mínima usada solo para elegir pedidos que actualizar."""
    if not p["pedido_id"] or not p["cliente_id"]:
        return False
    if p["estado"].strip().lower() not in ESTADOS:
        return False
    try:
        importe = float(p["importe"].replace(" EUR", "").replace(",", "."))
    except ValueError:
        return False
    if importe <= 0:
        return False
    texto = p["fecha_pedido"]
    try:
        if "/" in texto:
            dd, mm, aaaa = texto.split("/")
            f = date(int(aaaa), int(mm), int(dd))
        else:
            f = date.fromisoformat(texto)
    except ValueError:
        return False
    return f <= load_date


# -----------------------------------------------------------------------------
# Escritura
# -----------------------------------------------------------------------------

def _escribir_csv(ruta, columnas, filas):
    with open(ruta, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columnas)
        writer.writeheader()
        writer.writerows(filas)


def escribir_lote(salida, batch_id, clientes, pedidos, resumen):
    carpeta = os.path.join(salida, batch_id)
    os.makedirs(carpeta, exist_ok=True)
    _escribir_csv(os.path.join(carpeta, "clientes.csv"), COLUMNAS_CLIENTES, clientes)
    _escribir_csv(os.path.join(carpeta, "pedidos.csv"), COLUMNAS_PEDIDOS, pedidos)
    with open(os.path.join(carpeta, "resumen.json"), "w", encoding="utf-8") as f:
        json.dump(resumen, f, ensure_ascii=False, indent=2)
    return carpeta


def generar(salida, semilla=750):
    """Genera los dos lotes en `salida` y devuelve sus resúmenes."""
    rng = random.Random(semilla)
    c1, p1, r1 = generar_lote_1(rng)
    c2, p2, r2 = generar_lote_2(rng, c1, p1)
    escribir_lote(salida, "lote_1", c1, p1, r1)
    escribir_lote(salida, "lote_2", c2, p2, r2)
    return r1, r2


def main():
    parser = argparse.ArgumentParser(description="Genera los lotes sintéticos de RunCycle Store.")
    parser.add_argument("--salida", default="data/sample", help="Carpeta de destino (local o /Volumes/...).")
    parser.add_argument("--semilla", type=int, default=750, help="Semilla aleatoria (misma semilla, mismos datos).")
    args = parser.parse_args()

    for r in generar(args.salida, args.semilla):
        print(f"{r['batch_id']}: {r['filas_clientes']} clientes, {r['filas_pedidos']} pedidos, "
              f"{r['rechazos_esperados']} rechazos esperados")


if __name__ == "__main__":
    main()
