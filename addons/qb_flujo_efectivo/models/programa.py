# -*- coding: utf-8 -*-
"""Propuesta de fechas de pago a proveedores, sin Odoo (lo prueban los tests puros).

Reglas de Dirección (1-dic-2026):

* Primero las obligaciones de cierre (nómina, aguinaldo, fondo de ahorro, IMSS,
  SAT): ya vienen restadas en el saldo base, porque son compromisos del flujo.
* Después las facturas en fila: los proveedores prioritarios primero y luego de
  la más vieja a la más nueva, **completas** (sin pagos parciales) y **sin
  brincar ninguna**: una factura nunca se paga antes que la que va delante, y si
  una no cabe en las 13 semanas, las que siguen tampoco se programan.
* Una factura entra en la primera semana en que, al pagarla, el saldo final de
  esa semana y de todas las siguientes sigue arriba del mínimo.
"""
from datetime import timedelta


def proponer(saldos_base, facturas, minimo=0.0):
    """Asigna una semana a cada factura de la fila.

    ``saldos_base``: saldo final de cada semana sin las facturas de la fila.
    ``facturas``: lista ya ordenada de ``{'id', 'importe' (positivo), 'desde'}``;
    ``desde`` es la primera semana en que se puede pagar (0 si ya venció).

    Devuelve ``(asignacion, saldos)``: ``{id: índice de semana o None}`` y los
    saldos finales con las facturas programadas.
    """
    saldos = list(saldos_base)
    n = len(saldos)
    asignacion = {}
    piso = 0
    detenida = False
    for f in facturas:
        semana = None
        if not detenida:
            for w in range(max(piso, f.get('desde') or 0), n):
                if min(saldos[w:]) - f['importe'] >= minimo:
                    semana = w
                    break
        asignacion[f['id']] = semana
        if semana is None:
            detenida = True  # sin brincar: las que siguen esperan a esta
            continue
        piso = semana
        for i in range(semana, n):
            saldos[i] -= f['importe']
    return asignacion, saldos


def dia_de_pago(semana, dia_semana=4):
    """Fecha de pago dentro de una semana ``(inicio, fin)``: el ``dia_semana``
    (0 = lunes, 4 = viernes) o, si ya pasó en la semana en curso, el primer día
    que queda."""
    ini, fin = semana
    fecha = fin - timedelta(days=6 - dia_semana)
    return max(fecha, ini)
