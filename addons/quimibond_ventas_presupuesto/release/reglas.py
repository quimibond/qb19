# -*- coding: utf-8 -*-
"""Reglas que Ventas aplicaba a mano después de subir un release (Jose, 19-nov-2026).

Python puro, sin Odoo: se prueba en ``tests_puros/ventas_presupuesto/test_reglas.py``. Ninguna regla
conoce a un cliente: todo sale de la configuración del perfil del release y de la parte del cliente.

Por producto, con cantidades en una sola unidad (la de venta del producto) y semanas como el lunes:

1. **Semanas congeladas** (``congeladas`` = N): las N semanas desde la semana en curso se quedan con lo
   que ya estaba programado. Lo que el cliente sube en ellas entra en la semana N+1; lo que baja se
   resta de la semana N+1 y, si no alcanza, de las siguientes, sin dejar ninguna bajo cero.
2. **Embarques cada N semanas** (``agrupar`` = N, desde ``inicio_bloques``): después de las
   congeladas, las semanas de cada bloque de N se suman en la primera semana del bloque. Los bloques
   se cuentan desde una fecha fija para que no se recorran cada semana.
2b. **Embarques por mes calendario** (``por_mes`` = N semanas; 3.39.0, regla de 3.40.0, Jose 7-dic-2026, FXI
   Juárez): las semanas cuya fecha del cliente cae en un mes se suman en una entrega N semanas antes del primer
   lunes del mes (N = 1: el último lunes del mes anterior) y se embarcan en la semana que da ``embarque`` (los
   días de adelanto del cliente). Mayo 2027 se entrega el lunes 26 abr y se embarca la semana del 19 abr.
3. **Redondeo a rollos** (``redondear``): cada semana después de las congeladas se sube al múltiplo
   del rollo (505 yd con rollos de 500 → 1000); las congeladas se quedan como estaban. La función la da quien llama porque el rollo puede estar en otra unidad.
"""
from datetime import timedelta

EPS = 1e-6


def _week(monday, n):
    return monday + timedelta(weeks=n)


def aplicar_reglas(pide, programado, semana_actual, congeladas=0, agrupar=0, inicio_bloques=None,
                   redondear=None, con_pedido=(), fijas=None, por_mes=None, fecha_cliente=None,
                   entregas=None, embarque=None):
    """Devuelve ``(semanas, notas)``.

    ``pide``: {lunes: cantidad} del release. ``programado``: {lunes: cantidad} que ya tenía el
    pronóstico (para las congeladas). ``redondear``: función cantidad → cantidad redondeada (o None).
    ``con_pedido``: semanas congeladas cuyo ``programado`` es lo ya pedido (3.28.0, Jose 19-nov: en las
    congeladas manda el pedido confirmado).
    ``fijas``: {lunes: cantidad pedida} de las semanas después de las congeladas que ya tienen pedido
    (3.29.0): se quedan con lo pedido y la diferencia con lo que pide el cliente pasa a la siguiente semana
    sin pedido (si es baja, se descuenta de las siguientes).
    ``por_mes``: None = sin agrupar por mes; N (0 o más) = una entrega por mes calendario, N semanas antes
    del primer lunes del mes (gana sobre ``agrupar``). ``embarque``: fecha de entrega → lunes de embarque
    (sin ella, el lunes de la entrega). ``fecha_cliente``: {lunes de embarque: fecha en que el cliente
    necesita el material}; da el mes de cada semana (sin ella, se usa la diferencia más común entre
    embarque y cliente). ``entregas``: dict que, si se pasa, se llena con {lunes de embarque: (fecha de
    entrega, primer día del mes que cubre)} de cada embarque por mes.
    ``semanas``: {lunes: cantidad} a escribir; ``notas``: {lunes: texto} de lo que hizo cada regla.
    Las semanas anteriores a la semana en curso quedan como las manda el cliente.
    """
    result = {w: q for w, q in pide.items()}
    notes = {}

    def note(week, text):
        notes[week] = "%s; %s" % (notes[week], text) if week in notes else text

    # 1. Semanas congeladas.
    if congeladas and congeladas > 0:
        frozen = [_week(semana_actual, i) for i in range(congeladas)]
        target = _week(semana_actual, congeladas)
        delta = 0.0
        for week in frozen:
            asked = pide.get(week, 0.0)
            kept = programado.get(week, 0.0)
            delta += asked - kept
            if week in pide or week in programado:
                result[week] = kept
                if abs(asked - kept) > EPS:
                    note(week, "Congelada%s: el cliente pide %s, se queda %s" % (
                        " con pedido" if week in con_pedido else "", _fmt(asked), _fmt(kept)))
        if delta > EPS:
            result[target] = result.get(target, 0.0) + delta
            note(target, "Recibe +%s de las semanas congeladas" % _fmt(delta))
        elif delta < -EPS:
            missing = -delta
            for week in sorted(w for w in result if w >= target):
                if missing <= EPS:
                    break
                take = min(result[week], missing)
                if take > EPS:
                    result[week] -= take
                    missing -= take
                    note(week, "Descuenta %s que bajó en las semanas congeladas" % _fmt(take))
            if missing > EPS:
                note(target, "Quedan %s de baja sin semana de donde descontar" % _fmt(missing))
    else:
        target = semana_actual

    # 1b. Semanas con pedido después de las congeladas (3.29.0).
    fijas = {w: q for w, q in (fijas or {}).items() if w >= target}
    if fijas:
        carry = 0.0
        weeks = sorted(w for w in set(result) | set(fijas) if w >= target)
        last = weeks[-1] if weeks else target
        for week in weeks:
            if week in fijas:
                asked = result.get(week, 0.0)
                carry += asked - fijas[week]
                result[week] = fijas[week]
                if abs(asked - fijas[week]) > EPS:
                    note(week, "Con pedido: el cliente pide %s, se queda %s" % (_fmt(asked), _fmt(fijas[week])))
            elif carry > EPS:
                result[week] = result.get(week, 0.0) + carry
                note(week, "Recibe +%s de semanas con pedido" % _fmt(carry))
                carry = 0.0
            elif carry < -EPS:
                take = min(result.get(week, 0.0), -carry)
                if take > EPS:
                    result[week] -= take
                    carry += take
                    note(week, "Descuenta %s que bajó en semanas con pedido" % _fmt(take))
        if carry > EPS:
            nxt = last + timedelta(weeks=1)
            result[nxt] = result.get(nxt, 0.0) + carry
            note(nxt, "Recibe +%s de semanas con pedido" % _fmt(carry))
        elif carry < -EPS:
            note(last, "Quedan %s de baja sin semana de donde descontar" % _fmt(-carry))

    # 2b. Embarques por mes calendario (3.39.0).
    if por_mes is not None and por_mes >= 0:
        result = _agrupar_por_mes(result, target, fijas, por_mes, fecha_cliente or {}, note, entregas,
                                  embarque)
    # 2. Embarques cada N semanas.
    elif agrupar and agrupar > 1:
        anchor = inicio_bloques or target
        grouped = {}
        for week in sorted(result):
            if week < target or week in fijas:
                grouped[week] = grouped.get(week, 0.0) + result[week]
                continue
            offset = ((week - anchor).days // 7) % agrupar
            ship = week - timedelta(weeks=offset)
            if ship < target:
                ship = target
            grouped[ship] = grouped.get(ship, 0.0) + result[week]
            if ship != week and abs(result[week]) > EPS:
                note(ship, "Junta la semana del %s" % week.strftime('%d-%m'))
        for week in result:
            if week not in grouped:
                grouped[week] = 0.0
        result = grouped

    # 3. Redondeo a rollos.
    if redondear:
        for week in sorted(result):
            if week < target or result[week] <= EPS:
                continue
            rounded = redondear(result[week])
            if rounded is not None and abs(rounded - result[week]) > EPS:
                note(week, "Redondeado de %s a %s" % (_fmt(result[week]), _fmt(rounded)))
                result[week] = rounded
    return result, notes


def primer_lunes(fecha):
    """El primer lunes del mes de ``fecha``."""
    first = fecha.replace(day=1)
    return first + timedelta(days=(7 - first.weekday()) % 7)


def entrega_del_mes(mes, semanas_antes):
    """Fecha de entrega del mes ``mes`` (cualquier día del mes): N semanas antes de su primer lunes. Con N = 1 es
    el último lunes del mes anterior."""
    return primer_lunes(mes) - timedelta(weeks=max(int(semanas_antes or 0), 0))


def _lunes(fecha):
    return fecha - timedelta(days=fecha.weekday())


def _agrupar_por_mes(result, target, fijas, semanas_antes, fecha_cliente, note, entregas, embarque):
    """Paso 2b de ``aplicar_reglas``: suma cada mes del cliente en su semana de embarque."""
    offsets = [(fecha_cliente[w] - w).days for w in fecha_cliente if fecha_cliente[w]]
    usual = max(set(offsets), key=offsets.count) if offsets else 0
    grouped, months = {}, {}
    for week in sorted(result):
        if week < target or week in fijas:
            grouped[week] = grouped.get(week, 0.0) + result[week]
            continue
        customer = fecha_cliente.get(week) or week + timedelta(days=usual)
        month = customer.replace(day=1)  # 3.40.0: el mes de la fecha del cliente
        delivery = entrega_del_mes(month, semanas_antes)
        ship = max(_lunes(embarque(delivery) if embarque else delivery), target)
        grouped[ship] = grouped.get(ship, 0.0) + result[week]
        if abs(result[week]) > EPS:
            months.setdefault(ship, (delivery, month))
            note(ship, "Junta la entrega del %s (%s)" % (customer.strftime('%d-%m'), _mes(month)))
    for week in result:
        if week not in grouped:
            grouped[week] = 0.0
    if entregas is not None:
        entregas.update(months)
    return grouped


MESES = ("ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic")


def _mes(fecha):
    return "%s %d" % (MESES[fecha.month - 1], fecha.year)


def restar_dias_habiles(fecha, dias):
    """``fecha`` menos ``dias`` hábiles, sin contar sábados ni domingos (Jose, 19-nov-2026: «5 días y
    descartar los fines de semana»). El resultado nunca cae en fin de semana; con 0 días, una fecha en
    sábado o domingo pasa al viernes anterior."""
    if not fecha:
        return fecha
    day = fecha
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    left = max(int(dias or 0), 0)
    while left:
        day -= timedelta(days=1)
        if day.weekday() < 5:
            left -= 1
    return day


def redondear_arriba(qty, rollo):
    """``qty`` al múltiplo de ``rollo`` hacia arriba (con tolerancia para no subir 1000.0000001)."""
    if not rollo or rollo <= 0 or qty <= EPS:
        return qty
    rolls = int(qty / rollo)
    if qty - rolls * rollo > EPS * max(1.0, rollo):
        rolls += 1
    return rolls * rollo


def _fmt(qty):
    return ("%.2f" % (qty or 0.0)).rstrip('0').rstrip('.')
