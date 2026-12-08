# -*- coding: utf-8 -*-
"""Cálculo de los préstamos internos (1.46.0), sin Odoo, para probarlo con pytest puro
(``tests_puros/nomina/test_prestamos.py``). El modelo está en ``models/prestamos.py``."""
from datetime import date, timedelta

CENTAVO = 0.005

FRECUENCIAS = [
    ('cada', "Cada nómina"),
    ('cada_n', "Cada N nóminas"),
    ('primera_mes', "Primera nómina del mes"),
    ('ultima_mes', "Última nómina del mes"),
]


def numero_de_periodo(periodicidad, inicio, pago, dia_pago=4):
    """Cuántos pagos van desde ``inicio`` hasta ``pago``, contando los dos (el primero es 1).

    Semanal: días de pago (``dia_pago``, lunes = 0) entre las dos fechas. Quincenal: quincenas
    (cierre el 15 y fin de mes) entre las dos fechas. 0 si ``pago`` es antes de ``inicio``."""
    if not inicio or not pago or pago < inicio:
        return 0
    if periodicidad == 'weekly':
        primero = inicio + timedelta(days=(dia_pago - inicio.weekday()) % 7)
        if primero > pago:
            return 0
        return (pago - primero).days // 7 + 1
    # Quincenal (y cualquier otra): cada mes tiene dos cierres, el 15 y el último día.
    n = 0
    mes = date(inicio.year, inicio.month, 1)
    while mes <= pago:
        siguiente = date(mes.year + (mes.month == 12), mes.month % 12 + 1, 1)
        for cierre in (mes.replace(day=15), siguiente - timedelta(days=1)):
            if inicio <= cierre <= pago:
                n += 1
        mes = siguiente
    return n


def toca_descontar(frecuencia, cada_n, numero, indice_en_mes, periodos_en_mes):
    """Si el préstamo se descuenta en este recibo.

    ``numero``: número de periodo desde el primer descuento (1 = el primero; 0 = todavía no
    empieza). ``indice_en_mes``: qué nómina del mes es (1 = la primera). ``periodos_en_mes``:
    cuántas nóminas paga el mes."""
    if numero <= 0:
        return False
    if frecuencia == 'cada_n':
        return (numero - 1) % max(cada_n or 1, 1) == 0
    if frecuencia == 'primera_mes':
        return indice_en_mes == 1
    if frecuencia == 'ultima_mes':
        return bool(periodos_en_mes) and indice_en_mes == periodos_en_mes
    return True


def cuota(descuento, saldo):
    """Lo que toca descontar: el descuento capturado, sin pasarse del saldo."""
    if saldo <= CENTAVO or descuento <= 0:
        return 0.0
    return round(min(descuento, saldo), 2)


def repartir(monto, prestamos):
    """Reparte ``monto`` entre ``prestamos`` (lista de ``(clave, tope)``) en orden: el primero
    se llena hasta su tope y lo que sobra pasa al siguiente. Devuelve ``[(clave, importe)]``
    solo con los importes mayores a cero; lo que no cabe se queda sin repartir."""
    resultado = []
    resto = round(monto, 2)
    for clave, tope in prestamos:
        if resto <= CENTAVO:
            break
        importe = round(min(resto, tope), 2)
        if importe > CENTAVO:
            resultado.append((clave, importe))
            resto = round(resto - importe, 2)
    return resultado
