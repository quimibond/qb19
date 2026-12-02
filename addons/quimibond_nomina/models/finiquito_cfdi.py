# -*- coding: utf-8 -*-
"""CFDI del finiquito (estructura «Finiquito y liquidación», ``MX_SEPARATION``).

El módulo de Odoo timbra el recibo de finiquito igual que uno ordinario, y eso
sale mal en tres cosas (prueba del 2-dic-2026, finiquito de Ivi Zavala en la
base de pruebas, UUID 4133FD8A…):

1. ``TipoNomina="O"`` y ``PeriodicidadPago="04"``. Un finiquito es nómina
   extraordinaria: ``TipoNomina="E"`` y ``PeriodicidadPago="99"`` (Otra
   periodicidad), que es lo único que el SAT acepta junto con ``E``.
2. La parte exenta de la prima vacacional y del aguinaldo sale como
   **gravada**. Odoo decide gravado o exento por el concepto de CFDI de la
   regla (``l10n_mx_concept.is_taxable``), y en el finiquito la regla exenta
   y la gravada comparten concepto (P21, P02, P22, P25, todos gravables). Aquí
   se arma la lista otra vez desde las líneas del recibo: la regla cuyo código
   termina en ``_EX`` o ``_EXEMPT`` es exenta, y la exenta y la gravada del
   mismo tipo SAT salen en UNA percepción con los dos importes, como NOI.
3. Con prima de antigüedad (022) o indemnización (025) el SAT exige
   ``TotalSeparacionIndemnizacion`` en ``Percepciones`` y el nodo
   ``SeparacionIndemnizacion``; esas percepciones no cuentan en
   ``TotalSueldos``. La plantilla de Odoo no trae ni el atributo ni el nodo.

Funciones puras (sin Odoo) para probarlas con pytest; ``hr_payslip.py`` les
pasa las líneas del recibo."""

# Tipos de percepción de separación (c_TipoPercepcion): prima por antigüedad,
# pagos por separación, indemnizaciones. No van en TotalSueldos.
TIPOS_SEPARACION = ('022', '023', '025')
# Jubilación (039, 044): no van en TotalSueldos; no se usan en Quimibond.
TIPOS_FUERA_DE_SUELDOS = TIPOS_SEPARACION + ('039', '044')
SUFIJOS_EXENTO = ('_EX', '_EXEMPT')

TIPO_NOMINA_EXTRAORDINARIA = 'E'
PERIODICIDAD_OTRA = '99'


def es_exenta(codigo):
    return bool(codigo) and codigo.upper().endswith(SUFIJOS_EXENTO)


def _r(valor):
    return round(float(valor or 0.0), 2)


def percepciones_finiquito(lineas):
    """Arma ``percepcion_list`` desde las líneas del recibo.

    ``lineas``: dicts con ``codigo`` (de la regla), ``total``, ``tipo``
    (clave SAT del concepto), ``clave`` (``payroll_code`` del concepto) y
    ``concepto`` (nombre), sólo las de concepto tipo percepción.

    Una percepción por tipo SAT y clave de la regla gravada; la exenta se suma
    a la gravada del mismo tipo SAT (si no hay gravada, sale sola con su
    propia clave). Se conserva el orden en que aparecen las líneas. Las de
    total cero no salen."""
    items = []
    orden = {}
    numeradas = list(enumerate(lineas))
    # Primero las gravadas: la exenta se suma a la gravada de su tipo SAT.
    numeradas.sort(key=lambda par: es_exenta(par[1]['codigo']))
    for indice, linea in numeradas:
        total = _r(linea['total'])
        if not total:
            continue
        exenta = es_exenta(linea['codigo'])
        if exenta:
            item = next((it for it in items if it['tipo_percepcion'] == linea['tipo']), None)
        else:
            item = next((it for it in items if (it['tipo_percepcion'], it['clave'])
                         == (linea['tipo'], linea['clave'])), None)
        if item is None:
            item = {'tipo_percepcion': linea['tipo'], 'clave': linea['clave'], 'concepto': linea['concepto'],
                    'importe_gravado': 0.0, 'importe_exento': 0.0}
            items.append(item)
        orden[id(item)] = min(orden.get(id(item), indice), indice)
        campo = 'importe_exento' if exenta else 'importe_gravado'
        item[campo] = _r(item[campo] + total)
    items.sort(key=lambda it: orden[id(it)])
    return items


def totales(percepciones):
    """Totales del nodo ``Percepciones``: sueldos (sin separación ni
    jubilación), separación, gravado, exento y total de percepciones."""
    def suma(items):
        return _r(sum(it['importe_gravado'] + it['importe_exento'] for it in items))
    return {
        'total_sueldos': suma([it for it in percepciones if it['tipo_percepcion'] not in TIPOS_FUERA_DE_SUELDOS]),
        'total_separacion_indemnizacion': suma([it for it in percepciones
                                                if it['tipo_percepcion'] in TIPOS_SEPARACION]),
        'total_gravado': _r(sum(it['importe_gravado'] for it in percepciones)),
        'total_exento': _r(sum(it['importe_exento'] for it in percepciones)),
        'total_percepciones': suma(percepciones),
    }


def separacion_indemnizacion(total_pagado, anios_servicio, salario_diario):
    """Atributos del nodo ``SeparacionIndemnizacion`` (Guía de llenado del
    complemento de nómina 1.2): ``UltimoSueldoMensOrd`` = salario diario × 30;
    ``IngresoAcumulable`` = el menor entre ``TotalPagado`` y el último sueldo;
    ``IngresoNoAcumulable`` = ``TotalPagado`` menos el último sueldo (cero si
    no lo rebasa). ``None`` si no hubo pagos por separación."""
    total_pagado = _r(total_pagado)
    if total_pagado <= 0:
        return None
    ultimo = _r((salario_diario or 0.0) * 30)
    return {
        'total_pagado': '%.2f' % total_pagado,
        'num_anios_servicio': str(int(anios_servicio or 0)),
        'ultimo_sueldo_mens_ord': '%.2f' % ultimo,
        'ingreso_acumulable': '%.2f' % min(total_pagado, ultimo),
        'ingreso_no_acumulable': '%.2f' % max(_r(total_pagado - ultimo), 0.0),
    }


def _sumar(dic, llave, delta):
    if isinstance(dic, dict) and llave in dic:
        try:
            dic[llave] = _r(float(dic[llave] or 0.0) + delta)
        except (TypeError, ValueError):
            pass


def aplicar(cfdi_values, lineas, salario_diario, anios_servicio, dias_pagados):
    """Corrige ``cfdi_values`` de un finiquito. Devuelve el nodo de separación
    (o ``None``) para ``cfdi_values['qb_separacion']``.

    Sólo reescribe la lista de percepciones y sus totales; si el total de
    percepciones cambia contra lo que armó Odoo (no debería: son las mismas
    líneas), se ajustan importe, subtotal y total del comprobante en la
    diferencia, para que el CFDI siga cuadrado."""
    percepciones = percepciones_finiquito(lineas)
    t = totales(percepciones)
    nomina = cfdi_values.get('nomina')
    if isinstance(nomina, dict):
        delta = _r(t['total_percepciones'] - float(nomina.get('total_percepciones') or 0.0))
        nomina['tipo_nomina'] = TIPO_NOMINA_EXTRAORDINARIA
        nomina['num_dias_pagados'] = max(float(dias_pagados or 0.0), 1.0)
        nomina['total_percepciones'] = t['total_percepciones']
    else:
        delta = 0.0
    receptor = cfdi_values.get('nomina_receptor')
    if isinstance(receptor, dict):
        receptor['periodicidad_pago'] = PERIODICIDAD_OTRA
    cfdi_values['percepcion_list'] = percepciones
    nodo = cfdi_values.get('nomina_percepciones')
    if not isinstance(nodo, dict):
        nodo = cfdi_values['nomina_percepciones'] = {}
    nodo['total_sueldos'] = t['total_sueldos']
    nodo['total_gravado'] = t['total_gravado']
    nodo['total_exento'] = t['total_exento']
    separacion = separacion_indemnizacion(t['total_separacion_indemnizacion'], anios_servicio, salario_diario)
    nodo['total_separacion_indemnizacion'] = separacion and separacion['total_pagado']
    if delta:
        _sumar(cfdi_values.get('concepto'), 'valor_unitario', delta)
        _sumar(cfdi_values.get('concepto'), 'importe', delta)
        _sumar(cfdi_values, 'subtotal', delta)
        _sumar(cfdi_values, 'total', delta)
    return separacion
