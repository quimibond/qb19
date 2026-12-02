# -*- coding: utf-8 -*-
"""Pytest puro del CFDI de finiquito (quimibond_nomina 1.32.0, models/finiquito_cfdi.py).

El caso base es el finiquito de Ivi Zavala (Q-111) timbrado en la base de
pruebas el 2-dic-2026: Odoo lo mandó como nómina ordinaria y con la prima
vacacional y el aguinaldo exentos como gravados."""
import importlib.util
import os

_RUTA = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'quimibond_nomina', 'models',
                     'finiquito_cfdi.py')
_spec = importlib.util.spec_from_file_location('qb_finiquito_cfdi', _RUTA)
fin = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fin)


def _l(codigo, total, tipo, clave, concepto):
    return {'codigo': codigo, 'total': total, 'tipo': tipo, 'clave': clave, 'concepto': concepto}


IVI = [
    _l('VAC_FIN', 2316.37, '001', 'P01_2', 'Vacaciones'),
    _l('PVAC_FIN_EX', 579.09, '021', 'P21', 'Prima vacacional'),
    _l('AGUI_FIN_EX', 3519.30, '002', 'P02', 'Gratificación Anual (Aguinaldo)'),
    _l('AGUI_FIN_TAX', 1883.13, '002', 'P02', 'Gratificación Anual (Aguinaldo)'),
]


def _cv_odoo():
    """Lo que armó Odoo para el finiquito de Ivi (XML del 2-dic-2026)."""
    return {
        'subtotal': 8297.89, 'descuento': 277.41, 'total': 8020.48,
        'concepto': {'valor_unitario': 8297.89, 'importe': 8297.89, 'descuento': 277.41},
        'nomina': {'tipo_nomina': 'O', 'num_dias_pagados': 15.0, 'total_percepciones': 8297.89},
        'nomina_receptor': {'periodicidad_pago': '04'},
        'nomina_percepciones': {'total_sueldos': 8297.89, 'total_gravado': 8297.89, 'total_exento': 0.0},
        'percepcion_list': [],
    }


def test_exenta_por_codigo():
    assert fin.es_exenta('PVAC_FIN_EX')
    assert fin.es_exenta('PANT_EXEMPT')
    assert not fin.es_exenta('AGUI_FIN_TAX')
    assert not fin.es_exenta('VAC_FIN')


def test_percepciones_de_ivi():
    """Prima vacacional toda exenta; aguinaldo en UNA percepción con su
    exento y su gravado; vacaciones gravadas."""
    res = fin.percepciones_finiquito(IVI)
    assert [(p['tipo_percepcion'], p['clave'], p['importe_gravado'], p['importe_exento']) for p in res] == [
        ('001', 'P01_2', 2316.37, 0.0),
        ('021', 'P21', 0.0, 579.09),
        ('002', 'P02', 1883.13, 3519.30),
    ]


def test_aplicar_ivi():
    cv = _cv_odoo()
    sep = fin.aplicar(cv, IVI, salario_diario=379.80, anios_servicio=1, dias_pagados=0)
    assert sep is None
    assert cv['nomina']['tipo_nomina'] == 'E'
    assert cv['nomina_receptor']['periodicidad_pago'] == '99'
    assert cv['nomina']['num_dias_pagados'] == 1.0
    assert cv['nomina_percepciones'] == {'total_sueldos': 8297.89, 'total_gravado': 4199.50,
                                         'total_exento': 4098.39, 'total_separacion_indemnizacion': None}
    # Mismo total: el comprobante no se mueve.
    assert (cv['subtotal'], cv['total']) == (8297.89, 8020.48)


def test_liquidacion_con_separacion():
    """Prima de antigüedad e indemnización: fuera de TotalSueldos y con nodo
    SeparacionIndemnizacion."""
    lineas = [
        _l('BASIC', 3000.00, '001', 'P01', 'Sueldos'),
        _l('PANT_EXEMPT', 4000.00, '022', 'P22', 'Prima por antigüedad'),
        _l('PANT_TAX', 1000.00, '022', 'P22', 'Prima por antigüedad'),
        _l('INDEM_EXEMPT', 20000.00, '025', 'P25', 'Indemnizaciones'),
        _l('INDEM_TAX', 5000.00, '025', 'P25', 'Indemnizaciones'),
    ]
    cv = {'nomina': {'total_percepciones': 33000.00}, 'nomina_receptor': {}, 'nomina_percepciones': {}}
    sep = fin.aplicar(cv, lineas, salario_diario=400.0, anios_servicio=3.7, dias_pagados=7.5)
    assert cv['nomina']['num_dias_pagados'] == 7.5
    assert cv['nomina_percepciones']['total_sueldos'] == 3000.00
    assert cv['nomina_percepciones']['total_separacion_indemnizacion'] == '30000.00'
    assert sep == {'total_pagado': '30000.00', 'num_anios_servicio': '3', 'ultimo_sueldo_mens_ord': '12000.00',
                   'ingreso_acumulable': '12000.00', 'ingreso_no_acumulable': '18000.00'}


def test_separacion_menor_al_ultimo_sueldo():
    sep = fin.separacion_indemnizacion(5000.0, 1, 400.0)
    assert sep['ingreso_acumulable'] == '5000.00'
    assert sep['ingreso_no_acumulable'] == '0.00'


def test_total_distinto_ajusta_comprobante():
    """Si Odoo armó otro total de percepciones, el comprobante se ajusta en la diferencia."""
    cv = _cv_odoo()
    cv['nomina']['total_percepciones'] = 8300.00
    cv['subtotal'] = 8300.00
    cv['total'] = 8022.59
    cv['concepto']['valor_unitario'] = cv['concepto']['importe'] = 8300.00
    fin.aplicar(cv, IVI, 379.80, 1, 0)
    assert (cv['subtotal'], cv['total'], cv['concepto']['importe']) == (8297.89, 8020.48, 8297.89)


def test_lineas_en_cero_no_salen():
    res = fin.percepciones_finiquito([_l('PVAC_FIN_TAX', 0.0, '021', 'P21', 'Prima vacacional')] + IVI)
    assert [p['tipo_percepcion'] for p in res] == ['001', '021', '002']
