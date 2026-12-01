# -*- coding: utf-8 -*-
"""Pytest puro de la propuesta de fechas de pago (sin Odoo)."""
import importlib.util
import os
from datetime import date

_PATH = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'qb_flujo_efectivo', 'models',
                     'programa.py')
_spec = importlib.util.spec_from_file_location('qb_flujo_programa', _PATH)
prog = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(prog)


def test_paga_completas_en_la_primera_semana_que_alcanza():
    saldos = [100, 150, 300, 300]
    asig, final = prog.proponer(saldos, [{'id': 'a', 'importe': 120}, {'id': 'b', 'importe': 100}])
    assert asig == {'a': 1, 'b': 2}
    assert final == [100, 30, 80, 80]


def test_cuida_las_semanas_siguientes():
    # pagar en la semana 0 dejaría negativa la 2 (aguinaldo)
    asig, _ = prog.proponer([500, 500, 50, 400], [{'id': 'a', 'importe': 100}])
    assert asig == {'a': 3}


def test_sin_brincar_ninguna():
    # la vieja no cabe nunca: la chica de atrás tampoco se programa
    asig, final = prog.proponer([100, 100], [{'id': 'vieja', 'importe': 500}, {'id': 'chica', 'importe': 10}])
    assert asig == {'vieja': None, 'chica': None}
    assert final == [100, 100]


def test_nunca_antes_que_la_de_adelante_ni_antes_de_vencer():
    asig, _ = prog.proponer([10, 200, 400], [{'id': 'a', 'importe': 150}, {'id': 'b', 'importe': 5},
                                             {'id': 'c', 'importe': 5, 'desde': 2}])
    assert asig == {'a': 1, 'b': 1, 'c': 2}


def test_respeta_el_saldo_minimo():
    asig, _ = prog.proponer([300, 300], [{'id': 'a', 'importe': 250}], minimo=100)
    assert asig == {'a': None}


def test_dia_de_pago():
    assert prog.dia_de_pago((date(2026, 12, 1), date(2026, 12, 6))) == date(2026, 12, 4)   # viernes
    assert prog.dia_de_pago((date(2026, 12, 5), date(2026, 12, 6))) == date(2026, 12, 5)   # ya pasó
    assert prog.dia_de_pago((date(2026, 12, 7), date(2026, 12, 13)), 0) == date(2026, 12, 7)
