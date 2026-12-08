# -*- coding: utf-8 -*-
"""Pytest puro de los préstamos internos (quimibond_nomina 1.45.0, models/prestamos_calculo.py)."""
import importlib.util
import os
from datetime import date

_RUTA = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'quimibond_nomina', 'models',
                     'prestamos_calculo.py')
_spec = importlib.util.spec_from_file_location('qb_prestamos_calculo', _RUTA)
calc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(calc)


def test_numero_de_periodo_semanal():
    # Viernes 4, 11 y 18 de diciembre de 2026 desde el lunes 30 de noviembre.
    assert calc.numero_de_periodo('weekly', date(2026, 11, 30), date(2026, 12, 4)) == 1
    assert calc.numero_de_periodo('weekly', date(2026, 11, 30), date(2026, 12, 18)) == 3
    assert calc.numero_de_periodo('weekly', date(2026, 12, 5), date(2026, 12, 4)) == 0


def test_numero_de_periodo_quincenal():
    assert calc.numero_de_periodo('bi-weekly', date(2026, 12, 1), date(2026, 12, 15)) == 1
    assert calc.numero_de_periodo('bi-weekly', date(2026, 12, 1), date(2026, 12, 31)) == 2
    assert calc.numero_de_periodo('bi-weekly', date(2026, 12, 1), date(2027, 1, 31)) == 4
    assert calc.numero_de_periodo('bi-weekly', date(2026, 12, 16), date(2026, 12, 15)) == 0


def test_cada_n_nominas():
    # Una sí y una no, empezando por la primera.
    assert [calc.toca_descontar('cada_n', 2, n, 1, 4) for n in (1, 2, 3, 4)] == [True, False, True, False]
    assert [calc.toca_descontar('cada_n', 3, n, 1, 4) for n in (1, 2, 3, 4)] == [True, False, False, True]


def test_primera_y_ultima_del_mes():
    assert calc.toca_descontar('primera_mes', 0, 5, 1, 4)
    assert not calc.toca_descontar('primera_mes', 0, 6, 2, 4)
    assert calc.toca_descontar('ultima_mes', 0, 7, 5, 5)
    assert not calc.toca_descontar('ultima_mes', 0, 7, 4, 5)


def test_no_empieza_antes_de_su_fecha():
    assert not calc.toca_descontar('cada', 1, 0, 1, 4)


def test_cuota_no_pasa_del_saldo():
    assert calc.cuota(500, 2800) == 500
    assert calc.cuota(500, 300) == 300
    assert calc.cuota(500, 0) == 0


def test_repartir_en_orden():
    assert calc.repartir(700, [('a', 500), ('b', 500)]) == [('a', 500), ('b', 200)]
    assert calc.repartir(300, [('a', 500), ('b', 500)]) == [('a', 300)]
    assert calc.repartir(0, [('a', 500)]) == []
