# -*- coding: utf-8 -*-
"""Pytest puro de la regla de la póliza de cierre (sin Odoo)."""
import importlib.util
import os
from datetime import date

_PATH = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'qb_cierre_anual', 'models', 'regla.py')
_spec = importlib.util.spec_from_file_location('qb_cierre_anual_regla', _PATH)
regla = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(regla)


def calendario(fecha):
    return date(fecha.year, 1, 1)


def _grupo(date_from, date_to, mode, forced_domain=None):
    return {'forced_options': {'date': {'date_from': date_from, 'date_to': date_to, 'mode': mode}},
            'forced_domain': forced_domain or []}


def test_estado_de_resultados_de_un_ano():
    opciones = {'column_groups': {'g0': _grupo('2025-01-01', '2025-12-31', 'range')}}
    assert regla.aplicar(opciones, calendario) == 1
    assert opciones['column_groups']['g0']['forced_domain'] == [
        '|', ('move_id.l10n_mx_closing_move', '=', False), ('date', '<', '2025-01-01')]


def test_rango_de_dos_anos_deja_fuera_los_dos_cierres():
    opciones = {'column_groups': {'g0': _grupo('2024-01-01', '2025-12-31', 'range')}}
    regla.aplicar(opciones, calendario)
    assert ('date', '<', '2024-01-01') in opciones['column_groups']['g0']['forced_domain']


def test_mes_suelto_usa_el_ejercicio_del_mes():
    opciones = {'column_groups': {'g0': _grupo('2025-12-01', '2025-12-31', 'range')}}
    regla.aplicar(opciones, calendario)
    assert ('date', '<', '2025-01-01') in opciones['column_groups']['g0']['forced_domain']


def test_balance_general_usa_el_corte():
    opciones = {'column_groups': {'g0': _grupo(False, '2024-12-31', 'single'),
                                  'g1': _grupo('2025-01-01', '2025-12-31', 'single')}}
    assert regla.aplicar(opciones, calendario) == 2
    assert ('date', '<', '2024-01-01') in opciones['column_groups']['g0']['forced_domain']
    assert ('date', '<', '2025-01-01') in opciones['column_groups']['g1']['forced_domain']


def test_respeta_el_dominio_que_ya_trae_y_no_duplica():
    previo = [('journal_id', '=', 3)]
    opciones = {'column_groups': {'g0': _grupo('2025-01-01', '2025-12-31', 'range', previo)}}
    regla.aplicar(opciones, calendario)
    assert opciones['column_groups']['g0']['forced_domain'][0] == ('journal_id', '=', 3)
    assert regla.aplicar(opciones, calendario) == 0


def test_no_toca_la_balanza_del_mes_13():
    mes13 = [['move_id.l10n_mx_closing_move', '=', True]]
    opciones = {'column_groups': {'g0': _grupo('2025-12-31', '2025-12-31', 'range', mes13)}}
    assert regla.aplicar(opciones, calendario) == 0
    assert opciones['column_groups']['g0']['forced_domain'] == mes13


def test_grupo_sin_fecha_toma_la_del_reporte():
    opciones = {'date': {'date_from': '2026-01-01', 'date_to': '2026-11-30', 'mode': 'range'},
                'column_groups': {'g0': {'forced_options': {}, 'forced_domain': []}}}
    regla.aplicar(opciones, calendario)
    assert ('date', '<', '2026-01-01') in opciones['column_groups']['g0']['forced_domain']


def test_ejercicio_que_no_es_de_calendario():
    def abril(fecha):
        return date(fecha.year if fecha.month >= 4 else fecha.year - 1, 4, 1)
    opciones = {'column_groups': {'g0': _grupo('2026-02-01', '2026-02-28', 'range')}}
    regla.aplicar(opciones, abril)
    assert ('date', '<', '2025-04-01') in opciones['column_groups']['g0']['forced_domain']
