# -*- coding: utf-8 -*-
"""Pytest puro del SDI bimestral (quimibond_nomina 1.50.0, models/sdi_bimestral.py), contra la hoja de RH
«MOD SALARIAL VARIABLES 5o BIMESTRE 2026» (aplica el 1-nov-2026)."""
import importlib.util
import os
from datetime import date

_RUTA = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'quimibond_nomina', 'models',
                     'sdi_bimestral.py')
_spec = importlib.util.spec_from_file_location('qb_sdi_bimestral', _RUTA)
calc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(calc)

INICIO, FIN = date(2026, 9, 1), date(2026, 10, 31)
UMA = 117.31


def factor(dias_aguinaldo, vacaciones, prima):
    return 1 + (dias_aguinaldo + vacaciones * prima) / 365.0


def test_semanal_con_variables_como_rh():
    # Genaro Gerónimo (S-1): 27 años, 30 días de vacaciones, 25 días de aguinaldo y 41 %.
    f = factor(25, 30, 0.41)
    assert round(f, 7) == 1.1021918
    r = calc.calcular(517.13, f, 61, variables=1241.12 + 11118.30, uma=UMA)
    assert r['sdi_nuevo'] == 772.59


def test_semanal_con_incapacidad_divide_entre_menos_dias():
    # Daniel Ramírez (S-3): 18 días de incapacidad → 43 días.
    assert calc.dias_bimestre(INICIO, FIN, date(2011, 8, 16), None, 18) == 43
    r = calc.calcular(489.22, factor(25, 26, 0.41), 43, variables=3057.63, uma=UMA)
    assert r['sdi_nuevo'] == 608.12


def test_quincenal_toluca():
    # Flores Vázquez (Q-4): 24 años, 28 días de vacaciones, 16 días y 25 %.
    r = calc.calcular(402.14, factor(16, 28, 0.25), 61, variables=6635.31, uma=UMA)
    assert r['sdi_nuevo'] == 536.26


def test_tope_25_uma():
    r = calc.calcular(2787.64, factor(16, 14, 0.25), 61, uma=UMA)
    assert r['topado'] and r['sdi_nuevo'] == 2932.75


def test_recibos_por_mayoria_de_dias():
    assert calc.recibo_en_bimestre(date(2026, 8, 31), date(2026, 9, 6), INICIO, FIN)       # 6 de 7 en sep
    assert not calc.recibo_en_bimestre(date(2026, 8, 24), date(2026, 8, 30), INICIO, FIN)
    assert calc.recibo_en_bimestre(date(2026, 10, 26), date(2026, 11, 1), INICIO, FIN)     # 6 de 7 en oct
    assert not calc.recibo_en_bimestre(date(2026, 11, 2), date(2026, 11, 8), INICIO, FIN)
    assert calc.recibo_en_bimestre(date(2026, 10, 16), date(2026, 10, 31), INICIO, FIN)


def test_dias_con_alta_y_baja():
    assert calc.dias_bimestre(INICIO, FIN) == 61
    assert calc.dias_bimestre(INICIO, FIN, date(2026, 9, 23)) == 39
    assert calc.dias_bimestre(INICIO, FIN, date(2020, 1, 1), date(2026, 9, 17)) == 17
    assert calc.dias_bimestre(INICIO, FIN, date(2026, 11, 2)) == 0


def test_excedente_de_premios_integra():
    # SDI 400 × 61 días × 10 % = 2,440 de tope por premio; asistencia 3,000 → excedente 560.
    r = calc.calcular(380.0, 1.0521, 61, premios={'PA': 3000.0, 'PP': 1000.0}, sbc_vigente=400.0, uma=UMA)
    assert r['excedente_premios'] == 560.0
    assert r['sdi_nuevo'] == round(380.0 * 1.0521 + 560.0 / 61, 2)


def test_premios_dentro_del_tope_no_integran():
    r = calc.calcular(380.0, 1.0521, 61, premios={'PA': 2000.0}, sbc_vigente=400.0, uma=UMA)
    assert r['excedente_premios'] == 0.0 and r['sdi_nuevo'] == round(380.0 * 1.0521, 2)


def test_despensa_arriba_del_40_por_ciento_de_la_uma():
    tope = round(0.40 * UMA * 61, 2)          # 2,862.36
    assert calc.calcular(380.0, 1.0521, 61, despensa=1700.0, uma=UMA)['excedente_despensa'] == 0.0
    assert calc.calcular(380.0, 1.0521, 61, despensa=3000.0, uma=UMA)['excedente_despensa'] == round(3000 - tope, 2)


def test_bimestre_que_cerro():
    assert calc.bimestre_de(date(2026, 11, 5)) == (2026, 5)
    assert calc.bimestre_de(date(2027, 1, 5)) == (2026, 6)
    assert calc.bimestre_de(date(2027, 3, 5)) == (2027, 1)
