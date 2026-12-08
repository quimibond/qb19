# -*- coding: utf-8 -*-
"""Pytest puro de la revisión de contratos (quimibond_nomina 1.42.0, models/revision_contratos.py)."""
import importlib.util
import os
from datetime import date

_RUTA = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'quimibond_nomina', 'models',
                     'revision_contratos.py')
_spec = importlib.util.spec_from_file_location('qb_revision_contratos', _RUTA)
rev = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rev)

P2027 = {'fecha': date(2027, 1, 1), 'minimo': 348.12, 'jornada_max': 48}

COMPLETO = {
    'salario_diario': 400.0, 'sdi': 421.0, 'factor_minimo': 1.0521, 'tasa_tiempo': 1.0, 'horas_semana': 48,
    'tipo_contrato_codigo': '01', 'regimen': '02', 'jornada': '01', 'registro_patronal': 'C-675994510-1',
    'nss': '26230710506', 'curp': 'ZAQI070528MMCVNVA2', 'rfc': 'ZAQI070528HJ5', 'referencia': 'Q-111',
    'fin_contrato': None,
}


def codigos(c, p=P2027):
    return {h['codigo'] for h in rev.revisar(c, p)}


def test_contrato_en_regla_no_sale():
    assert codigos(COMPLETO) == set()


def test_salario_minimo_2027():
    c = dict(COMPLETO, salario_diario=round(2322.60 / 7, 2), sdi=500)
    h = [x for x in rev.revisar(c, P2027) if x['codigo'] == 'salario_minimo'][0]
    assert h['actual'] == 331.8 and h['esperado'] == 348.12 and h['gravedad'] == 'error'
    # Con el mínimo de 2026 cumple.
    assert 'salario_minimo' not in codigos(c, dict(P2027, minimo=315.04))


def test_minimo_proporcional_en_medio_tiempo():
    # Q-130, medio tiempo: 160.19 diarios cumple con la mitad del mínimo 2026 (157.52), no con la de 2027 (174.06).
    c = dict(COMPLETO, salario_diario=round(2402.91 / 15, 2), tasa_tiempo=0.5, sdi=500)
    assert 'salario_minimo' not in codigos(c, dict(P2027, minimo=315.04))
    h = [x for x in rev.revisar(c, P2027) if x['codigo'] == 'salario_minimo'][0]
    assert h['esperado'] == 174.06 and 'proporcional' in h['detalle']


def test_sdi_menor_y_sin_sdi():
    assert 'sdi_menor' in codigos(dict(COMPLETO, sdi=400.0))
    sin = [x for x in rev.revisar(dict(COMPLETO, sdi=0), P2027) if x['codigo'] == 'sdi_menor'][0]
    assert sin['esperado'] == round(400 * 1.0521, 2)


def test_jornada_y_contrato_vencido():
    assert 'jornada' in codigos(dict(COMPLETO, horas_semana=50))
    assert 'jornada' in codigos(COMPLETO, dict(P2027, jornada_max=40))
    assert 'contrato_vencido' in codigos(dict(COMPLETO, fin_contrato=date(2026, 12, 31)))


def test_datos_sat():
    h = rev.revisar(dict(COMPLETO, tipo_contrato_codigo='MT', regimen='99', nss='123'), P2027)
    assert len(h) == 1 and h[0]['codigo'] == 'datos_sat'
    assert 'tipo de contrato' in h[0]['detalle'] and 'régimen' in h[0]['detalle'] and 'NSS' in h[0]['detalle']


def test_filtrar_revisiones():
    c = dict(COMPLETO, salario_diario=300.0, sdi=0, regimen='99')
    assert {h['codigo'] for h in rev.revisar(c, P2027, {'salario_minimo'})} == {'salario_minimo'}
    assert [o[0] for o in rev.opciones()] == ['salario_minimo', 'sdi_menor', 'jornada', 'contrato_vencido',
                                              'datos_sat']


def test_sdi_topado_a_25_uma_no_sale():
    # C-34: SD 2,787.65 × 1.0534 = 2,936.51, pero el SDI se topa a 25 UMA (2,932.75).
    c = dict(COMPLETO, salario_diario=2787.65, sdi=2932.75, factor_minimo=1.053425)
    assert 'sdi_menor' not in codigos(c, dict(P2027, tope_sdi=2932.75))


def test_factor_sin_redondear_no_da_centavos_falsos():
    # Q-11: 639.09 × 1.0602739… = 677.61 (con 1.0603 salía 677.63 y marcaba de más).
    c = dict(COMPLETO, salario_diario=639.09, sdi=677.61, factor_minimo=1 + (16 + 22 * 0.25) / 365)
    assert 'sdi_menor' not in codigos(c, dict(P2027, minimo=315.04))
