# -*- coding: utf-8 -*-
"""Pytest puro de qb_calidad_mediciones/models/calculos.py.

Los casos de lote y de especificación son los que se vieron el 10-dic-2026 en los libros de Drive y en producción:
orden «20023-J» del libro de WJ042Q22JNN160 → lote «20023 J2»; ficha 160 cm contra «1.6 +0.05/-0.02» del libro de
Inspección. Las series de control son inventadas para la prueba."""
import importlib.util
import os

import pytest

_PATH = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'qb_calidad_mediciones', 'models',
                     'calculos.py')
_spec = importlib.util.spec_from_file_location('qb_calidad_mediciones_calculos', _PATH)
calc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(calc)


@pytest.mark.parametrize('texto, esperado', [
    ('20023-J', ('20023', 'J')),
    ('20023 J', ('20023', 'J')),
    ('d2806-j', ('D2806', 'J')),
    ('19046', ('19046', None)),
    ('', (None, None)),
    ('sin orden', (None, None)),
])
def test_partir_orden(texto, esperado):
    assert calc.partir_orden(texto) == esperado


def test_lote_de_la_orden():
    assert calc.lote_de_la_orden('20023 J2', '20023', 'J')
    assert calc.lote_de_la_orden('20023J1', '20023', 'J')
    assert calc.lote_de_la_orden('D1565J2', 'D1565', 'J')
    assert not calc.lote_de_la_orden('20023 H28', '20023', 'J')
    assert not calc.lote_de_la_orden('200231 J2', '20023', 'J')   # otro folio que empieza igual
    assert not calc.lote_de_la_orden('20023', '20023', 'J')        # sin letra ni número
    assert calc.lote_de_la_orden('20023 T2', '20023', None)
    assert not calc.lote_de_la_orden('20023 J2', None, 'J')


def test_fuera_de_control_limite_y_racha():
    base = [10.0, 10.2, 9.8, 10.1, 9.9] * 4          # 20 puntos alrededor de 10
    assert calc.fuera_de_control(base[:19], [18]) == {}  # menos de 20: no se calcula
    valores = base + [13.0]
    assert calc.fuera_de_control(valores, [20]) == {20: ['limite']}
    arriba = base + [10.15] * 7
    res = calc.fuera_de_control(arriba, list(range(20, 27)))
    assert res == {26: ['racha']}


def test_resumen_dictamen():
    r = calc.resumen([40.0, 42.0, 44.0], 37.0, 47.0)
    assert (r['n'], r['minimo'], r['maximo'], r['media'], r['dictamen']) == (3, 40.0, 44.0, 42.0, 'conforme')
    r = calc.resumen([1.71, 1.72], 1.58, 1.65)
    assert (r['fuera'], r['dictamen']) == (2, 'no_conforme')
    assert calc.resumen([-2.0, -1.0], None, None)['dictamen'] == 'sin_tolerancia'
    assert calc.resumen([], 1, 2)['dictamen'] == 'sin_datos'


def test_factor_unidad():
    assert calc.factor_unidad('cm', 'm') == pytest.approx(0.01)
    assert calc.factor_unidad('in', 'mm') == pytest.approx(25.4)
    assert calc.factor_unidad('g/m2', 'gr/m2') == 1.0
    assert calc.factor_unidad('%', 'cm') is None


def test_comparar_ficha_ancho_wj042():
    ficha = {'nominal': 160.0, 'mas': 0.0, 'menos': 0.0, 'unidad': 'cm'}
    r = calc.comparar_ficha('m', 1.6, 1.58, 1.65, ficha)
    assert r['estado'] == 'igual'          # sin tolerancia en la ficha: solo se compara el nominal
    assert r['nominal'] == pytest.approx(1.6)
    ficha = {'nominal': 160.0, 'mas': 3.0, 'menos': 3.0, 'unidad': 'cm'}
    r = calc.comparar_ficha('m', 1.6, 1.58, 1.65, ficha)
    assert r['estado'] == 'distinta'
    assert (r['lie'], r['lse']) == (pytest.approx(1.57), pytest.approx(1.63))


def test_comparar_ficha_otros_estados():
    assert calc.comparar_ficha('m', 1.6, 1.58, 1.65, None)['estado'] == 'sin_ficha'
    assert calc.comparar_ficha('m', 1.6, 1.58, 1.65, {'nominal': 0.0, 'unidad': 'cm'})['estado'] == 'sin_ficha'
    assert calc.comparar_ficha('%', 1.6, 1.58, 1.65, {'nominal': 5.0, 'unidad': 'cm'})['estado'] == 'no_comparable'
    r = calc.comparar_ficha('%', None, None, None, {'nominal': -3.0, 'unidad': '%'})
    assert r['estado'] == 'sin_tolerancia_libro' and r['nominal'] == -3.0


def test_campos_ficha_sinonimos():
    assert calc.campos_ficha('ENGOGIMIENTO LARGO')[0] == 'encogimiento_largo'
    assert calc.campos_ficha('ANCHO DE TELA')[0] == 'ancho_acabado'
    assert calc.campos_ficha('NO PASADAS') is None


def test_rendimiento_como_el_libro():
    # Libro de Rama de WJ042Q22JNN160, rollo 20023-J 1: peso 42.5 (promedio de 4), ancho 1.72 → 13.68 m/kg.
    assert calc.rendimiento(42.5, 1.72) == pytest.approx(13.68, abs=0.005)
    assert calc.rendimiento(0, 1.7) is None


def test_limites_un_lado():
    # «MIN 40» se guarda 40 / 0; «MÁX -3» se guarda −3 / 3 (qb_calidad_drive 1.0.3).
    assert calc.limites(40.0, 0.0) == (40.0, None)
    assert calc.limites(-3.0, 3.0) == (-3.0, 3.0)
    assert calc.limites(0.0, 0.0) == (None, None)
    assert calc.limites(1.58, 1.65) == (1.58, 1.65)
    assert calc.texto_limites(40.0, None) == '≥ 40'
    assert calc.texto_limites(None, None) == ''


def test_resumen_con_minimo():
    res = calc.resumen([41, 45, 39], 40.0, None)
    assert res['fuera'] == 1 and res['dictamen'] == 'no_conforme'
    assert calc.resumen([41, 45], 40.0, None)['dictamen'] == 'conforme'
    assert calc.resumen([41], None, None)['dictamen'] == 'sin_tolerancia'


# Ancho de tela relajada de la ficha (Ventas, 10-dic-2026: el libro mide la tela relajada; el de venta es el del código).
@pytest.mark.parametrize('nombre, esperado', [
    ('ANCHO DE TELA', True), ('ANCHO DE TELA · RAMA', True), ('ANCHO DE TELA RELAJADA', True),
    ('Ancho de tela relajada · rama', True), ('ENCOGIMIENTO ANCHO', False), ('ELONGACION ANCHO', False),
    ('', False), (None, False),
])
def test_es_ancho_de_tela(nombre, esperado):
    assert calc.es_ancho_de_tela(nombre) is esperado


def test_limites_spec_ficha():
    # WJ042Q22JNT160 en producción: 1.71 m +0.03 / −0.025.
    assert calc.limites_spec_ficha('tol', 1.71, 0.03, 0.025) == (1.71, 1.685, 1.74)
    assert calc.limites_spec_ficha('tol', 1.67, 0.02, 0.02) == (1.67, 1.65, 1.69)
    assert calc.limites_spec_ficha('tol', 100, 2, 1, en_pct=True) == (100, 99.0, 102.0)
    assert calc.limites_spec_ficha('range', 0, 0, 0, minimo=1.6, maximo=1.7) == (1.65, 1.6, 1.7)
    assert calc.limites_spec_ficha('max', 0, 0, 0, maximo=1.8) == (None, None, 1.8)
    assert calc.limites_spec_ficha('min', 0, 0, 0, minimo=1.6) == (None, 1.6, None)
    # Sin tolerancia no hay límite: no se inventa.
    assert calc.limites_spec_ficha('tol', 1.72, 0, 0) == (None, None, None)
    assert calc.limites_spec_ficha('range', 0, 0, 0) == (None, None, None)


def test_texto_especificacion_se_lee_igual():
    import importlib.util as iu
    ruta = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'qb_calidad_drive', 'models', 'libro.py')
    spec = iu.spec_from_file_location('qb_calidad_drive_libro', ruta)
    libro = iu.module_from_spec(spec)
    spec.loader.exec_module(libro)
    texto = calc.texto_especificacion(1.71, 1.685, 1.74)
    assert texto == '1.71 +0.03/-0.025'
    assert libro.especificacion(texto) == (1.71, 1.685, 1.74)
    assert calc.texto_especificacion(None, 1.6, None) == 'MIN 1.6'
    assert calc.texto_especificacion(None, None, None) == ''
