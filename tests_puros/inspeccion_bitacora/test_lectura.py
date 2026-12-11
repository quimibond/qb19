# -*- coding: utf-8 -*-
"""Pytest puro de qb_inspeccion_bitacora/models/lectura.py.

Los encabezados y los ejemplos de renglones son los del Excel real «FORMATOS DE INSPECCION 2026.xlsx» (10-dic-2026) y
«Copia de FORMATOS DE INSPECCIÓN 2024-2026.xlsx»; los libros de la prueba se arman en memoria."""
import datetime as dt
import importlib.util
import io
import os

import openpyxl
import pytest

_PATH = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'qb_inspeccion_bitacora', 'models',
                     'lectura.py')
_spec = importlib.util.spec_from_file_location('qb_inspeccion_bitacora_lectura', _PATH)
lec = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(lec)

ENC = ('ARTICULO', 'ASTERISCO', 'CLAVE', 'MTS', 'KG', 'LOTE', 'LETRA', 'ROLLO', 'DEFECTO', 'FOLIO', 'DIA')
D = dt.datetime(2026, 12, 3)


def _libro(hojas):
    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    for nombre, filas in hojas.items():
        ws = wb.create_sheet(nombre)
        for f in filas:
            ws.append(list(f))
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


@pytest.mark.parametrize('clave, esperado', [
    (590, 'primera'), ('590', 'primera'), ('590D', 'desperdicio'), ('590F', 'fe'), ('590s', 'segunda'),
    ('590X', None), (None, 'primera'),
])
def test_calidad(clave, esperado):
    assert lec.calidad(clave) == esperado


@pytest.mark.parametrize('lote, esperado', [
    ('21118 J', '21118-J'), ('D2791 J', 'D2791-J'), ('19152-j', '19152-J'), ('21118 J1', '21118-J'),
    ('P5011', None), ('ORI-004-25', None), ('2840', None), ('', None), (None, None),
])
def test_orden(lote, esperado):
    assert lec.orden(lote) == esperado


def test_articulo_y_defectos():
    assert lec.articulo('WJ045Q22JNT160*') == 'WJ045Q22JNT160'
    assert lec.articulo('wj045q22jnt160.. ') == 'WJ045Q22JNT160'
    assert lec.defectos('IDR AGU, mda IDR 010') == ['IDR', 'AGU', 'MDA']
    assert lec.defectos(None) == []


def test_lecturas_y_copias_para_imprimir():
    filas = [ENC,
             ('WJ045Q22JNT160*', '*', '590D', 99, 7.1, '21561 J', 7, 7, 'IDR AGU MDA OMC', 65118, D),
             ('WJ042Q22JNT160', '*', 231, 448, 30.2, '21473 J', None, 12, None, 65115, D),
             ('WJ042Q22JNT160', '*', 231, 448, 30.2, '21473 J', None, 12, None, 65115, D),  # idéntico: otra llave
             ('#N/A', None, '010-AGU', None, None, None, None, None, None, None, None),
             ('WJ042Q22JNT160', '*', 231, 445, 30.7, '21473 J', None, 11, None, 65115, dt.datetime(1900, 1, 3)),
             (None,) * 11]
    contenido = _libro({'Hoja3': [ENC, filas[1]], 'Lecturas (2)': filas})
    res = lec.leer_archivo(contenido)
    assert res['hojas'] == ['Lecturas (2)']  # las copias para imprimir no se leen
    rollos = res['rollos']
    assert len(rollos) == 3
    assert rollos[0]['calidad'] == 'desperdicio' and rollos[0]['orden'] == '21561-J'
    assert rollos[0]['defectos'] == ['IDR', 'AGU', 'MDA', 'OMC'] and rollos[0]['fecha'] == D.date()
    assert rollos[1]['llave'] != rollos[2]['llave'] and rollos[1]['llave'].split('#')[0] == rollos[2]['llave'].split('#')[0]
    assert sorted(d['motivo'].split(' (')[0] for d in res['descartados']) == ['fecha inválida', 'sin artículo']
    # Leer otra vez el mismo archivo da las mismas llaves (así no se duplica).
    assert [r['llave'] for r in lec.leer_archivo(contenido)['rollos']] == [r['llave'] for r in rollos]


def test_folios_consecutivo():
    enc = ('FOLIO', 'Clave ', 'ARTICULO', 'LOTE  ', 'CANTIDAD', None, None, None, None, 'FECHA', None,
           'ESTIRAMIENTO/ENCOGIMIENTO')
    f1 = (53868, None, 'WNS403266BL152', 'P4102-D', '1068/1350', None, None, None, None, dt.datetime(2024, 1, 3),
          None, 95)
    f2 = (53870, None, 'WJ042Q22JNT160', '18871 J', 1365, None, None, None, None, dt.datetime(2024, 1, 3), None, -90)
    vacio = (53871, None, '#N/A', None, None, None, None, None, None, None, None, None)
    res = lec.leer_archivo(_libro({'CONSECUTIVO 2024 (2)': [enc, f1], 'CONSECUTIVO 2024': [enc, f1, f2, vacio]}))
    assert res['rollos'] == []
    folios = {f['folio']: f for f in res['folios']}
    assert set(folios) == {53868, 53870}
    assert folios[53868]['cantidad'] == '1068/1350' and folios[53868]['metros'] is None
    assert folios[53870]['metros'] == 1365 and folios[53870]['orden'] == '18871-J'
    assert folios[53870]['estiramiento'] == -90
