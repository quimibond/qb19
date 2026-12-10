# -*- coding: utf-8 -*-
"""Pytest puro del lector de libros de calidad (Odoo Spreadsheet → mediciones por rollo)."""
import importlib.util
import os
from datetime import date

_PATH = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'qb_calidad_drive', 'models', 'libro.py')
_spec = importlib.util.spec_from_file_location('qb_libro_calidad', _PATH)
lector = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(lector)

CAPTURA = {
    'A1': 'ESPECIFICACION DE TELA ACONDICIONADA', 'E1': 'ROLLO / LOTE',
    'B2': 'UNIDAD', 'C2': 'METODO', 'D2': 'SPEC', 'E2': 'RENDIMIENTO',
    'A3': 'PESO', 'B3': 'gr/m2', 'C3': 'MT001', 'D3': '38 +5/-3', 'E3': '1', 'E4': '2',
    'A5': 'ESPESOR', 'B5': 'in', 'C5': 'MT003', 'D5': '0.0095 +0.0015/-0.0015', 'E5': '1',
    'A6': 'ENGOGIMIENTO LARGO\n10x10 cm (200°C x 3 min)', 'D6': 'MÁX -3', 'E6': '1',
    'A8': 'DATOS', 'C8': 'FECHA', 'E8': '1', 'C9': '# ORDEN', 'E9': '1', 'C10': '# ROLLO', 'E10': '1',
    'C11': 'EVENTO', 'F11': '1', 'G11': '2', 'H11': '3',
    'F3': '39', 'F4': '41', 'F5': '0,0101', 'F8': '46000', 'F9': 'MO/00123', 'F10': '00012-0001',
    'G3': '=AVERAGE(F3:F4)', 'H6': '-2.5', 'H8': '4/12/2026',
}


def _data(celdas=None):
    return {'sheets': [{'id': 's1', 'name': 'SPECS', 'cells': {}},
                       {'id': 's2', 'name': 'CAPTURA LAB', 'cells': dict(CAPTURA if celdas is None else celdas)}]}


def test_especificacion():
    assert lector.especificacion('38 +5/-3') == (38.0, 35.0, 43.0)
    assert lector.especificacion('0.6 +0.05/-0.05') == (0.6, 0.55, 0.65)
    assert lector.especificacion('260 +50/ -50') == (260.0, 210.0, 310.0)
    # Un solo lado, por valor absoluto (Dirección, 10-dic-2026)
    assert lector.especificacion('MÁX -3') == (None, -3.0, 3.0)
    assert lector.especificacion('MIN 40') == (None, 40.0, None)
    assert lector.especificacion('Mín. 67') == (None, 67.0, None)
    assert lector.especificacion('170 +/-') == (None, None, None)


def test_lee_caracteristicas_y_rollos():
    libro = lector.leer(_data())
    cars, rollos = lector.leer_captura(libro.hoja('captura lab'))
    assert [c['nombre'] for c in cars] == ['PESO', 'ESPESOR', 'ENGOGIMIENTO LARGO']
    assert cars[0]['renglones'] == [2, 3]
    assert (cars[0]['minimo'], cars[0]['maximo']) == (35.0, 43.0)
    # columna G solo trae una fórmula: no es medición
    assert [r['evento'] for r in rollos] == [1, 3]
    r1 = rollos[0]
    assert r1['valores'] == {'PESO': [39.0, 41.0], 'ESPESOR': [0.0101]}
    assert r1['orden'] == 'MO/00123' and r1['rollo'] == '00012-0001'
    assert r1['fecha'] == date(2025, 12, 9)
    assert rollos[1]['fecha'] == date(2026, 12, 4)
    assert rollos[1]['valores'] == {'ENGOGIMIENTO LARGO': [-2.5]}


def test_revisiones_actualizan_borran_y_deshacen():
    revs = [
        {'type': 'REMOTE_REVISION', 'nextRevisionId': 'a',
         'commands': [{'type': 'UPDATE_CELL', 'sheetId': 's2', 'col': 6, 'row': 2, 'content': '37'}]},
        {'type': 'REMOTE_REVISION', 'nextRevisionId': 'b',
         'commands': [{'type': 'UPDATE_CELL', 'sheetId': 's2', 'col': 5, 'row': 2, 'content': '100'}]},
        {'type': 'REVISION_UNDONE', 'undoneRevisionId': 'b'},
        {'type': 'REMOTE_REVISION', 'nextRevisionId': 'c',
         'commands': [{'type': 'DELETE_CONTENT', 'sheetId': 's2',
                       'target': [{'left': 7, 'right': 7, 'top': 0, 'bottom': 20}]}]},
    ]
    libro = lector.leer(_data(), revs)
    _, rollos = lector.leer_captura(libro.hoja('CAPTURA LAB'))
    assert [r['evento'] for r in rollos] == [1, 2]
    assert rollos[0]['valores']['PESO'] == [39.0, 41.0]   # la revisión b se deshizo
    assert rollos[1]['valores'] == {'PESO': [37.0]}


def test_insertar_y_quitar_columnas():
    revs = [{'type': 'REMOTE_REVISION', 'nextRevisionId': 'a', 'commands': [
        {'type': 'ADD_COLUMNS_ROWS', 'sheetId': 's2', 'dimension': 'COL', 'base': 4, 'quantity': 2,
         'position': 'after'},
        {'type': 'REMOVE_COLUMNS_ROWS', 'sheetId': 's2', 'dimension': 'COL', 'elements': [5, 6]},
        {'type': 'ADD_COLUMNS_ROWS', 'sheetId': 's2', 'dimension': 'ROW', 'base': 0, 'quantity': 1,
         'position': 'before'},
    ]}]
    libro = lector.leer(_data(), revs)
    celdas = libro.hoja('CAPTURA LAB')
    assert celdas[(5, 3)] == '39'      # F3 bajó a F4
    cars, rollos = lector.leer_captura(celdas)
    assert cars[0]['renglones'] == [3, 4]
    assert rollos[0]['valores']['PESO'] == [39.0, 41.0]
    assert not libro.avisos


def test_celdas_en_formato_antiguo_y_comando_desconocido():
    data = {'sheets': [{'id': 's2', 'name': 'CAPTURA LAB', 'cells': {
        'A1': {'content': 'PESO'}, 'D1': {'content': '10 +1/-1'}, 'E1': {'content': '1'}, 'F1': {'content': '10.5'}}}]}
    libro = lector.leer(data, [{'type': 'REMOTE_REVISION', 'nextRevisionId': 'x',
                                'commands': [{'type': 'SORT_CELLS', 'sheetId': 's2'}]}])
    cars, rollos = lector.leer_captura(libro.hoja('CAPTURA LAB'))
    assert rollos[0]['valores'] == {'PESO': [10.5]}
    assert libro.avisos == ['SORT_CELLS']


def test_columnas_a1():
    assert lector.col_a_letras(0) == 'A' and lector.col_a_letras(25) == 'Z' and lector.col_a_letras(26) == 'AA'
    assert lector.desde_a1('AA10') == (26, 9)
