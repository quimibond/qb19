# -*- coding: utf-8 -*-
"""Pytest puro de la plantilla «Movimientos a la nómina» de NOI (quimibond_nomina 1.54.0,
models/movimientos_noi.py). Filas como las del archivo de vales de la semana 51 que mandó RH
(10-dic-2026)."""
import importlib.util
import os

import pytest

_RUTA = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'quimibond_nomina', 'models',
                     'movimientos_noi.py')
_spec = importlib.util.spec_from_file_location('qb_movimientos_noi', _RUTA)
mov = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mov)

ENC = ['Clave trabajador', 'Per/Ded', 'Núm Per/Ded', 'Núm crédito', 'Aplica Destajo', 'Aplicación',
       'Fecha inicio', 'Fecha fin', 'Monto o fórmula', 'Valor del descuento', 'Monto límite',
       'Monto Acumulado', 'Criterio INFONAVIT']


def fila(clave, monto, tipo='P', num=14.0):
    return [clave, tipo, num, '', 'N', 4.0, 46363.0, 46369.0, monto, '', '', '', '']


def test_orden_referencia():
    refs = ['S-12', 'S-1', 'S-111', 'S-2', 'Q-3', '', 'C-26']
    assert sorted(refs, key=mov.orden_referencia) == ['C-26', 'Q-3', 'S-1', 'S-2', 'S-12', 'S-111', '']
    assert mov.orden_referencia('s-2') == 'S-000002'


def test_referencia():
    assert mov.referencia(12.0, 'S') == 'S-12'
    assert mov.referencia('7', 'Q') == 'Q-7'
    assert mov.referencia('c-026', 'S') == 'C-26'
    assert mov.referencia('', 'S') == ''


def test_plantilla_de_noi():
    filas = [ENC, fila(1.0, 850.0), fila(2.0, 850.0), fila(111.0, 850.0), ['', '', '', '']]
    movs, avisos = mov.leer_movimientos(filas, 'S')
    assert movs == {'vales': {'S-1': 850.0, 'S-2': 850.0, 'S-111': 850.0}}
    assert avisos == []


def test_repetidos_suman_y_otros_conceptos_avisan():
    filas = [['Movimientos'], ENC, fila(5, 400), fila(5.0, '450'), fila(6, 100, 'D', 3), fila(7, '=A1*2')]
    movs, avisos = mov.leer_movimientos(filas, 'S')
    assert movs == {'vales': {'S-5': 850.0}}
    assert len(avisos) == 2
    assert 'D003' in avisos[0] and 'Fila 5' in avisos[0]
    assert 'no es un número' in avisos[1]


def test_csv_minimo_sin_concepto():
    movs, _a = mov.leer_movimientos([['Clave trabajador', 'Monto'], ['3', '$1,200.50']], 'C')
    assert movs == {'vales': {'C-3': 1200.5}}


def test_sin_encabezado():
    with pytest.raises(ValueError):
        mov.leer_movimientos([['a', 'b'], [1, 2]], 'S')
