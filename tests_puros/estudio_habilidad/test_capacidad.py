# -*- coding: utf-8 -*-
"""Pytest puro del estudio de habilidad del SGI contra el de Calidad.

Los valores esperados son los que calcula el formato F-IT-P-C14-02-01 (pestañas PESO y ESPESOR del libro
«WJ042Q22JNN160 RAMA.» de Calidad, 35 rollos de jun–ago 2026, elaborado por Eduardo Santiago el
3-nov-2026). Los datos son los promedios por rollo de la pestaña PROMEDIOS de ese libro."""
import importlib.util
import os

import pytest

_PATH = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'quimibond_sgi', 'models',
                     'sgi_capability.py')
_spec = importlib.util.spec_from_file_location('sgi_capability', _PATH)
cap = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cap)

PESO = [42.5, 41.375, 41.5, 41.125, 40.625, 40.75, 40.4, 42.4, 41.275, 41.975, 40.25, 41.05, 39.8, 41, 41.55,
        41.8, 41.475, 40.85, 39.775, 41.625, 37.075, 41.9, 41.4, 42.15, 43.31, 41.25, 41.675, 41.575, 41.825,
        41.5, 42.275, 42.825, 43.625, 42.025, 43.15]
ESPESOR = [0.3975, 0.395, 0.4075, 0.4, 0.395, 0.385, 0.39, 0.405, 0.395, 0.405, 0.3925, 0.3975, 0.39, 0.395,
           0.3925, 0.4075, 0.39, 0.405, 0.3975, 0.415, 0.3725, 0.405, 0.4025, 0.4075, 0.415, 0.4, 0.3975,
           0.4075, 0.395, 0.4, 0.4025, 0.4, 0.4125, 0.395, 0.4075]


def test_peso_igual_que_calidad():
    r = cap.capacidad(PESO, 37.0, 47.0)
    assert r['n'] == 35
    assert r['media'] == pytest.approx(41.44742857, abs=1e-6)
    assert r['sd'] == pytest.approx(1.17096452, abs=1e-6)
    assert r['sd_dentro'] == pytest.approx(0.93528369, abs=1e-6)
    assert r['pp'] == pytest.approx(1.42332807, abs=1e-6)
    assert r['ppk'] == pytest.approx(1.26602999, abs=1e-6)
    assert r['cp'] == pytest.approx(1.78199052, abs=1e-6)
    assert r['cpk'] == pytest.approx(1.58505511, abs=1e-6)


def test_espesor_igual_que_calidad():
    r = cap.capacidad(ESPESOR, 0.34, 0.44)
    assert r['pp'] == pytest.approx(1.92288571, abs=1e-6)
    assert r['ppk'] == pytest.approx(1.56303138, abs=1e-6)
    assert r['cp'] == pytest.approx(1.75123288, abs=1e-6)
    assert r['cpk'] == pytest.approx(1.42350215, abs=1e-6)


def test_un_solo_limite():
    r = cap.capacidad([1.0, 2.0, 3.0], None, 6.0)
    assert r['pp'] is None and r['cp'] is None
    assert r['ppk'] == pytest.approx((6.0 - 2.0) / 3.0)


def test_sin_datos_suficientes():
    assert cap.capacidad([], 0, 1)['media'] is None
    r = cap.capacidad([5.0], 0, 10)
    assert r['media'] == 5.0 and r['cpk'] is None
    assert cap.capacidad([2.0, 2.0], 0, 10)['cpk'] is None
