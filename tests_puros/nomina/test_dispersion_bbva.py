# -*- coding: utf-8 -*-
"""Pytest puro del archivo de dispersión BBVA (quimibond_nomina 1.33.0, models/dispersion_bbva.py).

Los renglones esperados siguen el formato de los archivos que RH subió a BBVA
en la semana 48 de 2026 (salidos de NOI); nombres y cuentas son ficticios."""
import importlib.util
import os

_RUTA = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'quimibond_nomina', 'models',
                     'dispersion_bbva.py')
_spec = importlib.util.spec_from_file_location('qb_dispersion_bbva', _RUTA)
disp = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(disp)

BBVA_1 = ('000000001                010123456789          000000000611423'
          'JUAN PEREZ LOPEZ                        012000')
OTRO_1 = ('000000001                40072445009876543217  000000000361342'
          'MARIA GOMEZ RUIZ                        072000')


def test_clabe_valida():
    assert disp.clabe_valida('012180001234567899')
    assert disp.clabe_valida('072445009876543217')
    assert not disp.clabe_valida('012180001234567898')
    assert not disp.clabe_valida('01218000123456789')


def test_cuenta_bbva_desde_clabe():
    assert disp.cuenta_de_dispersion('012180001234567899', '01234567890', True) == ('01', '0123456789', '012')


def test_cuenta_otro_banco():
    assert disp.cuenta_de_dispersion('072445009876543217', '0987654321', False) == (
        '40', '072445009876543217', '072')


def test_clabe_en_el_numero_de_cuenta():
    """La CLABE capturada como número de cuenta (pasa en producción)."""
    assert disp.cuenta_de_dispersion(False, '012462001112223339', True)[0] == '01'


def test_cuenta_bbva_sin_clabe():
    assert disp.cuenta_de_dispersion('', '0123456789', True) == ('01', '0123456789', '012')
    assert disp.cuenta_de_dispersion('', '0123456789', False)[0] is None
    assert disp.cuenta_de_dispersion('', '', True) == (None, 'Sin cuenta bancaria', None)


def test_renglones_como_noi():
    res = disp.armar([
        {'clave': 'S-1', 'nombre': 'Juan Pérez López', 'importe': 6114.23,
         'clabe': '012180001234567899', 'numero': '', 'es_bbva': True},
        {'clave': 'S-22', 'nombre': 'MARIA GOMEZ RUIZ', 'importe': 3613.42,
         'clabe': '072445009876543217', 'numero': '', 'es_bbva': False},
    ])
    assert [r['renglon'] for r in res['bbva']] == [BBVA_1]
    assert [r['renglon'] for r in res['interbancario']] == [OTRO_1]
    assert disp.contenido(res['bbva']) == BBVA_1 + '\r\n'
    assert len(BBVA_1) == disp.LARGO_RENGLON


def test_nombre_sin_acentos():
    assert disp.nombre_banco('Rubén Núñez Peña') == 'RUBEN NUNEZ PENA'
    assert disp.nombre_banco('J. PEDRO  SOLIS') == 'J PEDRO SOLIS'
    assert len(disp.nombre_banco('X' * 50)) == 40


def test_pendientes():
    res = disp.armar([
        {'clave': 'S-323', 'nombre': 'SIN CUENTA', 'importe': 3306.19, 'clabe': '', 'numero': '', 'es_bbva': False},
        {'clave': 'S-9', 'nombre': 'CERO', 'importe': 0.0, 'clabe': '012180001234567899', 'numero': '',
         'es_bbva': True},
        {'clave': 'S-8', 'nombre': 'MALA', 'importe': 10.0, 'clabe': '012180001234567898', 'numero': '',
         'es_bbva': True},
    ])
    assert not res['bbva'] and not res['interbancario']
    assert [p['clave'] for p in res['pendientes']] == ['S-323', 'S-9', 'S-8']
    assert res['pendientes'][2]['motivo'].startswith('CLABE inválida')


def test_consecutivo_por_archivo():
    pagos = [{'clave': 'S-%d' % i, 'nombre': 'N%d' % i, 'importe': 1.0, 'clabe': c, 'numero': '', 'es_bbva': False}
             for i, c in enumerate(['012180001234567899', '072445009876543217', '012180001234567899'])]
    res = disp.armar(pagos)
    assert [r['renglon'][:9] for r in res['bbva']] == ['000000001', '000000002']
    assert res['interbancario'][0]['renglon'][:9] == '000000001'


def test_repartir_pension_como_noi():
    """Semana 50 de 2026 en NOI: 1,915.30 retenidos al 40/30/30."""
    assert disp.repartir_pension(1915.30, [40, 30, 30]) == [766.12, 574.59, 574.59]


def test_repartir_pension_resto_al_ultimo():
    partes = disp.repartir_pension(100.0, [1, 1, 1])
    assert partes == [33.33, 33.33, 33.34]
    assert round(sum(partes), 2) == 100.0


def test_repartir_pension_sin_retencion():
    assert disp.repartir_pension(0, [50, 50]) == [0.0, 0.0]
    assert disp.repartir_pension(500.0, []) == []


def test_archivos_de_pension():
    """La pensión sale en sus propios archivos, con el mismo layout."""
    partes = disp.repartir_pension(1915.30, [40, 30, 30])
    res = disp.armar([
        {'clave': 'S-7', 'nombre': 'Beneficiaria Uno', 'importe': partes[0],
         'clabe': '', 'numero': '0123456789', 'es_bbva': True},
        {'clave': 'S-7', 'nombre': 'Beneficiaria Dos', 'importe': partes[1],
         'clabe': '072445009876543217', 'numero': '', 'es_bbva': False},
        {'clave': 'S-7', 'nombre': 'Beneficiaria Tres', 'importe': partes[2],
         'clabe': '072445009876543217', 'numero': '', 'es_bbva': False},
    ])
    assert [r['renglon'][:9] for r in res['interbancario']] == ['000000001', '000000002']
    assert res['bbva'][0]['renglon'][47:62] == '000000000076612'
    assert disp.centavos(disp.total(res['bbva']) + disp.total(res['interbancario'])) == 191530
