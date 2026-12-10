# -*- coding: utf-8 -*-
"""Pytest puro del cliente de Google Drive / Sheets de qb_calidad_drive (sin red: sesión de prueba)."""
import base64
import importlib.util
import json
import os

import pytest

_BASE = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'qb_calidad_drive', 'models')


def _cargar(nombre, archivo):
    spec = importlib.util.spec_from_file_location(nombre, os.path.join(_BASE, archivo))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


g = _cargar('qb_google_api', 'google_api.py')
lector = _cargar('qb_libro_calidad_drive', 'libro.py')


# ------------------------------------------------------------------ libro principal
@pytest.mark.parametrize('nombre', ['WJ042-175 RAMA.', 'WC090-168 RAMA ', 'WJ060Q21JNT157 INSPECCIÓN.',
                                    'NN040Q66JNT163 RAMA'])
def test_principal(nombre):
    assert g.motivo_no_principal(nombre) is None


@pytest.mark.parametrize('nombre', ['BASE RAMA', 'Base Inspección', 'DESARROLLOS RAMA', 'WJ042-175 RAMA (1)',
                                    'WJ042-175 RAMA BD 2', 'Copia de WJ042-175 RAMA', 'WJ042 respaldo'])
def test_no_principal(nombre):
    assert g.motivo_no_principal(nombre)


# ------------------------------------------------------------------ valores de Sheets → celdas
def test_a_texto():
    assert g.a_texto(3.0) == '3'
    assert g.a_texto(41.25) == '41.25'
    assert g.a_texto('PESO') == 'PESO'
    assert g.a_texto('') is None
    assert g.a_texto(None) is None
    assert g.a_texto(True) is None


def test_a_celdas_y_articulo():
    valores = [['ARTICULO', 'wj042q22jnn160 '], [], ['PESO', 'gr/m2', 'MT001', '38 +5/-3', 1, 39.0]]
    celdas = g.a_celdas(valores)
    assert celdas[(0, 0)] == 'ARTICULO'
    assert celdas[(5, 2)] == '39'
    assert (0, 1) not in celdas
    assert g.articulo_del_libro(celdas) == 'WJ042Q22JNN160'


def test_articulo_con_acento_y_dos_puntos():
    assert g.articulo_del_libro({(0, 0): 'Artículo:', (2, 0): 'WD038Q46JNT168'}) == 'WD038Q46JNT168'
    assert g.articulo_del_libro({(0, 5): 'ARTICULO', (1, 5): 'X'}) is None


def test_articulo_sin_etiqueta():
    """Libros de Inspección sin «ARTICULO» en A1 (vacía o con la orden): la clave del primer renglón."""
    assert g.articulo_del_libro({(2, 0): 'WC090Q11JNT168', (7, 0): 'PRODUCTORA DE NO TEJIDOS QUIMIBOND'}) == \
        'WC090Q11JNT168'
    assert g.articulo_del_libro({(0, 0): '20689-J', (2, 0): 'WJ060Q21JNT170'}) == 'WJ060Q21JNT170'
    assert g.articulo_del_libro({(0, 0): 'PRODUCTORA', (2, 3): 'WJ060Q21JNT170'}) is None


def test_libro_de_drive_pasa_por_el_lector():
    """Lo que baja de Sheets (números y fechas como número de serie) da los mismos rollos que el libro de Odoo."""
    filas = [[''] * 8 for _ in range(12)]
    for (c, r), v in {(0, 2): 'PESO', (1, 2): 'gr/m2', (2, 2): 'MT001', (3, 2): '38 +5/-3', (4, 2): 1, (4, 3): 2,
                      (0, 7): 'DATOS', (2, 7): 'FECHA', (4, 7): 1, (2, 8): '# ORDEN', (2, 9): '# ROLLO',
                      (5, 2): 39, (5, 3): 41, (5, 7): 46000, (5, 9): '00012-0001'}.items():
        filas[r][c] = v
    caracteristicas, rollos = lector.leer_captura(g.a_celdas(filas))
    assert [c['nombre'] for c in caracteristicas] == ['PESO']
    assert rollos[0]['valores']['PESO'] == [39.0, 41.0]
    assert rollos[0]['rollo'] == '00012-0001'
    assert rollos[0]['fecha'] is not None


# ------------------------------------------------------------------ cuenta de servicio
def _cuenta():
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    llave = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = llave.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                              serialization.NoEncryption()).decode()
    return {'client_email': 'lector@proyecto.iam.gserviceaccount.com', 'private_key': pem,
            'private_key_id': 'abc', 'token_uri': g.TOKEN_URI}, llave.public_key()


def _b64d(texto):
    return base64.urlsafe_b64decode(texto + '=' * (-len(texto) % 4))


def test_jwt_firmado_verifica():
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding
    cuenta, publica = _cuenta()
    jwt = g.jwt_firmado(cuenta, ahora=1000)
    enc, datos, firma = jwt.split('.')
    assert json.loads(_b64d(enc)) == {'alg': 'RS256', 'typ': 'JWT', 'kid': 'abc'}
    payload = json.loads(_b64d(datos))
    assert payload['iss'] == cuenta['client_email']
    assert payload['exp'] - payload['iat'] == 3600
    assert 'drive.readonly' in payload['scope'] and 'spreadsheets.readonly' in payload['scope']
    publica.verify(_b64d(firma), ('%s.%s' % (enc, datos)).encode(), padding.PKCS1v15(), hashes.SHA256())


def test_leer_cuenta():
    with pytest.raises(g.ErrorGoogle):
        g.leer_cuenta('no es json')
    with pytest.raises(g.ErrorGoogle):
        g.leer_cuenta('{"client_email": "x"}')
    assert g.leer_cuenta('{"client_email": "x", "private_key": "y"}')['client_email'] == 'x'


# ------------------------------------------------------------------ cliente con sesión de prueba
class _Resp:
    def __init__(self, status, datos):
        self.status_code, self._datos, self.text = status, datos, json.dumps(datos)

    def json(self):
        return self._datos


class _Sesion:
    """Doble de ``requests``: una carpeta con una subcarpeta, dos páginas y un PDF que no cuenta."""

    def __init__(self):
        self.gets = []

    def post(self, url, data=None, timeout=None):
        assert data['grant_type'].endswith('jwt-bearer')
        return _Resp(200, {'access_token': 'tok'})

    def get(self, url, params=None, headers=None, timeout=None):
        assert headers['Authorization'] == 'Bearer tok'
        self.gets.append((url, params))
        q = (params or {}).get('q', '')
        if "'raiz' in parents" in q and not params.get('pageToken'):
            return _Resp(200, {'nextPageToken': 'p2', 'files': [
                {'id': 'h1', 'name': 'WJ042-175 RAMA.', 'mimeType': g.MIME_HOJA, 'modifiedTime': 't1'},
                {'id': 'sub', 'name': 'WJ060', 'mimeType': g.MIME_CARPETA}]})
        if "'raiz' in parents" in q:
            return _Resp(200, {'files': [{'id': 'pdf', 'name': 'x.pdf', 'mimeType': 'application/pdf'}]})
        if "'sub' in parents" in q:
            return _Resp(200, {'files': [{'id': 'h2', 'name': 'WJ060 INSPECCION', 'mimeType': g.MIME_HOJA}]})
        if url.endswith('/values/%27CAPTURA%20LAB%27'):
            return _Resp(200, {'values': [['ARTICULO', 'WJ042']]})
        if '/values/' in url:
            return _Resp(400, {'error': {'message': 'Unable to parse range: NO EXISTE'}})
        return _Resp(403, {'error': {'message': 'The caller does not have permission'}})


def test_cliente_lista_recursivo_y_paginas():
    cuenta, _p = _cuenta()
    cliente = g.Cliente(cuenta, _Sesion())
    archivos = cliente.listar('raiz')
    assert [(a['id'], a['ruta']) for a in archivos] == [('h1', ''), ('h2', 'WJ060/')]


def test_cliente_valores_y_errores():
    cuenta, _p = _cuenta()
    cliente = g.Cliente(cuenta, _Sesion())
    assert cliente.valores('h1', 'CAPTURA LAB') == [['ARTICULO', 'WJ042']]
    assert cliente.valores('h1', 'NO EXISTE') is None
    with pytest.raises(g.ErrorGoogle, match='403'):
        cliente.carpeta('ajena')
