# -*- coding: utf-8 -*-
"""Cliente mínimo de Google Drive y Google Sheets con una cuenta de servicio, solo lectura.

Python puro (``requests`` y ``cryptography``, que ya trae Odoo), para poder probarlo en ``tests_puros``.
La cuenta de servicio es el JSON que da Google Cloud (``client_email``, ``private_key``, ``token_uri``); Calidad
le comparte las carpetas como a cualquier persona, con permiso de lector."""
import base64
import json
import re
import time
import unicodedata
from urllib.parse import quote

TOKEN_URI = 'https://oauth2.googleapis.com/token'
SCOPES = ('https://www.googleapis.com/auth/drive.readonly '
          'https://www.googleapis.com/auth/spreadsheets.readonly')
DRIVE = 'https://www.googleapis.com/drive/v3/files'
SHEETS = 'https://sheets.googleapis.com/v4/spreadsheets'
MIME_HOJA = 'application/vnd.google-apps.spreadsheet'
MIME_CARPETA = 'application/vnd.google-apps.folder'


class ErrorGoogle(Exception):
    """Google contestó con error (credenciales, permisos, archivo)."""


def _b64(datos):
    return base64.urlsafe_b64encode(datos).rstrip(b'=').decode()


def jwt_firmado(cuenta, ahora=None):
    """JWT RS256 que se cambia por un token de acceso (flujo de cuenta de servicio de Google)."""
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding

    ahora = int(ahora if ahora is not None else time.time())
    encabezado = {'alg': 'RS256', 'typ': 'JWT'}
    if cuenta.get('private_key_id'):
        encabezado['kid'] = cuenta['private_key_id']
    datos = {'iss': cuenta['client_email'], 'scope': SCOPES, 'aud': cuenta.get('token_uri') or TOKEN_URI,
             'iat': ahora, 'exp': ahora + 3600}
    firmar = '%s.%s' % (_b64(json.dumps(encabezado, separators=(',', ':')).encode()),
                        _b64(json.dumps(datos, separators=(',', ':')).encode()))
    llave = serialization.load_pem_private_key(cuenta['private_key'].encode(), password=None)
    firma = llave.sign(firmar.encode(), padding.PKCS1v15(), hashes.SHA256())
    return '%s.%s' % (firmar, _b64(firma))


def leer_cuenta(texto):
    """El JSON de la cuenta de servicio como dict; ErrorGoogle si no sirve."""
    try:
        cuenta = json.loads(texto or '')
    except ValueError as exc:
        raise ErrorGoogle("La llave de la cuenta de servicio no es un JSON válido.") from exc
    faltan = [k for k in ('client_email', 'private_key') if not cuenta.get(k)]
    if faltan:
        raise ErrorGoogle("A la llave de la cuenta de servicio le falta: %s." % ', '.join(faltan))
    return cuenta


class Cliente:
    """Lectura de carpetas y hojas. ``sesion`` es ``requests`` (o un doble en las pruebas)."""

    def __init__(self, cuenta, sesion, timeout=30):
        self.cuenta = cuenta
        self.sesion = sesion
        self.timeout = timeout
        self._token = None

    def _respuesta(self, resp):
        if resp.status_code >= 400:
            try:
                detalle = resp.json().get('error', {})
                mensaje = detalle.get('message') if isinstance(detalle, dict) else str(detalle)
            except ValueError:
                mensaje = resp.text[:300]
            raise ErrorGoogle("Google contestó %s: %s" % (resp.status_code, mensaje or 'sin detalle'))
        return resp.json()

    def token(self):
        if not self._token:
            resp = self.sesion.post(self.cuenta.get('token_uri') or TOKEN_URI, timeout=self.timeout, data={
                'grant_type': 'urn:ietf:params:oauth:grant-type:jwt-bearer',
                'assertion': jwt_firmado(self.cuenta)})
            self._token = self._respuesta(resp)['access_token']
        return self._token

    def _get(self, url, params=None):
        resp = self.sesion.get(url, params=params or {}, timeout=self.timeout,
                               headers={'Authorization': 'Bearer %s' % self.token()})
        return self._respuesta(resp)

    def carpeta(self, folder_id):
        """Nombre de la carpeta: sirve para probar que la cuenta la puede ver."""
        return self._get('%s/%s' % (DRIVE, folder_id), {'fields': 'id,name,mimeType', 'supportsAllDrives': 'true'})

    def listar(self, folder_id, ruta=''):
        """Hojas de cálculo de la carpeta y de sus subcarpetas: [{id, name, mimeType, modifiedTime, ruta}]."""
        archivos, token = [], None
        while True:
            params = {'q': "'%s' in parents and trashed = false" % folder_id, 'pageSize': 1000,
                      'fields': 'nextPageToken,files(id,name,mimeType,modifiedTime)',
                      'supportsAllDrives': 'true', 'includeItemsFromAllDrives': 'true'}
            if token:
                params['pageToken'] = token
            datos = self._get(DRIVE, params)
            for f in datos.get('files', []):
                if f.get('mimeType') == MIME_CARPETA:
                    archivos += self.listar(f['id'], '%s%s/' % (ruta, f.get('name', '')))
                elif f.get('mimeType') == MIME_HOJA:
                    archivos.append(dict(f, ruta=ruta))
            token = datos.get('nextPageToken')
            if not token:
                return archivos

    def valores(self, spreadsheet_id, hoja):
        """Valores de una hoja (números como número, fechas como número de serie). None si la hoja no existe."""
        rango = quote("'%s'" % hoja.replace("'", "''"), safe='')
        try:
            datos = self._get('%s/%s/values/%s' % (SHEETS, spreadsheet_id, rango),
                              {'valueRenderOption': 'UNFORMATTED_VALUE',
                               'dateTimeRenderOption': 'SERIAL_NUMBER'})
        except ErrorGoogle as exc:
            if 'Unable to parse range' in str(exc):
                return None
            raise
        return datos.get('values', [])


# --------------------------------------------------------------------------------------------- libro → celdas
def a_texto(valor):
    """Valor de Sheets como lo guardaría la hoja de cálculo de Odoo (texto); 3.0 → «3»."""
    if valor is None or valor == '' or isinstance(valor, bool):
        return None
    if isinstance(valor, float) and valor.is_integer():
        return str(int(valor))
    return str(valor)


def a_celdas(valores):
    """Renglones de Sheets → {(columna, renglón): texto}, como ``libro.leer_captura`` las espera."""
    celdas = {}
    for r, renglon in enumerate(valores or []):
        for c, valor in enumerate(renglon):
            texto = a_texto(valor)
            if texto is not None:
                celdas[(c, r)] = texto
    return celdas


def _norm(texto):
    texto = unicodedata.normalize('NFKD', str(texto or '')).encode('ascii', 'ignore').decode()
    return re.sub(r'\s+', ' ', texto).strip().upper()


def articulo_del_libro(celdas):
    """Clave del artículo del encabezado de CAPTURA LAB («ARTICULO» en A1 y la clave a la derecha)."""
    for (c, r), texto in sorted(celdas.items(), key=lambda kv: (kv[0][1], kv[0][0])):
        if r > 3:
            break
        if _norm(texto).rstrip(':') == 'ARTICULO':
            for c2 in range(c + 1, c + 4):
                valor = celdas.get((c2, r))
                if valor and _norm(valor) != 'ARTICULO':
                    return valor.strip().upper()
    # 1.0.6: varios libros de Inspección no traen la etiqueta «ARTICULO» (A1 vacía o con la orden, «20689-J»):
    # la clave del renglón 1 con forma de clave de artículo («WC090Q11JNT168»).
    for (c, r), texto in sorted(celdas.items(), key=lambda kv: (kv[0][1], kv[0][0])):
        if r > 0:
            break
        valor = str(texto or '').strip().upper()
        if _CLAVE.match(valor):
            return valor
    return None


_CLAVE = re.compile(r'^I?[A-Z]{1,3}\d{3}[A-Z]\d{2}[A-Z0-9]{3,}$')


# Nombres que no son el libro principal de un artículo: plantillas, desarrollos y copias o versiones.
_NO_PRINCIPAL = [
    (re.compile(r'\bBASE\b'), "plantilla base"),
    (re.compile(r'\bDESARROLLOS?\b'), "libro de desarrollos"),
    (re.compile(r'\(\s*\d+\s*\)'), "copia («(n)» en el nombre)"),
    (re.compile(r'\bBD\s*\d+\b'), "versión «BD» del libro"),
    (re.compile(r'\bCOPIA\b|\bCOPY\b|\bRESPALDO\b'), "copia"),
]


def motivo_no_principal(nombre):
    """Por qué un archivo no es el libro principal de un artículo, o None si lo es."""
    n = _norm(nombre)
    for patron, motivo in _NO_PRINCIPAL:
        if patron.search(n):
            return motivo
    return None
