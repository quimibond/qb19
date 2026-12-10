# -*- coding: utf-8 -*-
"""Lectura de un libro de calidad de Odoo Spreadsheet, sin Odoo (se prueba con pytest puro).

Un libro de Odoo Spreadsheet se guarda como un JSON base (``spreadsheet_snapshot`` o ``spreadsheet_data``) más las
revisiones que los usuarios van mandando (``spreadsheet.revision``, una lista de comandos de o-spreadsheet). El valor
vigente de una celda es el del JSON base con las revisiones aplicadas en orden. Aquí solo interesa el contenido de las
celdas (no estilos ni fórmulas evaluadas): lo que el laboratorista tecleó.

Formato del libro de Revisión de tela acabada (F-IT-P-C05-02-01), hoja «CAPTURA LAB»:

* Columna A: característica (PESO, ESPESOR, ...) en el primer renglón de su bloque; B unidad, C método, D
  especificación («38 +5/-3», «MÁX -3»), E número de repetición (1, 2, 3...).
* Bloque DATOS: en la columna C las etiquetas FECHA, # ORDEN, # ROLLO, LABORATORISTA...
* Una columna por rollo desde la F (EVENTO 1, 2, 3...).
"""
import re
import unicodedata
from datetime import date, datetime, timedelta

HOJA_CAPTURA = 'CAPTURA LAB'
PRIMERA_COLUMNA_ROLLO = 5      # columna F (base 0)
COLUMNAS_FIJAS = 5             # A..E

# Comandos de o-spreadsheet que no tocan el contenido de las celdas: se ignoran sin aviso.
_SIN_CONTENIDO = {
    'RESIZE_COLUMNS_ROWS', 'SET_FORMATTING', 'CLEAR_FORMATTING', 'SET_BORDER', 'SET_ZONE_BORDERS', 'SET_DECIMAL',
    'ADD_MERGE', 'REMOVE_MERGE', 'HIDE_COLUMNS_ROWS', 'UNHIDE_COLUMNS_ROWS', 'FREEZE_COLUMNS', 'FREEZE_ROWS',
    'UNFREEZE_ROWS', 'UNFREEZE_COLUMNS', 'UNFREEZE_COLUMNS_ROWS', 'MOVE_SHEET', 'HIDE_SHEET', 'SHOW_SHEET',
    'SET_GRID_LINES_VISIBILITY', 'CREATE_CHART', 'UPDATE_CHART', 'DELETE_FIGURE', 'UPDATE_FIGURE', 'CREATE_IMAGE',
    'ADD_CONDITIONAL_FORMAT', 'REMOVE_CONDITIONAL_FORMAT', 'CHANGE_CONDITIONAL_FORMAT_PRIORITY',
    'ADD_DATA_VALIDATION_RULE', 'REMOVE_DATA_VALIDATION_RULE', 'CREATE_TABLE', 'UPDATE_TABLE', 'REMOVE_TABLE',
    'RESIZE_TABLE', 'CREATE_TABLE_STYLE', 'REMOVE_TABLE_STYLE', 'SET_FORMULA_VISIBILITY', 'UPDATE_LOCALE',
    'GROUP_HEADERS', 'UNGROUP_HEADERS', 'FOLD_HEADER_GROUP', 'UNFOLD_HEADER_GROUP', 'FOLD_ALL_HEADER_GROUPS',
    'UNFOLD_ALL_HEADER_GROUPS', 'FOLD_HEADER_GROUPS_IN_ZONE', 'UNFOLD_HEADER_GROUPS_IN_ZONE', 'COLOR_SHEET',
    'SET_BORDERS_ON_TARGET', 'ADD_PIVOT', 'UPDATE_PIVOT', 'REMOVE_PIVOT', 'RENAME_PIVOT', 'DUPLICATE_PIVOT',
    'INSERT_PIVOT', 'INSERT_ODOO_LIST', 'RE_INSERT_ODOO_LIST', 'RENAME_ODOO_LIST', 'REMOVE_ODOO_LIST',
    'UPDATE_ODOO_LIST', 'UPDATE_ODOO_LIST_DOMAIN', 'ADD_GLOBAL_FILTER', 'EDIT_GLOBAL_FILTER',
    'REMOVE_GLOBAL_FILTER', 'MOVE_GLOBAL_FILTER', 'CREATE_FIGURE', 'UPDATE_CAROUSEL', 'SET_CELL_STYLE',
}


def _norm(texto):
    texto = unicodedata.normalize('NFKD', str(texto or '')).encode('ascii', 'ignore').decode()
    return re.sub(r'\s+', ' ', texto).strip().upper()


# ----------------------------------------------------------------------------------------------- referencias A1
def col_a_letras(col):
    letras = ''
    col += 1
    while col:
        col, resto = divmod(col - 1, 26)
        letras = chr(65 + resto) + letras
    return letras


def a1(col, row):
    return '%s%d' % (col_a_letras(col), row + 1)


def desde_a1(ref):
    m = re.match(r'^([A-Z]+)(\d+)$', ref.upper())
    if not m:
        return None
    col = 0
    for letra in m.group(1):
        col = col * 26 + (ord(letra) - 64)
    return col - 1, int(m.group(2)) - 1


# ------------------------------------------------------------------------------------------- estado del libro
class Libro:
    """Contenido de las celdas por hoja: ``hojas[sheet_id] = {'name': ..., 'cells': {(col, row): texto}}``."""

    def __init__(self, data):
        self.hojas = {}
        self.orden = []
        self.avisos = []
        for hoja in (data or {}).get('sheets', []):
            celdas = {}
            for ref, valor in (hoja.get('cells') or {}).items():
                pos = desde_a1(ref)
                contenido = valor.get('content') if isinstance(valor, dict) else valor
                if pos and contenido not in (None, ''):
                    celdas[pos] = str(contenido)
            self.hojas[hoja.get('id')] = {'name': hoja.get('name') or '', 'cells': celdas}
            self.orden.append(hoja.get('id'))

    # -- revisiones
    def aplicar_revisiones(self, revisiones):
        """``revisiones``: lista de mensajes en orden (dict con ``type``, ``id``/``nextRevisionId``, ``commands``).
        Respeta deshacer y rehacer (REVISION_UNDONE / REVISION_REDONE)."""
        deshechas = set()
        for msg in revisiones:
            tipo = msg.get('type')
            if tipo == 'REVISION_UNDONE':
                deshechas.add(msg.get('undoneRevisionId'))
            elif tipo == 'REVISION_REDONE':
                deshechas.discard(msg.get('redoneRevisionId'))
        for msg in revisiones:
            if msg.get('type') != 'REMOTE_REVISION':
                continue
            if msg.get('nextRevisionId', msg.get('id')) in deshechas:
                continue
            for cmd in msg.get('commands') or []:
                self.aplicar(cmd)

    def aplicar(self, cmd):
        tipo = cmd.get('type')
        hoja = self.hojas.get(cmd.get('sheetId'))
        if tipo == 'UPDATE_CELL':
            if hoja is not None and 'content' in cmd:
                pos = (cmd['col'], cmd['row'])
                if cmd['content'] in (None, ''):
                    hoja['cells'].pop(pos, None)
                else:
                    hoja['cells'][pos] = str(cmd['content'])
        elif tipo == 'CLEAR_CELL':
            if hoja is not None:
                hoja['cells'].pop((cmd['col'], cmd['row']), None)
        elif tipo in ('DELETE_CONTENT', 'CLEAR_CELLS'):
            if hoja is not None:
                for zona in cmd.get('target') or []:
                    self._borrar_zona(hoja, zona)
        elif tipo == 'ADD_COLUMNS_ROWS':
            if hoja is not None:
                self._insertar(hoja, cmd)
        elif tipo == 'REMOVE_COLUMNS_ROWS':
            if hoja is not None:
                self._quitar(hoja, cmd)
        elif tipo == 'MOVE_RANGES':
            self._mover(cmd)
        elif tipo == 'CREATE_SHEET':
            self.hojas[cmd['sheetId']] = {'name': cmd.get('name') or '', 'cells': {}}
            self.orden.append(cmd['sheetId'])
        elif tipo == 'DUPLICATE_SHEET':
            if hoja is not None:
                self.hojas[cmd['sheetIdTo']] = {'name': cmd.get('sheetNameTo') or '', 'cells': dict(hoja['cells'])}
                self.orden.append(cmd['sheetIdTo'])
        elif tipo == 'RENAME_SHEET':
            if hoja is not None:
                hoja['name'] = cmd.get('newName') or cmd.get('name') or hoja['name']
        elif tipo == 'DELETE_SHEET':
            self.hojas.pop(cmd.get('sheetId'), None)
        elif tipo not in _SIN_CONTENIDO:
            self.avisos.append(tipo)

    @staticmethod
    def _borrar_zona(hoja, zona):
        for pos in [p for p in hoja['cells']
                    if zona['left'] <= p[0] <= zona['right'] and zona['top'] <= p[1] <= zona['bottom']]:
            del hoja['cells'][pos]

    @staticmethod
    def _insertar(hoja, cmd):
        eje = 0 if cmd['dimension'] == 'COL' else 1
        desde = cmd['base'] + (1 if cmd.get('position') == 'after' else 0)
        n = cmd['quantity']
        nuevas = {}
        for pos, valor in hoja['cells'].items():
            pos = list(pos)
            if pos[eje] >= desde:
                pos[eje] += n
            nuevas[tuple(pos)] = valor
        hoja['cells'] = nuevas

    @staticmethod
    def _quitar(hoja, cmd):
        eje = 0 if cmd['dimension'] == 'COL' else 1
        quitar = sorted(set(cmd['elements']))
        nuevas = {}
        for pos, valor in hoja['cells'].items():
            if pos[eje] in quitar:
                continue
            pos = list(pos)
            pos[eje] -= sum(1 for q in quitar if q < pos[eje])
            nuevas[tuple(pos)] = valor
        hoja['cells'] = nuevas

    def _mover(self, cmd):
        origen = self.hojas.get(cmd.get('sheetId'))
        destino = self.hojas.get(cmd.get('targetSheetId') or cmd.get('sheetId'))
        if origen is None or destino is None:
            return
        for zona in cmd.get('target') or []:
            movidas = {p: v for p, v in origen['cells'].items()
                       if zona['left'] <= p[0] <= zona['right'] and zona['top'] <= p[1] <= zona['bottom']}
            for p in movidas:
                del origen['cells'][p]
            for (c, r), v in movidas.items():
                destino['cells'][(cmd['col'] + c - zona['left'], cmd['row'] + r - zona['top'])] = v

    # -- consulta
    def hoja(self, nombre):
        buscado = _norm(nombre)
        for sid in self.orden:
            h = self.hojas.get(sid)
            if h is not None and _norm(h['name']) == buscado:
                return h['cells']
        return None


def leer(data, revisiones=()):
    libro = Libro(data)
    libro.aplicar_revisiones(list(revisiones))
    return libro


# --------------------------------------------------------------------------------------------- valores
def numero(texto):
    """Número de una celda capturada a mano; None si no es número (texto, fórmula, vacío)."""
    if texto is None:
        return None
    t = str(texto).strip()
    if not t or t.startswith('='):
        return None
    t = t.replace(' ', '')
    if re.match(r'^-?\d+,\d+$', t):
        t = t.replace(',', '.')
    try:
        return float(t)
    except ValueError:
        return None


def especificacion(texto):
    """«38 +5/-3» → (38, 35, 43); «0.6 +0.05/-0.05» → (0.6, 0.55, 0.65); «1.65 +/-0.03» → (1.65, 1.62, 1.68).

    Límites de un solo lado, por valor absoluto (decisión de Dirección, 10-dic-2026): «MÁX -3» → (None, -3, 3), el
    encogimiento aprueba si es de 3 % o menos hacia cualquier lado; «MIN 40» → (None, 40, None), aprueba con 40 o
    más. Lo demás (p. ej. «170 +/-», sin número de tolerancia) → (None, None, None): no se adivina."""
    t = _sin_acentos(str(texto or '')).upper().replace(' ', '').replace(',', '.')
    m = re.match(r'^MAX(?:IMO)?\.?:?(-?\d+(?:\.\d+)?)%?$', t)
    if m:
        x = abs(float(m.group(1)))
        return None, -x, x
    m = re.match(r'^MIN(?:IMO)?\.?:?(\d+(?:\.\d+)?)%?$', t)
    if m:
        return None, float(m.group(1)), None
    m = re.match(r'^(-?\d+(?:\.\d+)?)\+(\d+(?:\.\d+)?)/-(\d+(?:\.\d+)?)$', t)
    if not m:
        m2 = re.match(r'^(-?\d+(?:\.\d+)?)(?:\+/-|±)(\d+(?:\.\d+)?)$', t)
        if not m2:
            return None, None, None
        nom, tol = float(m2.group(1)), float(m2.group(2))
        return nom, round(nom - tol, 10), round(nom + tol, 10)
    nom, mas, menos = float(m.group(1)), float(m.group(2)), float(m.group(3))
    return nom, round(nom - menos, 10), round(nom + mas, 10)


def _sin_acentos(texto):
    return unicodedata.normalize('NFKD', texto).encode('ascii', 'ignore').decode()


def fecha(texto):
    """Fecha capturada: número de serie de hoja de cálculo o «d/m/aa(aa)» (México). None si no se entiende."""
    if texto is None:
        return None
    t = str(texto).strip()
    n = numero(t)
    if n is not None and 30000 < n < 80000:
        return date(1899, 12, 30) + timedelta(days=int(n))
    for formato in ('%d/%m/%Y', '%d/%m/%y', '%Y-%m-%d', '%d-%m-%Y', '%d-%m-%y'):
        try:
            return datetime.strptime(t, formato).date()
        except ValueError:
            continue
    return None


# --------------------------------------------------------------------------------------------- hoja CAPTURA LAB
DATOS = {'FECHA': 'fecha', '# ORDEN': 'orden', '# ROLLO': 'rollo', 'LABORATORISTA': 'laboratorista',
         'MAQUINA DE TEJIDO': 'maquina', 'RAMA': 'rama', 'OPERADOR DE RAMA': 'operador_rama', 'HILO/ LOTE': 'hilo'}


def leer_captura(celdas):
    """Características y rollos de la hoja CAPTURA LAB.

    Devuelve ``(caracteristicas, rollos)``: ``caracteristicas`` = [{nombre, unidad, metodo, spec, nominal, minimo,
    maximo, renglones}] y ``rollos`` = [{columna, evento, fecha, orden, rollo, laboratorista, valores: {nombre:
    [repeticiones]}}] solo de las columnas con al menos una medición."""
    if not celdas:
        return [], []
    max_row = max(r for _, r in celdas)
    caracteristicas, datos, actual, en_datos = [], {}, None, False
    for row in range(max_row + 1):
        col_a = _norm(celdas.get((0, row)))
        col_c = _norm(celdas.get((2, row)))
        rep = numero(celdas.get((4, row)))
        if col_a == 'DATOS':
            en_datos = True
        if en_datos:
            for etiqueta, clave in DATOS.items():
                if col_c == _norm(etiqueta):
                    datos[clave] = row
            continue
        if rep is None:
            actual = None
            continue
        if col_a:
            # Encabezado multilínea («ELONGACION LARGO\n20x5 cm ...»): el nombre es la primera línea.
            nombre = _norm(str(celdas.get((0, row))).splitlines()[0])
            nom, minimo, maximo = especificacion(celdas.get((3, row)))
            actual = {'nombre': nombre, 'unidad': (celdas.get((1, row)) or '').strip(),
                      'metodo': (celdas.get((2, row)) or '').strip(), 'spec': (celdas.get((3, row)) or '').strip(),
                      'nominal': nom, 'minimo': minimo, 'maximo': maximo, 'renglones': [row]}
            caracteristicas.append(actual)
        elif actual is not None:
            actual['renglones'].append(row)
    columnas = sorted({c for c, _ in celdas if c >= PRIMERA_COLUMNA_ROLLO})
    rollos = []
    for col in columnas:
        valores = {}
        for car in caracteristicas:
            medidas = [v for v in (numero(celdas.get((col, r))) for r in car['renglones']) if v is not None]
            if medidas:
                valores[car['nombre']] = medidas
        if not valores:
            continue
        rollo = {'columna': col, 'evento': col - PRIMERA_COLUMNA_ROLLO + 1, 'valores': valores}
        for clave, row in datos.items():
            texto = celdas.get((col, row))
            rollo[clave] = texto.strip() if isinstance(texto, str) else texto
        rollo['fecha'] = fecha(rollo.get('fecha'))
        rollos.append(rollo)
    return caracteristicas, rollos
