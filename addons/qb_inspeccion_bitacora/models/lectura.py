# -*- coding: utf-8 -*-
"""Lectura del Excel de la bitácora de Inspección, sin Odoo (pytest puro en ``tests_puros/inspeccion_bitacora``).

Formato revisado el 11-dic-2026 en «FORMATOS DE INSPECCION 2026.xlsx» (el que Control de Almacén manda casi diario a
Almacén Toluca) y en «Copia de FORMATOS DE INSPECCIÓN 2024-2026.xlsx»:

* Hoja «Lecturas (2)», un renglón por rollo: ARTICULO, ASTERISCO, CLAVE, MTS, KG, LOTE, LETRA, ROLLO, DEFECTO, FOLIO,
  DIA. La CLAVE es el número del artículo con una letra de calidad al final: sin letra = primera, F = fuera de
  especificación (FE), S = segunda, D = desperdicio. Los defectos van separados por espacio («IDR AGU MDA OMC»).
  Las hojas «Hoja3», «Hoja8»… son copias de unos renglones para imprimir: si hay una hoja «Lecturas», solo se lee esa.
* Hojas «CONSECUTIVO 2024…» (2024 a principios de 2026): una fila por folio de liberación (FOLIO, Clave, ARTICULO,
  LOTE, CANTIDAD, FECHA, ESTIRAMIENTO/ENCOGIMIENTO), sin rollos ni defectos.

El renglón de rollo no trae una llave propia (hay folios sin número de rollo y renglones idénticos), así que cada
uno se identifica con la huella de todo lo que trae más el número de veces que se repite en el archivo. Un archivo
nuevo es la bitácora completa del año: lo que ya estaba igual no se toca, lo nuevo se agrega y lo que desapareció
dentro de sus fechas (corregido o borrado en el Excel) se quita.
"""
import datetime as dt
import hashlib
import io
import re

CALIDADES = {'': 'primera', 'F': 'fe', 'S': 'segunda', 'D': 'desperdicio'}
ANIO_MIN, ANIO_MAX = 2020, 2035

_ORDEN_RE = re.compile(r'^\s*([A-Z]?\d+)\s*-?\s*([A-Z])\s*\d*\s*$')
_TOKEN_RE = re.compile(r'[\s,;/]+')


def _texto(valor):
    if valor is None:
        return ''
    if isinstance(valor, float) and valor.is_integer():
        valor = int(valor)
    return str(valor).strip()


def _numero(valor):
    if isinstance(valor, bool):
        return None
    if isinstance(valor, (int, float)):
        return float(valor)
    try:
        return float(str(valor).strip().replace(',', ''))
    except (TypeError, ValueError):
        return None


def _entero(valor):
    n = _numero(valor)
    return int(n) if n is not None and n == int(n) else None


def _fecha(valor):
    if isinstance(valor, dt.datetime):
        valor = valor.date()
    if isinstance(valor, dt.date) and ANIO_MIN <= valor.year <= ANIO_MAX:
        return valor
    return None


def articulo(texto):
    """«WJ045Q22JNT160*» o «WJ045Q22JNT160..» → «WJ045Q22JNT160» (el sufijo repite la calidad)."""
    return re.sub(r'[\*\.\s]+$', '', _texto(texto)).upper()


def calidad(clave):
    """«590» → 'primera'; «590D» → 'desperdicio'; «590F» → 'fe'; «590S» → 'segunda'; otra cosa → None."""
    letra = re.sub(r'^\d+', '', _texto(clave)).strip().upper()
    return CALIDADES.get(letra)


def orden(lote):
    """Lote de la bitácora → orden como la escribe el libro de Calidad: «21118 J» → «21118-J»; «D2791 J» →
    «D2791-J». Los lotes de tricot, sin tejer o de importación («P5011», «ORI-004-25», «2840») no tienen orden."""
    m = _ORDEN_RE.match(_texto(lote).upper())
    return '%s-%s' % (m.group(1), m.group(2)) if m else None


def defectos(texto):
    """«IDR AGU, mda» → ['IDR', 'AGU', 'MDA'] (sin repetir, en su orden). Un número suelto no es defecto."""
    out = []
    for token in _TOKEN_RE.split(_texto(texto).upper()):
        token = token.strip('.-*')
        if token and not token.isdigit() and token not in out:
            out.append(token)
    return out


def _encabezado(filas, requeridas):
    """(índice de la fila de encabezado, {NOMBRE: columna}) en las primeras 6 filas, o (None, None)."""
    for i, fila in enumerate(filas[:6]):
        nombres = {}
        for j, celda in enumerate(fila or ()):
            nombre = re.sub(r'\s+', ' ', _texto(celda).upper())
            if nombre and nombre not in nombres:
                nombres[nombre] = j
        if all(r in nombres for r in requeridas):
            return i, nombres
    return None, None


def _col(fila, cols, nombre):
    j = cols.get(nombre)
    return fila[j] if j is not None and j < len(fila) else None


def huella(r):
    partes = [r['fecha'].isoformat() if r['fecha'] else '', r['folio'] or '', r['lote'], r['articulo'], r['clave'],
              r['letra'], r['rollo'], '%.3f' % (r['metros'] or 0), '%.3f' % (r['kg'] or 0), ' '.join(r['defectos'])]
    return hashlib.sha1('|'.join(str(p) for p in partes).encode('utf-8')).hexdigest()[:20]


def leer_rollos(filas):
    """Renglones de una hoja «Lecturas» → (rollos, descartados). Cada rollo es un dict con su ``llave``."""
    i, cols = _encabezado(filas, ('ARTICULO', 'CLAVE', 'MTS', 'LOTE', 'FOLIO', 'DIA'))
    if i is None:
        return [], []
    rollos, descartados, vistas = [], [], {}
    for n, fila in enumerate(filas[i + 1:], start=i + 2):
        fila = tuple(fila or ())
        art = articulo(_col(fila, cols, 'ARTICULO'))
        if not art and not _texto(_col(fila, cols, 'LOTE')):
            continue
        clave = _texto(_col(fila, cols, 'CLAVE')).upper()
        r = {
            'fila': n, 'articulo': art, 'clave': clave, 'calidad': calidad(clave),
            'metros': _numero(_col(fila, cols, 'MTS')) or 0.0, 'kg': _numero(_col(fila, cols, 'KG')) or 0.0,
            'lote': _texto(_col(fila, cols, 'LOTE')).upper(), 'letra': _texto(_col(fila, cols, 'LETRA')),
            'rollo': _texto(_col(fila, cols, 'ROLLO')), 'folio': _entero(_col(fila, cols, 'FOLIO')),
            'defectos': defectos(_col(fila, cols, 'DEFECTO')), 'defectos_texto': _texto(_col(fila, cols, 'DEFECTO')),
            'fecha': _fecha(_col(fila, cols, 'DIA')),
        }
        r['orden'] = orden(r['lote'])
        motivo = None
        if not art or art.startswith('#'):
            motivo = 'sin artículo'
        elif not r['fecha']:
            motivo = 'fecha inválida (%s)' % _texto(_col(fila, cols, 'DIA'))
        elif not r['calidad']:
            motivo = 'clave sin calidad (%s)' % clave
        if motivo:
            descartados.append({'fila': n, 'motivo': motivo, 'articulo': art, 'lote': r['lote']})
            continue
        base = huella(r)
        vistas[base] = vistas.get(base, 0) + 1
        r['llave'] = '%s#%d' % (base, vistas[base])
        rollos.append(r)
    return rollos, descartados


def leer_folios(filas):
    """Renglones de una hoja «CONSECUTIVO» → folios (uno por número de folio, el más completo)."""
    i, cols = _encabezado(filas, ('FOLIO', 'ARTICULO', 'LOTE', 'FECHA'))
    if i is None or 'DIA' in cols:
        return []
    folios = {}
    est_col = next((c for c in cols if c.startswith('ESTIRAMIENTO')), None)
    for fila in filas[i + 1:]:
        fila = tuple(fila or ())
        folio = _entero(_col(fila, cols, 'FOLIO'))
        art = _texto(_col(fila, cols, 'ARTICULO')).upper()
        if not folio or not art or art.startswith('#'):
            continue
        f = {'folio': folio, 'articulo': articulo(art), 'clave': _texto(_col(fila, cols, 'CLAVE')).upper(),
             'lote': _texto(_col(fila, cols, 'LOTE')).upper(), 'cantidad': _texto(_col(fila, cols, 'CANTIDAD')),
             'fecha': _fecha(_col(fila, cols, 'FECHA')),
             'estiramiento': _numero(_col(fila, cols, est_col)) if est_col else None}
        f['metros'] = _numero(f['cantidad'])
        f['orden'] = orden(f['lote'])
        lleno = sum(1 for v in f.values() if v not in (None, ''))
        if folio not in folios or lleno > folios[folio][0]:
            folios[folio] = (lleno, f)
    return [f for _l, f in folios.values()]


def leer_archivo(contenido):
    """Bytes del .xlsx → {'rollos', 'descartados', 'folios', 'hojas'}."""
    import openpyxl  # noqa: PLC0415 (solo al leer: el módulo se importa sin openpyxl en las pruebas)
    libro = openpyxl.load_workbook(io.BytesIO(contenido), read_only=True, data_only=True)
    try:
        hojas = libro.sheetnames
        lecturas = [h for h in hojas if h.strip().upper().startswith('LECTURAS')]
        rollos, descartados, folios, leidas = [], [], {}, []
        for nombre in hojas:
            if lecturas and nombre not in lecturas and not nombre.strip().upper().startswith('CONSECUTIVO'):
                continue
            filas = list(libro[nombre].iter_rows(values_only=True))
            r, d = leer_rollos(filas)
            if r or d:
                rollos += r
                descartados += [dict(x, hoja=nombre) for x in d]
                leidas.append(nombre)
                continue
            fs = leer_folios(filas)
            if fs:
                leidas.append(nombre)
                for f in fs:
                    previo = folios.get(f['folio'])
                    if not previo or sum(1 for v in f.values() if v not in (None, '')) > \
                            sum(1 for v in previo.values() if v not in (None, '')):
                        folios[f['folio']] = f
        if len(lecturas) > 1:
            # Dos hojas «Lecturas» repetirían rollos: la llave se vuelve a numerar sobre todo el archivo.
            vistas, unicos = {}, []
            for r in rollos:
                base = r['llave'].split('#')[0]
                vistas[base] = vistas.get(base, 0) + 1
                r['llave'] = '%s#%d' % (base, vistas[base])
                unicos.append(r)
            rollos = unicos
        return {'rollos': rollos, 'descartados': descartados, 'folios': list(folios.values()), 'hojas': leidas}
    finally:
        libro.close()
