# -*- coding: utf-8 -*-
"""Movimientos a la nómina con la plantilla de NOI (1.54.0). Python puro, sin Odoo.

RH carga en NOI los vales de despensa (y otras percepciones/deducciones) a
varios trabajadores con el archivo «Movimientos a la nómina» (Excel), una
fila por movimiento::

    Clave trabajador | Per/Ded | Núm Per/Ded | Núm crédito | Aplica Destajo | Aplicación |
    Fecha inicio | Fecha fin | Monto o fórmula | ...
    1                | P       | 14          |             | N              | 4          |
    46363        | 46369     | 850

La clave es el número de trabajador SIN prefijo (NOI tiene una empresa por
nómina); el prefijo (``S-``, ``Q-``, ``C-``) lo pone la lista de incidencias
a la que se importa. ``P`` 14 son los vales de despensa (clave NOI P014), que
en Odoo van a la entrada ``VALES`` del recibo.

También da la llave para ordenar la Referencia por número: ``S-2`` antes que
``S-10`` (el orden alfabético ponía ``S-1, S-111, S-12``; correo de Lorena,
10-dic-2026)."""

# (Per/Ded, número NOI) -> campo del renglón de la lista de incidencias.
CONCEPTOS = {
    ('P', 14): 'vales',
}
ETIQUETAS = {'vales': "Vales de despensa (P014)"}

PREFIJOS = {'semanal': 'S', 'quincenal': 'Q', 'cdmx': 'C'}

_ENCABEZADOS = {
    'clave': ('clave trabajador', 'clave', 'referencia', 'clave empleado'),
    'tipo': ('per/ded',),
    'numero': ('núm per/ded', 'num per/ded', 'número per/ded', 'numero per/ded'),
    'monto': ('monto o fórmula', 'monto o formula', 'monto', 'importe'),
}


def orden_referencia(referencia):
    """Llave de texto que ordena por prefijo y luego por número: ``S-2`` -> ``S-000002``.

    Se guarda en la base para que el orden de la lista (y el clic en la columna) sea numérico."""
    ref = (referencia or '').strip().upper()
    if not ref:
        return '~'
    prefijo, _sep, numero = ref.rpartition('-')
    if numero.isdigit():
        return '%s-%06d' % (prefijo, int(numero))
    return ref


def _texto(valor):
    if valor is None:
        return ''
    if isinstance(valor, float) and valor.is_integer():
        return str(int(valor))
    return str(valor).strip()


def referencia(clave, prefijo):
    """Clave del archivo -> referencia de Odoo. ``12`` / ``12.0`` / ``"12"`` -> ``S-12``; ``"S-12"`` se respeta."""
    texto = _texto(clave).upper().replace(' ', '')
    if not texto:
        return ''
    if '-' in texto:
        pre, _sep, num = texto.rpartition('-')
        return '%s-%d' % (pre, int(num)) if num.isdigit() else texto
    if texto.endswith('.0'):
        texto = texto[:-2]
    if texto.isdigit():
        return '%s-%d' % (prefijo, int(texto))
    return texto


def _numero(valor):
    """Importe o número de concepto como float; None si no es número (fórmula, texto)."""
    if valor is None or valor == '':
        return None
    if isinstance(valor, (int, float)):
        return float(valor)
    texto = str(valor).strip().replace('$', '').replace(',', '')
    try:
        return float(texto)
    except ValueError:
        return None


def _columnas(fila):
    norm = [_texto(c).lower() for c in fila]
    cols = {}
    for campo, nombres in _ENCABEZADOS.items():
        for i, c in enumerate(norm):
            if c in nombres:
                cols[campo] = i
                break
    return cols


def leer_movimientos(filas, prefijo):
    """Lee las filas de la plantilla (la primera con «Clave trabajador» es el encabezado).

    :param filas: lista de listas (celdas tal como las da el Excel o el CSV).
    :param prefijo: ``S``, ``Q`` o ``C``, según la nómina de la lista.
    :returns: ``(movimientos, avisos)``; ``movimientos = {campo: {referencia: importe}}`` (una
        clave repetida se suma) y ``avisos`` las filas que no se pudieron tomar, con su número de fila.
    """
    filas = list(filas)
    inicio, cols = None, {}
    for i, fila in enumerate(filas):
        cols = _columnas(fila)
        if 'clave' in cols and 'monto' in cols:
            inicio = i
            break
    if inicio is None:
        raise ValueError("No encontré el encabezado: hace falta una fila con «Clave trabajador» y "
                         "«Monto o fórmula» (la plantilla «Movimientos a la nómina» de NOI).")
    movimientos, avisos = {}, []

    def celda(fila, campo):
        i = cols.get(campo)
        return fila[i] if i is not None and i < len(fila) else None

    for n, fila in enumerate(filas[inicio + 1:], start=inicio + 2):
        clave = celda(fila, 'clave')
        if not _texto(clave):
            continue
        ref = referencia(clave, prefijo)
        tipo = _texto(celda(fila, 'tipo')).upper() or 'P'
        num = _numero(celda(fila, 'numero'))
        num = int(num) if num is not None else 14     # sin columna de concepto: vales
        campo = CONCEPTOS.get((tipo, num))
        if not campo:
            avisos.append("Fila %s (%s): %s%03d no se carga desde aquí; solo los vales de despensa (P014)."
                          % (n, ref, tipo, num))
            continue
        monto = _numero(celda(fila, 'monto'))
        if monto is None:
            avisos.append("Fila %s (%s): el monto «%s» no es un número." % (n, ref, _texto(celda(fila, 'monto'))))
            continue
        por_ref = movimientos.setdefault(campo, {})
        por_ref[ref] = round(por_ref.get(ref, 0.0) + monto, 2)
    return movimientos, avisos
