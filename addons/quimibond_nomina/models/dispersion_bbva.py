# -*- coding: utf-8 -*-
"""Archivo de dispersión de nómina para BBVA (sin Odoo, para probarlo con pytest).

Es el layout que RH sube hoy a BBVA net cash desde NOI (archivos de la semana
48 de 2026, ``F-P-A26-02``): un renglón por trabajador, 108 posiciones, fin de
línea CRLF (también después del último renglón), sólo mayúsculas ASCII.

==========  =====  ==========================================================
Posiciones  Largo  Contenido
==========  =====  ==========================================================
1-9         9      Consecutivo con ceros a la izquierda (empieza en 1 en cada
                   archivo)
10-25       16     Espacios
26-47       22     Tipo de cuenta + cuenta, alineado a la izquierda:
                   ``01`` + cuenta BBVA de 10 dígitos, o ``40`` + CLABE de 18
                   (otro banco)
48-62       15     Importe en centavos, con ceros a la izquierda
63-102      40     Nombre del trabajador, relleno con espacios
103-108     6      Clave del banco (3 dígitos: ``012`` BBVA o los 3 primeros
                   de la CLABE) + ``000``
==========  =====  ==========================================================

Van dos archivos por lote, como hoy: **mismo banco** (cuentas BBVA, tipo 01)
e **interbancario** (CLABE de otro banco, tipo 40). El importe es lo que el
trabajador recibe en dinero: el neto menos lo que se paga en especie (vales),
el «Total en efectivo» del reporte de NOI.

La cuenta sale de la cuenta bancaria del empleado (``res.partner.bank``): la
CLABE si la tiene (la cuenta BBVA son los dígitos 8 a 17 de una CLABE que
empieza en ``012``), y si no, el número de cuenta cuando es una CLABE de 18
dígitos o una cuenta BBVA de 10. Cualquier otra cosa no se adivina: el
trabajador sale en la lista de pendientes para que RH lo revise."""
import unicodedata

BANCO_BBVA = '012'
TIPO_BBVA = '01'
TIPO_CLABE = '40'
LARGO_RENGLON = 108
FIN_DE_LINEA = '\r\n'
_PESOS_CLABE = (3, 7, 1)


def solo_digitos(texto):
    return ''.join(c for c in (texto or '') if c.isdigit())


def clabe_valida(clabe):
    """18 dígitos y dígito verificador correcto (módulo 10, pesos 3, 7, 1)."""
    if len(clabe or '') != 18 or not clabe.isdigit():
        return False
    suma = sum((int(d) * _PESOS_CLABE[i % 3]) % 10 for i, d in enumerate(clabe[:17]))
    return (10 - suma % 10) % 10 == int(clabe[17])


def cuenta_de_dispersion(clabe, numero, es_bbva):
    """``(tipo, cuenta, banco)`` para el renglón, o ``(None, motivo, None)``.

    ``clabe``: la CLABE de la cuenta (``l10n_mx_edi_clabe``); ``numero``: el
    número de cuenta (``acc_number``); ``es_bbva``: el banco de la cuenta es
    BBVA."""
    clabe = solo_digitos(clabe)
    numero = solo_digitos(numero)
    if not clabe and len(numero) == 18:
        clabe = numero
    if clabe:
        if not clabe_valida(clabe):
            return None, "CLABE inválida (%s)" % clabe, None
        if clabe[:3] == BANCO_BBVA:
            return TIPO_BBVA, clabe[7:17], BANCO_BBVA
        return TIPO_CLABE, clabe, clabe[:3]
    if len(numero) == 10 and es_bbva:
        return TIPO_BBVA, numero, BANCO_BBVA
    if numero:
        return None, "Sin CLABE y la cuenta %s no es BBVA de 10 dígitos" % numero, None
    return None, "Sin cuenta bancaria", None


def nombre_banco(nombre):
    """Mayúsculas ASCII sin acentos ni signos (la Ñ queda N), 40 posiciones."""
    texto = unicodedata.normalize('NFKD', nombre or '').encode('ascii', 'ignore').decode('ascii').upper()
    texto = ''.join(c if c.isalnum() or c == ' ' else ' ' for c in texto)
    return ' '.join(texto.split())[:40]


def centavos(importe):
    return int(round(float(importe or 0.0) * 100))


def renglon(consecutivo, tipo, cuenta, importe, nombre, banco):
    linea = '%09d%s%s%015d%s%s000' % (consecutivo, ' ' * 16, (tipo + cuenta).ljust(22), centavos(importe),
                                       nombre_banco(nombre).ljust(40), banco)
    if len(linea) != LARGO_RENGLON:
        raise ValueError("Renglón de %d posiciones: %r" % (len(linea), linea))
    return linea


def armar(pagos):
    """Reparte los pagos en los dos archivos.

    ``pagos``: dicts con ``nombre``, ``importe`` (efectivo), ``clabe``,
    ``numero``, ``es_bbva`` y lo que se quiera para identificarlo (``clave``),
    ya en el orden del archivo. Devuelve ``{'bbva': [...], 'interbancario':
    [...], 'pendientes': [...]}``: los dos primeros con ``renglon`` además de
    los datos; en ``pendientes`` van los que no se pueden pagar, con
    ``motivo``. Los de importe cero o negativo no salen en ningún archivo y van
    a pendientes."""
    res = {'bbva': [], 'interbancario': [], 'pendientes': []}
    for pago in pagos:
        if centavos(pago.get('importe')) <= 0:
            res['pendientes'].append(dict(pago, motivo="Importe en efectivo cero o negativo"))
            continue
        tipo, cuenta, banco = cuenta_de_dispersion(pago.get('clabe'), pago.get('numero'), pago.get('es_bbva'))
        if tipo is None:
            res['pendientes'].append(dict(pago, motivo=cuenta))
            continue
        destino = res['bbva'] if tipo == TIPO_BBVA else res['interbancario']
        linea = renglon(len(destino) + 1, tipo, cuenta, pago['importe'], pago['nombre'], banco)
        destino.append(dict(pago, tipo=tipo, cuenta=cuenta, banco=banco, renglon=linea))
    return res


def repartir_pension(importe, porcentajes):
    """Reparte la pensión retenida a un trabajador entre sus beneficiarios.

    ``porcentajes``: el porcentaje de cada beneficiario, en el orden del
    archivo. Cada uno recibe su porcentaje redondeado al centavo y el último
    se lleva lo que falte, para que la suma sea exactamente lo retenido (NOI,
    semana 50 de 2026: 1,915.30 al 40/30/30 = 766.12 + 574.59 + 574.59). Si
    los porcentajes no suman 100 se reparte en proporción a ellos."""
    total = centavos(importe)
    suma = float(sum(porcentajes))
    if total <= 0 or not porcentajes or suma <= 0:
        return [0.0] * len(porcentajes)
    partes = [int(round(total * pct / suma)) for pct in porcentajes[:-1]]
    partes.append(total - sum(partes))
    return [p / 100.0 for p in partes]


def contenido(renglones):
    """Texto del archivo: cada renglón con CRLF, también el último."""
    return ''.join(r['renglon'] + FIN_DE_LINEA for r in renglones)


def total(renglones):
    return sum(centavos(r['importe']) for r in renglones) / 100.0
