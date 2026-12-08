# -*- coding: utf-8 -*-
"""Revisión de contratos contra la ley y los parámetros vigentes en una fecha
(sin Odoo, para probarlo con pytest).

No cambia ningún contrato: dice qué contrato no cumple, por qué, cuánto tiene
y cuánto debería tener. RH abre cada contrato y decide (normalmente una
versión nueva con la fecha en que entra el cambio).

Cada revisión es una función ``revision(c, p)`` que recibe los datos de UN
contrato (``c``) y los parámetros a la fecha (``p``) y devuelve ``None`` si
cumple o un ``dict`` con ``detalle``, ``actual`` y ``esperado``. Cuando cambia
la ley se agrega una función con ``@revision(...)`` y sale sola en la
pantalla; no hay que tocar nada más.

Datos del contrato (``c``), todos opcionales:
    salario_diario, sdi, factor_minimo, tasa_tiempo, horas_semana,
    tipo_contrato_codigo, regimen, jornada, registro_patronal, nss, curp,
    rfc, referencia, fin_contrato
Parámetros (``p``):
    fecha, minimo (salario mínimo diario), jornada_max (horas por semana),
    tope_sdi (25 UMA)
"""

REVISIONES = []

GRAVEDADES = [('error', "No cumple"), ('aviso', "Revisar")]

# c_TipoContrato del SAT (Nómina 1.2).
TIPOS_CONTRATO_SAT = {'01', '02', '03', '04', '05', '06', '07', '08', '09', '10', '99'}


def revision(codigo, nombre, gravedad='error'):
    """Registra una revisión. ``codigo`` es estable (se guarda en la línea)."""
    def deco(func):
        REVISIONES.append({'codigo': codigo, 'nombre': nombre, 'gravedad': gravedad, 'func': func})
        return func
    return deco


def opciones():
    """[(código, nombre)] para el campo de selección de la pantalla."""
    return [(r['codigo'], r['nombre']) for r in REVISIONES]


def dinero(valor):
    return '{:,.2f}'.format(valor or 0.0)


def minimo_del_contrato(c, p):
    """Salario mínimo diario que le toca al contrato: proporcional si es de
    jornada reducida (tasa de tiempo menor a 1)."""
    minimo = p.get('minimo') or 0.0
    tasa = c.get('tasa_tiempo') or 1.0
    if 0 < tasa < 1:
        minimo = minimo * tasa
    return round(minimo, 2)


def revisar(c, p, codigos=None):
    """Corre las revisiones (todas o las de ``codigos``) sobre un contrato."""
    hallazgos = []
    for r in REVISIONES:
        if codigos and r['codigo'] not in codigos:
            continue
        res = r['func'](c, p)
        if res:
            hallazgos.append(dict(res, codigo=r['codigo'], nombre=r['nombre'],
                                  gravedad=res.get('gravedad', r['gravedad'])))
    return hallazgos


# ----------------------------------------------------------------------
# Revisiones
# ----------------------------------------------------------------------
@revision('salario_minimo', "Salario debajo del mínimo")
def _salario_minimo(c, p):
    if not p.get('minimo'):
        return None
    sd = round(c.get('salario_diario') or 0.0, 2)
    minimo = minimo_del_contrato(c, p)
    if sd + 0.005 >= minimo:
        return None
    tasa = c.get('tasa_tiempo') or 1.0
    extra = " (proporcional a %.0f %% de la jornada)" % (tasa * 100) if 0 < tasa < 1 else ''
    return {'detalle': "Salario diario %s; el mínimo vigente es %s%s." % (dinero(sd), dinero(minimo), extra),
            'actual': sd, 'esperado': minimo}


@revision('sdi_menor', "SDI menor al que corresponde")
def _sdi_menor(c, p):
    sd = c.get('salario_diario') or 0.0
    factor = c.get('factor_minimo') or 0.0
    if not sd:
        return None
    sdi = round(c.get('sdi') or 0.0, 2)
    esperado = round(max(sd, minimo_del_contrato(c, p)) * (factor or 1.0), 2)
    if p.get('tope_sdi'):
        esperado = min(esperado, p['tope_sdi'])   # el SDI se topa a 25 UMA
    if sdi + 0.005 >= esperado:
        return None
    if not sdi:
        return {'detalle': "Sin SDI declarado ante el IMSS en el contrato.", 'actual': 0.0, 'esperado': esperado}
    return {'detalle': "SDI %s; con el salario diario y el factor de integración %.4f debería ser al menos %s."
                       % (dinero(sdi), factor or 1.0, dinero(esperado)),
            'actual': sdi, 'esperado': esperado}


@revision('jornada', "Jornada arriba del máximo legal")
def _jornada(c, p):
    maximo = p.get('jornada_max') or 0.0
    horas = c.get('horas_semana') or 0.0
    if not maximo or horas <= maximo + 0.01:
        return None
    return {'detalle': "El horario del contrato tiene %.1f horas por semana; el máximo es %.1f." % (horas, maximo),
            'actual': horas, 'esperado': maximo}


@revision('contrato_vencido', "Contrato vencido")
def _contrato_vencido(c, p):
    fin = c.get('fin_contrato')
    if not fin or not p.get('fecha') or fin >= p['fecha']:
        return None
    return {'detalle': "El contrato terminó el %s y el trabajador sigue activo." % fin.isoformat()}


@revision('datos_sat', "Datos para timbrar")
def _datos_sat(c, p):
    faltan = []
    if (c.get('tipo_contrato_codigo') or '') not in TIPOS_CONTRATO_SAT:
        faltan.append("tipo de contrato con clave del SAT (tiene «%s»)" % (c.get('tipo_contrato_codigo') or 'vacío'))
    if (c.get('regimen') or '') in ('', '99'):
        faltan.append("tipo de régimen (tiene «%s»)" % (c.get('regimen') or 'vacío'))
    if not c.get('jornada'):
        faltan.append("tipo de jornada")
    if not c.get('registro_patronal'):
        faltan.append("registro patronal")
    if len(''.join(ch for ch in (c.get('nss') or '') if ch.isdigit())) != 11:
        faltan.append("NSS de 11 dígitos")
    if len((c.get('curp') or '').strip()) != 18:
        faltan.append("CURP de 18 caracteres")
    if len((c.get('rfc') or '').strip()) != 13:
        faltan.append("RFC de 13 caracteres")
    if not c.get('referencia'):
        faltan.append("referencia de empleado (S-, Q-, C-)")
    if not faltan:
        return None
    return {'detalle': "Falta o está mal: " + "; ".join(faltan) + "."}
