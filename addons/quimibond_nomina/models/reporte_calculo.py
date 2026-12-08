# -*- coding: utf-8 -*-
"""Cálculo puro de los reportes de nómina con el formato de NOI (sin Odoo).

Los reportes de NOI agrupan las líneas del recibo en **conceptos** con clave
propia (P001 SUELDO, D001 ISR…) y clave del SAT. En Odoo cada concepto puede
salir de varias reglas: SUELDO es ``BASIC`` + ``DESC_FALTAS``, HORAS EXTRAS es
``HE_TAX`` (gravado) + ``HE_EXEMPT`` (exento), el ISR que NOI imprime es el ISR
menos el subsidio aplicado. El catálogo (``qb.nomina.concepto.noi``) dice qué
reglas forman cada concepto; aquí sólo se suma.

Convención de signos (la de las líneas del recibo de Odoo):

* percepción: importe = Σ total de sus reglas (las percepciones son positivas);
* deducción e informativo: importe = −Σ total (las deducciones son negativas);
* un código con ``-`` al frente entra con el signo contrario. ``IMSS`` usa
  ``-IMSS_EMPLOYEE_TOTAL`` porque esa línea de Odoo es positiva.

Un concepto de tipo ``ignorar`` sólo saca sus reglas de ese reporte automático.

Una percepción marcada ``en_especie`` (vales de despensa) suma al neto del
recibo pero no se paga en efectivo: el «Total en efectivo» es el neto menos lo
que va en especie (1.25.0).

Lo que tiene concepto de CFDI (``l10n_mx_concept``), sale en el recibo, no
está en el catálogo y no es cero se reporta solo, con el nombre de la regla y
sin clave NOI: así nada del recibo se pierde aunque falte darlo de alta.

Las claves de NOI no son las mismas en todas las nóminas (1.29.0): NOI tiene
un catálogo por nómina (semanal, quincenal Toluca y quincenal CDMX, que es otra
empresa en NOI). Horas sencillas (``H_SENC``) es P017 OTRAS PERCEPCIONES en la
semanal y P021 en la quincenal (allá P017 es PREMIO DE PRODUCTIVIDAD); P015 es
LOGRO DE OBJETIVOS en la semanal y PREMIOS DE ASISTENCIA en las quincenales; el
fondo de ahorro del trabajador es D006, salvo en CDMX, donde es D008. Cada
concepto dice a qué nóminas aplica (``nominas``) y cada recibo se arma sólo con
los suyos (``conceptos_para``). La nómina del recibo sale del prefijo de la
referencia del trabajador (``S-``, ``Q-``, ``C-``, como en NOI) y, sin prefijo,
de la periodicidad de su contrato. Como la misma clave puede ser dos conceptos,
la llave de un concepto es clave y nombre (``llave_concepto``).

Ajuste al subsidio (1.29.0): cuando en la última nómina del mes el subsidio
para el empleo que ya se dio en las anteriores se revierte, Odoo deja la línea
``SUBSIDY`` en negativo y el ISR que se retiene ya lo incluye (D001 = ISR +
reversa, igual que NOI). NOI además imprime el par informativo que pide el
CFDI: P105 ISR AJUSTADO POR SUBSIDIO (otro pago SAT 007) y D103 AJUSTE AL
SUBSIDIO CAUSADO (deducción SAT 107), por el mismo importe, que se anulan en
el neto. ``conceptos_de_recibo`` los agrega (``AJUSTE_SUBSIDIO``) y no
imprime el subsidio aplicado (D111) en negativo.

Este archivo no importa Odoo para poder probarlo con pytest puro
(``tests_puros/nomina``)."""

TIPOS = ('percepcion', 'deduccion', 'informativo', 'ignorar')
NOMINAS = ('semanal', 'quincenal', 'cdmx')
# Prefijo de la referencia del trabajador (como en NOI y en el CFDI: S-1, Q-14, C-26) → nómina.
PREFIJO_A_NOMINA = {'S': 'semanal', 'Q': 'quincenal', 'C': 'cdmx'}
# Sin prefijo, la periodicidad del contrato (hr.version.schedule_pay). La quincenal es «bi-weekly».
PERIODICIDAD_A_NOMINA = {'weekly': 'semanal', 'bi-weekly': 'quincenal', 'semi-monthly': 'quincenal'}
_ORDEN_TIPO = {t: i for i, t in enumerate(TIPOS)}
# Reversa del subsidio del mes (SUBSIDY negativo): el par de NOI, igual en las tres nóminas (semana 49 de 2026).
AJUSTE_SUBSIDIO = {
    'codigo': 'SUBSIDY',
    'percepcion': ('P105', 'ISR AJUSTADO POR SUBSIDIO', '007'),
    'deduccion': ('D103', 'AJUSTE AL SUBSIDIO CAUSADO', '107'),
}
CFDI_A_TIPO = {'perception': 'percepcion', 'deduction': 'deduccion', 'other': 'informativo'}


def parsear_codigos(texto):
    """``'ISR, SUBSIDY,-X'`` → ``[('ISR', 1), ('SUBSIDY', 1), ('X', -1)]``."""
    res = []
    for parte in (texto or '').replace(';', ',').replace('\n', ',').split(','):
        parte = parte.strip()
        if not parte:
            continue
        signo = 1
        if parte.startswith('-'):
            signo, parte = -1, parte[1:].strip()
        elif parte.startswith('+'):
            parte = parte[1:].strip()
        if parte:
            res.append((parte, signo))
    return res


def nomina_del_recibo(referencia, schedule_pay=None):
    """``('Q-14', …)`` → ``'quincenal'``; ``('C-26', …)`` → ``'cdmx'``; sin prefijo conocido,
    ``'weekly'`` → ``'semanal'`` y ``'bi-weekly'`` → ``'quincenal'``; si no, ``None``."""
    prefijo, guion, _resto = (referencia or '').strip().partition('-')
    if guion and prefijo.upper() in PREFIJO_A_NOMINA:
        return PREFIJO_A_NOMINA[prefijo.upper()]
    return PERIODICIDAD_A_NOMINA.get(schedule_pay or '')


def conceptos_para(conceptos, nomina):
    """Los conceptos del catálogo que aplican a un recibo de esa nómina. Sin nómina
    conocida, sólo los que aplican a todas. Un concepto sin ``nominas`` aplica a todas."""
    res = []
    for c in conceptos:
        nominas = set(c.get('nominas') or NOMINAS)
        if (nomina in nominas) if nomina else nominas >= set(NOMINAS):
            res.append(c)
    return res


def llave_concepto(clave, nombre):
    """Llave de un concepto en el resumen y en el Excel: ``'P015 PREMIOS DE ASISTENCIA'``.
    Con la clave sola, P015 de la semanal (logro de objetivos) y de la quincenal
    (premio de asistencia) se sumarían en una columna al sacar un periodo con las dos."""
    return '%s %s' % (clave, nombre) if clave else (nombre or '')


def r2(valor):
    return round(valor + 0.0, 2) + 0.0


def clave_orden(clave, nombre=''):
    """Orden de NOI: por clave (P001 < P003 < P010); sin clave, al final por nombre."""
    return (0 if clave else 1, clave or '', nombre or '')


def clave_empleado_orden(referencia):
    """``S-2`` antes que ``S-10``; luego Q-, C-… por prefijo. Sin referencia al final."""
    ref = (referencia or '').strip()
    if not ref:
        return ('~', 0, '')
    prefijo, _, numero = ref.rpartition('-')
    try:
        return (prefijo, int(numero), ref)
    except ValueError:
        return (prefijo or ref, 0, ref)


def conceptos_de_recibo(lineas, conceptos):
    """Agrupa las líneas de UN recibo en conceptos de NOI.

    :param lineas: ``{codigo: {'total': float, 'nombre': str, 'en_recibo': bool,
        'cfdi_tipo': 'perception'|'deduction'|'other'|None, 'sat': str,
        'gravable': bool}}``
    :param conceptos: lista de ``{'id', 'clave', 'nombre', 'tipo', 'sat',
        'codigos', 'codigos_exento', 'secuencia', 'en_especie'}`` (``codigos`` y
        ``codigos_exento`` en texto, como en el catálogo), ya filtrados a la
        nómina del recibo con ``conceptos_para``.
    :return: lista de renglones ``{'llave', 'clave', 'nombre', 'tipo', 'sat',
        'importe', 'gravado', 'exento', 'especie'}`` con importe distinto de
        cero, en el orden de NOI.
    """
    usados = set()
    renglones = []
    for c in conceptos:
        codigos = parsear_codigos(c.get('codigos'))
        exentos = {cod for cod, _s in parsear_codigos(c.get('codigos_exento'))}
        if not codigos:
            continue
        if c['tipo'] == 'ignorar':
            # Reglas con concepto de CFDI que no son un renglón propio (GROSS_WITHOUT_HOLIDAY repite el
            # sueldo): sólo se sacan del reporte automático.
            usados.update(cod for cod, _s in codigos)
            continue
        signo_tipo = 1 if c['tipo'] == 'percepcion' else -1
        importe = exento = 0.0
        for cod, signo in codigos:
            usados.add(cod)
            linea = lineas.get(cod)
            if not linea:
                continue
            valor = signo_tipo * signo * (linea.get('total') or 0.0)
            importe += valor
            if cod in exentos:
                exento += valor
        importe = r2(importe)
        if abs(importe) < 0.005:
            continue
        if c['tipo'] == 'informativo' and importe < 0:
            # Subsidio aplicado en negativo = reversa del subsidio del mes: va como el par P105/D103 (abajo).
            continue
        exento = r2(exento) if c['tipo'] == 'percepcion' else 0.0
        gravado = r2(importe - exento) if c['tipo'] == 'percepcion' else 0.0
        renglones.append({
            'llave': llave_concepto(c.get('clave'), c.get('nombre')),
            'clave': c.get('clave') or '',
            'nombre': c.get('nombre') or '',
            'tipo': c['tipo'],
            'sat': c.get('sat') or '',
            'importe': importe,
            'gravado': gravado,
            'exento': exento,
            'especie': bool(c.get('en_especie')) and c['tipo'] == 'percepcion',
            'secuencia': c.get('secuencia', 0),
        })
    # Lo que el catálogo no cubre y sí va en el CFDI: se reporta con el nombre de la regla.
    for cod, linea in lineas.items():
        if cod in usados or not linea.get('en_recibo'):
            continue
        tipo = CFDI_A_TIPO.get(linea.get('cfdi_tipo') or '')
        if not tipo:
            continue
        signo_tipo = 1 if tipo == 'percepcion' else -1
        importe = r2(signo_tipo * (linea.get('total') or 0.0))
        if abs(importe) < 0.005:
            continue
        gravable = linea.get('gravable')
        renglones.append({
            'llave': 'regla:%s' % cod,
            'clave': '',
            'nombre': linea.get('nombre') or cod,
            'tipo': tipo,
            'sat': linea.get('sat') or '',
            'importe': importe,
            'gravado': importe if tipo == 'percepcion' and gravable else 0.0,
            'exento': importe if tipo == 'percepcion' and not gravable else 0.0,
            'especie': False,
            'secuencia': 9999,
        })
    reversa = r2(-((lineas.get(AJUSTE_SUBSIDIO['codigo']) or {}).get('total') or 0.0))
    if reversa >= 0.005:
        for tipo in ('percepcion', 'deduccion'):
            clave, nombre, sat = AJUSTE_SUBSIDIO[tipo]
            renglones.append({
                'llave': llave_concepto(clave, nombre), 'clave': clave, 'nombre': nombre, 'tipo': tipo,
                'sat': sat, 'importe': reversa, 'gravado': 0.0, 'exento': 0.0, 'especie': False,
                'secuencia': 9998,
            })
    renglones.sort(key=lambda r: (_ORDEN_TIPO[r['tipo']],) + clave_orden(r['clave'], r['nombre']))
    return renglones


def totales_de_recibo(renglones, neto=None):
    """Totales del bloque de un trabajador, como el pie de cada recibo de NOI."""
    perc = r2(sum(r['importe'] for r in renglones if r['tipo'] == 'percepcion'))
    ded = r2(sum(r['importe'] for r in renglones if r['tipo'] == 'deduccion'))
    calculado = r2(perc - ded)
    res = {
        'percepciones': perc,
        'deducciones': ded,
        'gravado': r2(sum(r['gravado'] for r in renglones if r['tipo'] == 'percepcion')),
        'exento': r2(sum(r['exento'] for r in renglones if r['tipo'] == 'percepcion')),
        'informativo': r2(sum(r['importe'] for r in renglones if r['tipo'] == 'informativo')),
        'neto': calculado if neto is None else r2(neto),
        'especie': r2(sum(r['importe'] for r in renglones if r['tipo'] == 'percepcion' and r.get('especie'))),
    }
    # Lo que el trabajador recibe en dinero: el neto menos los vales (como el «Total en efectivo» de NOI).
    res['efectivo'] = r2(res['neto'] - res['especie'])
    # Si el neto del recibo no es percepciones − deducciones, falta (o sobra) un concepto en el catálogo.
    res['diferencia'] = r2(res['neto'] - calculado)
    return res


def resumen(recibos):
    """Hoja final de NOI: importe, gravado y exento por concepto y los totales.

    :param recibos: lista de ``{'renglones': [...], 'totales': {...}}``.
    """
    por_llave = {}
    for rec in recibos:
        for r in rec['renglones']:
            acc = por_llave.setdefault(r['llave'], dict(r, importe=0.0, gravado=0.0, exento=0.0, trabajadores=0))
            acc['importe'] += r['importe']
            acc['gravado'] += r['gravado']
            acc['exento'] += r['exento']
            acc['trabajadores'] += 1
    filas = []
    for acc in por_llave.values():
        acc['importe'], acc['gravado'], acc['exento'] = r2(acc['importe']), r2(acc['gravado']), r2(acc['exento'])
        filas.append(acc)
    filas.sort(key=lambda r: (_ORDEN_TIPO[r['tipo']],) + clave_orden(r['clave'], r['nombre']))
    tot = [rec['totales'] for rec in recibos]
    return {
        'percepciones': [f for f in filas if f['tipo'] == 'percepcion'],
        'deducciones': [f for f in filas if f['tipo'] == 'deduccion'],
        'informativos': [f for f in filas if f['tipo'] == 'informativo'],
        'total_percepciones': r2(sum(t['percepciones'] for t in tot)),
        'total_gravado': r2(sum(t['gravado'] for t in tot)),
        'total_exento': r2(sum(t['exento'] for t in tot)),
        'total_deducciones': r2(sum(t['deducciones'] for t in tot)),
        'total_informativo': r2(sum(t['informativo'] for t in tot)),
        'neto': r2(sum(t['neto'] for t in tot)),
        'total_especie': r2(sum(t.get('especie', 0.0) for t in tot)),
        'total_efectivo': r2(sum(t.get('efectivo', t['neto']) for t in tot)),
        'diferencia': r2(sum(t['diferencia'] for t in tot)),
        'recibos': len(recibos),
    }


def por_concepto(recibos, llaves=None):
    """Reporte «Percepción/deducción» de NOI: por concepto, los trabajadores con
    su importe (y, en percepciones, gravado y exento) y el total. Un trabajador
    con varios recibos (varias semanas) se suma en un renglón.

    :param recibos: lista de ``{'empleado': {'id', 'clave', 'nombre'}, 'renglones': [...]}``.
    :param llaves: conjunto de llaves de concepto a incluir; ``None`` = todos.
    """
    conceptos = {}
    for rec in recibos:
        emp = rec['empleado']
        for r in rec['renglones']:
            if llaves is not None and r['llave'] not in llaves:
                continue
            c = conceptos.setdefault(r['llave'], {
                'llave': r['llave'], 'clave': r['clave'], 'nombre': r['nombre'], 'tipo': r['tipo'],
                'sat': r['sat'], 'empleados': {}, 'total': 0.0, 'gravado': 0.0, 'exento': 0.0})
            e = c['empleados'].setdefault(emp['id'], {'clave': emp['clave'], 'nombre': emp['nombre'], 'importe': 0.0,
                                                      'gravado': 0.0, 'exento': 0.0})
            for campo in ('importe', 'gravado', 'exento'):
                e[campo] += r[campo]
            c['total'] += r['importe']
            c['gravado'] += r['gravado']
            c['exento'] += r['exento']
    res = []
    for c in conceptos.values():
        empleados = [dict(e, importe=r2(e['importe']), gravado=r2(e['gravado']), exento=r2(e['exento']))
                     for e in c['empleados'].values()]
        empleados = [e for e in empleados if abs(e['importe']) >= 0.005]
        if not empleados:
            continue
        empleados.sort(key=lambda e: clave_empleado_orden(e['clave']))
        res.append(dict(c, empleados=empleados, total=r2(c['total']), gravado=r2(c['gravado']),
                        exento=r2(c['exento'])))
    res.sort(key=lambda c: (_ORDEN_TIPO[c['tipo']],) + clave_orden(c['clave'], c['nombre']))
    return res


# ---------------------------------------------------------------------------
# Lista de incidencias del periodo (1.41.0)
# ---------------------------------------------------------------------------
# La lista semanal (``qb.nomina.incidencias``) sale del checador y solo toma la
# nómina semanal. Para las quincenales (Toluca y CDMX) RH necesita ver lo mismo
# por persona: faltas, ausencias, tiempo extra, prima dominical y festivos. Aquí
# se arma con lo que ya está en Odoo: las entradas de cada recibo del lote y las
# ausencias aprobadas de la app Vacaciones que caen en su periodo.

NOMINA_ETIQUETA = {'semanal': 'Semanal', 'quincenal': 'Quincenal Toluca', 'cdmx': 'Quincenal CDMX'}
# Nómina → (periodicidad, sede) para filtrar el Excel. Sin nómina conocida (sin prefijo S-/Q-/C- y contrato
# que no es semanal ni quincenal, como los mensuales): «Otra».
NOMINA_PERIODICIDAD_SEDE = {'semanal': ('Semanal', 'Toluca'), 'quincenal': ('Quincenal', 'Toluca'),
                            'cdmx': ('Quincenal', 'México')}


def periodicidad_y_sede(nomina):
    """``'cdmx'`` → ``('Quincenal', 'México')``; ``None`` → ``('Otra', 'Otra')``."""
    return NOMINA_PERIODICIDAD_SEDE.get(nomina, ('Otra', 'Otra'))


# Entradas del recibo que son incidencias, en el orden de la lista semanal; las demás entradas del
# recibo (préstamos, vales, prima vacacional…) salen después, por nombre.
ENTRADAS_INCIDENCIA = ('FALTAS', 'HE_DOBLE', 'H_SENCILLA', 'DOM', 'FESTIVO', 'HE_DIAS')
# Tipo de entrada de trabajo de la ausencia → columna de la lista (como ``incidencias.py``).
CODIGOS_INCAPACIDAD = ('LEAVE1000', 'LEAVE1100', 'LEAVE1200')
CODIGO_SIN_GOCE = 'LEAVE90'
CODIGO_VACACIONES = 'LEAVE120'
AUSENCIAS = (('vacaciones', 'Vacaciones (días)'), ('incapacidad', 'Incapacidad (días)'),
             ('permiso', 'Permiso con goce (días)'), ('sin_goce', 'Permiso sin goce (días)'))


def categoria_ausencia(codigo_entrada, sin_goce=False):
    """Código del tipo de entrada de trabajo de la ausencia → ``vacaciones``, ``incapacidad``,
    ``sin_goce`` o ``permiso`` (cualquier otra ausencia aprobada)."""
    codigo = codigo_entrada or ''
    if codigo in CODIGOS_INCAPACIDAD:
        return 'incapacidad'
    if codigo == CODIGO_SIN_GOCE or sin_goce:
        return 'sin_goce'
    if codigo == CODIGO_VACACIONES:
        return 'vacaciones'
    return 'permiso'


def dias_en_periodo(desde, hasta, dias, p_desde, p_hasta):
    """Días de una ausencia (``desde``–``hasta``, ``dias`` según Odoo) que caen en el periodo.

    Completa dentro del periodo: sus días de Odoo (vacaciones en días hábiles, medio día, horas).
    Si solo una parte cae dentro: los días naturales de esa parte, sin pasar de los de Odoo.
    Fuera del periodo: 0."""
    hasta = hasta or desde
    if not desde or hasta < p_desde or desde > p_hasta:
        return 0.0
    if desde >= p_desde and hasta <= p_hasta:
        return r2(dias or 0.0)
    ini, fin = max(desde, p_desde), min(hasta, p_hasta)
    naturales = (fin - ini).days + 1
    return r2(min(naturales, dias) if dias else naturales)


def orden_entradas(codigos_nombres):
    """``{código: nombre}`` de las entradas que hay en los recibos → lista de códigos en el orden de
    la lista: primero las incidencias (``ENTRADAS_INCIDENCIA``) y luego las demás por nombre."""
    primero = [c for c in ENTRADAS_INCIDENCIA if c in codigos_nombres]
    resto = sorted((c for c in codigos_nombres if c not in ENTRADAS_INCIDENCIA),
                   key=lambda c: (codigos_nombres[c] or '', c))
    return primero + resto
