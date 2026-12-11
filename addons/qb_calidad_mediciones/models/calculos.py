# -*- coding: utf-8 -*-
"""Cálculos sobre las mediciones de Calidad, sin Odoo (se prueban con pytest puro en ``tests_puros/calidad_mediciones``).

* Orden del libro → lote de producción: el libro trae «20023-J» y producción nombra el lote «20023 J2» (folio de la
  orden, letra del proceso del código del artículo y un número). Revisado el 10-dic-2026 en producción: el lote
  «20023 J2» de WJ042Q22JNN160 salió a TQ-1 en TL/OUT/13207.
* Proceso fuera de control (manual SPC de AIAG, carta de individuales): un punto fuera de la media ± 3 σ dentro
  (rango móvil ÷ 1.128, la misma σ del Cp/Cpk del SGI) o 7 seguidos del mismo lado de la media.
* Resumen por característica para el certificado.
* Especificación del libro contra la ficha técnica de acabado (con cambio de unidad m/cm/mm/in).
"""
import re

D2 = 1.128
MIN_PUNTOS_CONTROL = 20
RACHA = 7

# --------------------------------------------------------------------------------------------- orden → lote
_ORDEN_RE = re.compile(r'^\s*([A-Z]?\d+)\s*(?:-|\s)?\s*([A-Z])?\b', re.IGNORECASE)


def partir_orden(texto):
    """«20023-J» → ('20023', 'J'); «D2806-J» → ('D2806', 'J'); «20023» → ('20023', None); otra cosa → (None, None)."""
    m = _ORDEN_RE.match(str(texto or '').upper())
    if not m:
        return None, None
    return m.group(1), m.group(2)


def lote_de_la_orden(nombre_lote, folio, letra=None):
    """¿El lote «20023 J2» es de la orden con folio «20023» y letra «J»? No confunde 2002 con 20023."""
    if not folio:
        return False
    nombre = str(nombre_lote or '').upper().replace(' ', '')
    folio = folio.upper()
    if not nombre.startswith(folio):
        return False
    resto = nombre[len(folio):].lstrip('-')
    if not resto or resto[0].isdigit():
        return False
    return not letra or resto.startswith(letra.upper())


# --------------------------------------------------------------------------------------------- control
def limites_control(valores):
    """(media, σ dentro, LIC, LSC) de una carta de individuales; None si hay menos de MIN_PUNTOS_CONTROL."""
    vals = [float(v) for v in valores]
    if len(vals) < MIN_PUNTOS_CONTROL:
        return None
    media = sum(vals) / len(vals)
    rangos = [abs(b - a) for a, b in zip(vals, vals[1:])]
    sigma = (sum(rangos) / len(rangos)) / D2
    return media, sigma, media - 3 * sigma, media + 3 * sigma


def fuera_de_control(valores, revisar):
    """Índices de ``revisar`` (posiciones en ``valores``, en el orden en que se midieron) que rompen una regla.

    Devuelve ``{indice: ['limite' | 'racha']}``. Los límites salen de todos los valores (la carta completa)."""
    lim = limites_control(valores)
    if not lim:
        return {}
    media, sigma, lic, lsc = lim
    vals = [float(v) for v in valores]
    out = {}
    for i in revisar:
        razones = []
        if sigma and (vals[i] > lsc or vals[i] < lic):
            razones.append('limite')
        if i + 1 >= RACHA:
            tramo = vals[i + 1 - RACHA:i + 1]
            if all(v > media for v in tramo) or all(v < media for v in tramo):
                razones.append('racha')
        if razones:
            out[i] = razones
    return out


# --------------------------------------------------------------------------------------------- certificado
def limites(tolerancia_min, tolerancia_max):
    """(LIE, LSE) del punto de control, con None del lado que no tiene; sin tolerancia, (None, None).

    Misma regla que ``qb.calidad.volcado._qb_limites`` de qb_calidad_drive 1.0.3 (decisión de Jose, 10-dic-2026):
    «MIN 40» se guarda como mínima 40 y máxima 0, y una máxima menor que la mínima quiere decir «sin máximo».
    «MÁX -3» se guarda como −3 a 3 (valor absoluto)."""
    lo, hi = tolerancia_min or 0.0, tolerancia_max or 0.0
    if not (lo or hi):
        return None, None
    if hi < lo:
        return lo, None
    return lo, hi


def texto_limites(lie, lse):
    """«1.58 – 1.65», «≥ 40» o «≤ 3»; vacío sin límites."""
    if lie is not None and lse is not None:
        return '%g – %g' % (lie, lse)
    if lie is not None:
        return '≥ %g' % lie
    if lse is not None:
        return '≤ %g' % lse
    return ''


def resumen(valores, lie=None, lse=None):
    """{n, minimo, maximo, media, fuera, dictamen} de las mediciones de una característica en un lote.

    ``dictamen``: 'conforme' si todas caen dentro de los límites que haya (uno o los dos, ver ``limites``),
    'no_conforme' si alguna no, 'sin_tolerancia' si no hay ningún límite."""
    vals = [float(v) for v in valores]
    out = {'n': len(vals), 'minimo': min(vals) if vals else None, 'maximo': max(vals) if vals else None,
           'media': sum(vals) / len(vals) if vals else None, 'fuera': 0, 'dictamen': 'sin_tolerancia'}
    if not vals:
        out['dictamen'] = 'sin_datos'
        return out
    lie = None if lie is False else lie
    lse = None if lse is False else lse
    if lie is None and lse is None:
        return out
    out['fuera'] = sum(1 for v in vals if (lie is not None and v < lie) or (lse is not None and v > lse))
    out['dictamen'] = 'no_conforme' if out['fuera'] else 'conforme'
    return out


# --------------------------------------------------------------------------------------------- ficha
_LONGITUD_M = {'m': 1.0, 'mt': 1.0, 'mts': 1.0, 'cm': 0.01, 'mm': 0.001, 'in': 0.0254, 'pulg': 0.0254, '"': 0.0254}
_IGUALES = ({'g/m2', 'gr/m2', 'g/m²', 'gr/m²', 'gsm', 'g', 'gr'}, {'%'})


def _unidad(texto):
    return str(texto or '').strip().lower().replace(' ', '')


def factor_unidad(desde, hacia):
    """Factor para pasar un valor de la unidad ``desde`` a ``hacia``; None si no se pueden comparar."""
    a, b = _unidad(desde), _unidad(hacia)
    if a == b:
        return 1.0
    if a in _LONGITUD_M and b in _LONGITUD_M:
        return _LONGITUD_M[a] / _LONGITUD_M[b]
    for grupo in _IGUALES:
        if a in grupo and b in grupo:
            return 1.0
    return None


# Característica del libro (primera línea, sin acentos y en mayúsculas) → campos de la ficha de acabado.
CAMPOS_FICHA = {
    'PESO': ('peso_acabado', 'peso_acabado_tol', 'peso_acabado_tol_minus', 'peso_acabado_tol_unit', 'g/m2'),
    'ANCHO DE TELA': ('ancho_acabado', 'ancho_acabado_tol', 'ancho_acabado_tol_minus', 'ancho_acabado_tol_unit',
                      'cm'),
    'ESPESOR': ('espesor_acabado', 'espesor_acabado_tol', 'espesor_acabado_tol_minus', 'espesor_acabado_tol_unit',
                'in'),
    'ELONGACION LARGO': ('elongacion_largo_acabado', 'elongacion_largo_acabado_tol',
                         'elongacion_largo_acabado_tol_minus', 'elongacion_largo_acabado_tol_unit', '%'),
    'ELONGACION ANCHO': ('elongacion_ancho_acabado', 'elongacion_ancho_acabado_tol',
                         'elongacion_ancho_acabado_tol_minus', 'elongacion_ancho_acabado_tol_unit', '%'),
    'ENCOGIMIENTO LARGO': ('encogimiento_largo', 'encogimiento_largo_tol', 'encogimiento_largo_tol_minus',
                           'encogimiento_largo_tol_unit', '%'),
    'ENCOGIMIENTO ANCHO': ('encogimiento_ancho', 'encogimiento_ancho_tol', 'encogimiento_ancho_tol_minus',
                           'encogimiento_ancho_tol_unit', '%'),
}
# Así viene escrito en los libros de Calidad («ENGOGIMIENTO LARGO»).
SINONIMOS = {'ENGOGIMIENTO LARGO': 'ENCOGIMIENTO LARGO', 'ENGOGIMIENTO ANCHO': 'ENCOGIMIENTO ANCHO',
             'ANCHO': 'ANCHO DE TELA'}


def campos_ficha(caracteristica):
    nombre = str(caracteristica or '').strip().upper()
    return CAMPOS_FICHA.get(SINONIMOS.get(nombre, nombre))


def comparar_ficha(unidad_libro, nominal, lie, lse, ficha):
    """Compara la especificación del libro con la de la ficha.

    ``ficha``: {'nominal', 'mas', 'menos', 'unidad'} con los valores de la ficha, o None si no hay ficha o la
    característica no está en ella. Devuelve {'estado', 'nominal', 'lie', 'lse'} con la ficha en la unidad del libro.

    Estados: 'sin_ficha' (no hay ficha o no trae el dato), 'no_comparable' (unidades que no se pasan una a otra),
    'igual', 'distinta' (nominal o tolerancia distinta), 'sin_tolerancia_libro' (el libro no da nominal con tolerancia;
    solo se muestra la ficha)."""
    out = {'estado': 'sin_ficha', 'nominal': None, 'lie': None, 'lse': None}
    if not ficha or not ficha.get('nominal'):
        return out
    factor = factor_unidad(ficha.get('unidad'), unidad_libro)
    if factor is None:
        out['estado'] = 'no_comparable'
        return out
    nom = ficha['nominal'] * factor
    mas, menos = (ficha.get('mas') or 0.0) * factor, (ficha.get('menos') or 0.0) * factor
    out['nominal'] = nom
    if mas or menos:
        out['lie'], out['lse'] = nom - menos, nom + mas
    if nominal is None:
        out['estado'] = 'sin_tolerancia_libro'
        return out

    def igual(a, b):
        return a is not None and b is not None and abs(a - b) <= 1e-6 * max(1.0, abs(a), abs(b))

    mismo = igual(nom, nominal)
    if out['lie'] is not None:
        mismo = mismo and igual(out['lie'], lie) and igual(out['lse'], lse)
    out['estado'] = 'igual' if mismo else 'distinta'
    return out


def rendimiento(peso_gm2, ancho_m):
    """Metros por kg con el peso (g/m²) y el ancho (m) medidos: 1000 ÷ (peso × ancho). Es lo que el libro llama
    «RENDIMIENTO». El ancho del laboratorio es el total (con orillas), así que da menos m/kg que lo pesado en la lista
    de empaque: es informativo, no para el costeo."""
    if not peso_gm2 or not ancho_m:
        return None
    return 1000.0 / (peso_gm2 * ancho_m)


# --------------------------------------------------------------------------------------------- ancho relajado
def es_ancho_de_tela(caracteristica):
    """El ancho del libro («ANCHO DE TELA», «ANCHO DE TELA RELAJADA», con o sin « · RAMA»). No el encogimiento ni la
    elongación a lo ancho."""
    nombre = str(caracteristica or '').strip().upper()
    return nombre.startswith('ANCHO DE TELA')


def limites_spec_ficha(limite, nominal, mas, menos, en_pct=False, minimo=0.0, maximo=0.0):
    """(nominal, LIE, LSE) de un renglón de la pestaña Características de la ficha (``ficha.tecnica.spec``).

    ``limite``: 'tol' (nominal ± tolerancia, en unidades o en % si ``en_pct``), 'range' (mínimo a máximo, nominal al
    centro), 'max' o 'min' (un solo lado). None del lado que no tiene; sin datos, (None, None, None)."""
    nominal, mas, menos = nominal or 0.0, mas or 0.0, menos or 0.0
    minimo, maximo = minimo or 0.0, maximo or 0.0
    if limite == 'range':
        if not (minimo or maximo) or maximo < minimo:
            return None, None, None
        return round((minimo + maximo) / 2.0, 10), minimo, maximo
    if limite == 'max':
        return (None, None, maximo) if maximo else (None, None, None)
    if limite == 'min':
        return (None, minimo, None) if minimo else (None, None, None)
    if not nominal or not (mas or menos):
        return None, None, None
    if en_pct:
        mas, menos = nominal * mas / 100.0, nominal * menos / 100.0
    return nominal, round(nominal - menos, 10), round(nominal + mas, 10)


def texto_especificacion(nominal, lie, lse):
    """Especificación como la escribe el libro, para que ``qb_calidad_drive.models.libro.especificacion`` la lea igual:
    «1.71 +0.03/-0.025»; un solo lado, «MIN 1.6» o «MÁX 1.8»."""
    if nominal is not None and lie is not None and lse is not None:
        return '%g +%g/-%g' % (nominal, round(lse - nominal, 10), round(nominal - lie, 10))
    if lie is not None and lse is not None:
        return '%g – %g' % (lie, lse)
    if lie is not None:
        return 'MIN %g' % lie
    if lse is not None:
        return 'MÁX %g' % lse
    return ''
