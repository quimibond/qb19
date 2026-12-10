# -*- coding: utf-8 -*-
"""57.208.0: estudio de habilidad como lo hace Calidad (formato F-IT-P-C14-02-01 de Eduardo Santiago).

Python puro (sin Odoo), para poder probarlo en ``tests_puros``. Lo comprobado el 2026-12-10 contra las
pestañas PESO, ESPESOR y ANCHO del libro «WJ042Q22JNN160 RAMA.» de Calidad (35 rollos, jun–ago 2026):

- **Desviación total (overall)**: desviación estándar de la muestra (n − 1). Da **Pp/Ppk**.
- **Desviación dentro (within)**: rango móvil promedio entre mediciones consecutivas ÷ d2 (1.128),
  en el orden en que se midieron (individuales, subgrupo de 1, como Minitab). Da **Cp/Cpk**.
- Pp = (LSE − LIE) / 6σ total; Ppk = mín(LSE − media, media − LIE) / 3σ total; Cp y Cpk igual con σ dentro.
  Con un solo límite, Pp/Cp no se calculan y Ppk/Cpk salen del lado que hay.
"""

D2 = 1.128  # constante d2 para rangos móviles de 2 mediciones


def capacidad(valores, lie=None, lse=None):
    """{n, media, sd, sd_dentro, pp, ppk, cp, cpk} de ``valores`` en el orden en que se midieron.

    ``lie``/``lse``: límites de especificación (None o False si no hay). Los índices que no se pueden
    calcular (menos de 2 datos, desviación cero, sin límites) quedan en None."""
    vals = [float(v) for v in valores]
    n = len(vals)
    out = {'n': n, 'media': None, 'sd': None, 'sd_dentro': None,
           'pp': None, 'ppk': None, 'cp': None, 'cpk': None}
    if not n:
        return out
    media = sum(vals) / n
    out['media'] = media
    if n < 2:
        return out
    sd = (sum((v - media) ** 2 for v in vals) / (n - 1)) ** 0.5
    rangos = [abs(b - a) for a, b in zip(vals, vals[1:])]
    sd_dentro = (sum(rangos) / len(rangos)) / D2
    out['sd'], out['sd_dentro'] = sd, sd_dentro
    tiene_lie = lie is not None and lie is not False
    tiene_lse = lse is not None and lse is not False
    for sigma, ancho, lado in ((sd, 'pp', 'ppk'), (sd_dentro, 'cp', 'cpk')):
        if not sigma:
            continue
        if tiene_lie and tiene_lse:
            out[ancho] = (lse - lie) / (6 * sigma)
        lados = []
        if tiene_lse:
            lados.append((lse - media) / (3 * sigma))
        if tiene_lie:
            lados.append((media - lie) / (3 * sigma))
        if lados:
            out[lado] = min(lados)
    return out
