# -*- coding: utf-8 -*-
"""Cálculo de bajas y negociaciones de salida (1.51.0), sin Odoo, para probarlo con pytest
puro (``tests_puros/nomina/test_baja_calculo.py``). El modelo está en ``models/baja.py``.

Pedido de Jose (8-dic-2026): un lugar en Nómina para las bajas que calcule todo solo. Lo que
aquí se calcula son los **días y bases** que entran al recibo de finiquito (estructura 11,
«Finiquito y liquidación»); el dinero, los impuestos y el neto salen del recibo mismo, con las
reglas de la base, para que la baja y el recibo nunca digan cosas distintas.

Criterios (los del finiquito de Genaro Oscar González, Q-117, contra el de RH en NOI):

* Vacaciones del año de servicio en curso, proporcionales: días LFT del año (art. 76, reforma
  2023) × días desde el último aniversario / 365. Se restan las tomadas en ese año. Oscar (alta
  9-mar-2026, baja 11-dic-2026): 12 × 278 / 365 = 9.14, menos 3 tomadas = 6.14 (RH: 6.14).
* Prima vacacional sobre los días proporcionales completos (la de los días tomados no se ha
  pagado: se paga en el aniversario). RH: prima sobre 9.14.
* Aguinaldo proporcional: días del grupo (16 quincenales, 25 planta) × días del año trabajados
  / 365. Oscar: 16 × 278 / 365 = 12.19 (RH: 12.19).
* Prima de antigüedad (art. 162 LFT): 12 días por año (con fracción) al salario diario, topado
  a 2 salarios mínimos. Se paga en despido (justificado o no), fin de contrato, fallecimiento o
  incapacidad; en renuncia o mutuo acuerdo solo con 15 años o más.
* Indemnización (despido injustificado, arts. 48 y 50 LFT): 3 meses (90 días) más, si se
  incluye, 20 días por año proporcionales (Jose, 8-dic-2026), al salario integrado: salario
  diario × (1 + aguinaldo/365 + vacaciones × prima/365) + premios. Oscar: 992.11 × 1.052055 +
  20 % de premios = 1,242.17."""
from datetime import date, timedelta

CENTAVO = 0.005
DIAS_QUINCENA = 15.2083   # 365 / 24, como NOI

CAUSAS = [
    ('renuncia', "Renuncia voluntaria"),
    ('mutuo', "Mutuo consentimiento"),
    ('despido_injustificado', "Despido sin causa justificada"),
    ('despido_justificado', "Despido justificado (art. 47 LFT)"),
    ('fin_contrato', "Fin de contrato por tiempo u obra"),
    ('fallecimiento', "Fallecimiento o incapacidad"),
]
# Causas en que la prima de antigüedad se paga sin importar los años (art. 162 fracc. III LFT:
# «por cualquier otra causa»). En renuncia y mutuo acuerdo solo con 15 años o más.
CAUSAS_PRIMA_ANTIGUEDAD = ('despido_injustificado', 'despido_justificado', 'fin_contrato', 'fallecimiento')
ANIOS_PRIMA_ANTIGUEDAD_RENUNCIA = 15
# Causas con indemnización legal (3 meses y, si se incluyen, 20 días por año).
CAUSAS_INDEMNIZACION = ('despido_injustificado',)


def dias_vacaciones_lft(anio_de_servicio):
    """Días de vacaciones por año de servicio (LFT art. 76, reforma 2023): 12, 14, 16, 18, 20
    los primeros cinco años; después 22 y dos más por cada cinco años. Igual que en imss.py."""
    anio = max(1, int(anio_de_servicio))
    if anio <= 5:
        return 10 + 2 * anio
    return 22 + 2 * ((anio - 6) // 5)


def _aniversario(alta, anios):
    """Fecha en que se cumplen ``anios`` desde ``alta`` (29-feb → 28-feb)."""
    try:
        return alta.replace(year=alta.year + anios)
    except ValueError:
        return alta.replace(year=alta.year + anios, day=28)


def antiguedad(alta, baja):
    """``(años completos, días del año en curso, años con fracción)`` de ``alta`` a ``baja``,
    contando los dos días. Los años con fracción son días totales / 365."""
    if not alta or not baja or baja < alta:
        return 0, 0, 0.0
    completos = baja.year - alta.year
    if (baja.month, baja.day) < (alta.month, alta.day):
        completos -= 1
    completos = max(completos, 0)
    ultimo = _aniversario(alta, completos)
    dias_en_curso = (baja - ultimo).days + 1
    total = (baja - alta).days + 1
    return completos, dias_en_curso, total / 365.0


def vacaciones_proporcionales(alta, baja):
    """Días de vacaciones ganados en el año de servicio en curso hasta la baja."""
    completos, dias_en_curso, _anios = antiguedad(alta, baja)
    if not dias_en_curso:
        return 0.0
    return dias_vacaciones_lft(completos + 1) * min(dias_en_curso, 365) / 365.0


def ultimo_aniversario(alta, baja):
    """Inicio del año de servicio en curso (el alta o el último aniversario)."""
    completos, _d, _a = antiguedad(alta, baja)
    return _aniversario(alta, completos) if alta else None


def dias_trabajados_en_el_anio(alta, baja):
    """Días del 1-ene del año de la baja (o del alta, si fue después) a la baja, inclusive."""
    if not baja:
        return 0
    inicio = date(baja.year, 1, 1)
    if alta and alta > inicio:
        inicio = alta
    return max((baja - inicio).days + 1, 0)


def aguinaldo_proporcional(dias_aguinaldo, alta, baja, dias_no_pagados=0.0):
    """Días de aguinaldo proporcionales (art. 87 LFT)."""
    dias = dias_trabajados_en_el_anio(alta, baja) - (dias_no_pagados or 0.0)
    return max(dias, 0) * (dias_aguinaldo or 0.0) / 365.0


def paga_prima_antiguedad(causa, anios_completos):
    if causa in CAUSAS_PRIMA_ANTIGUEDAD:
        return True
    return anios_completos >= ANIOS_PRIMA_ANTIGUEDAD_RENUNCIA


def prima_antiguedad(causa, anios_completos, anios_fraccion, salario_diario, salario_minimo):
    """Importe de la prima de antigüedad: 12 días por año con fracción, al salario diario topado
    a dos salarios mínimos (arts. 162 y 486 LFT). 0 si la causa no la paga."""
    if not paga_prima_antiguedad(causa, anios_completos):
        return 0.0
    base = salario_diario or 0.0
    if salario_minimo:
        base = min(base, 2 * salario_minimo)
    return round(12 * (anios_fraccion or 0.0) * base, 2)


def salario_integrado(salario_diario, dias_aguinaldo, dias_vacaciones, tasa_prima, pct_premios=0.0):
    """Salario integrado para la indemnización (art. 84 LFT): diario × (1 + aguinaldo/365 +
    vacaciones × prima/365) + premios (porcentaje del diario)."""
    sd = salario_diario or 0.0
    factor = 1 + ((dias_aguinaldo or 0.0) + (dias_vacaciones or 0.0) * (tasa_prima or 0.0)) / 365.0
    return sd * factor + sd * (pct_premios or 0.0) / 100.0


def indemnizacion(causa, base_diaria, anios_fraccion, incluir_20_dias=True):
    """``(3 meses, 20 días por año)`` de la indemnización legal; ceros si la causa no la paga."""
    if causa not in CAUSAS_INDEMNIZACION:
        return 0.0, 0.0
    tres_meses = round(90 * (base_diaria or 0.0), 2)
    veinte = round(20 * (anios_fraccion or 0.0) * (base_diaria or 0.0), 2) if incluir_20_dias else 0.0
    return tres_meses, veinte


def inicio_de_quincena(fecha):
    return fecha.replace(day=1 if fecha.day <= 15 else 16)


def fin_de_quincena(fecha):
    if fecha.day <= 15:
        return fecha.replace(day=15)
    siguiente = date(fecha.year + (fecha.month == 12), fecha.month % 12 + 1, 1)
    return siguiente - timedelta(days=1)


def dias_sueldo_pendiente(periodicidad, inicio, baja):
    """Días de sueldo que se deben de ``inicio`` (el día después del último recibo normal) a la
    baja. En la quincenal, si lo pendiente arranca al inicio de la quincena, se paga como NOI:
    15.2083 menos los días naturales de la quincena que ya no trabajó (Oscar, 1 a 11 de
    diciembre: 15.2083 − 4 = 11.2083)."""
    if not inicio or not baja or baja < inicio:
        return 0.0
    naturales = (baja - inicio).days + 1
    if periodicidad == 'bi-weekly' and inicio == inicio_de_quincena(inicio) and baja <= fin_de_quincena(inicio):
        dias_quincena = (fin_de_quincena(inicio) - inicio).days + 1
        return round(DIAS_QUINCENA - (dias_quincena - naturales), 4)
    return float(naturales)


def mas_dias_habiles(fecha, dias, inhabiles=()):
    """La fecha ``dias`` días hábiles después de ``fecha`` (sin sábados, domingos ni ``inhabiles``).
    Aviso de baja al IMSS: 5 días hábiles (LSS art. 15 fracc. I)."""
    actual = fecha
    contados = 0
    while contados < dias:
        actual += timedelta(days=1)
        if actual.weekday() < 5 and actual not in inhabiles:
            contados += 1
    return actual


def limite_aviso_imss(fecha_baja, inhabiles=()):
    """Último día para el aviso de baja al IMSS: 5 días hábiles contando el día de la baja si es
    hábil (LSS art. 15 fracc. I). Lorena, 9-dic-2026: baja el viernes 11-dic → vence el jueves 17."""
    return mas_dias_habiles(fecha_baja - timedelta(days=1), 5, inhabiles)


def resolver_monto(neto_de, objetivo, x0=0.0, x1=None, tolerancia=CENTAVO, maximo=25):
    """El importe ``x`` ≥ 0 que hace ``neto_de(x) == objetivo`` (método de la secante).

    ``neto_de`` es el neto del recibo con ``x`` de indemnización/gratificación: crece con ``x``
    por tramos rectos (la exención y la tasa del ISR cambian por tramos), así que la secante
    llega en pocas vueltas. Devuelve ``(x, neto)``; ``x`` puede quedar negativo si el objetivo
    es menor que el neto sin pago extra: quien llama decide qué hacer."""
    f0 = neto_de(x0)
    if abs(f0 - objetivo) <= tolerancia:
        return x0, f0
    if x1 is None:
        x1 = x0 + max(objetivo - f0, 1.0)
    f1 = neto_de(x1)
    for _i in range(maximo):
        if abs(f1 - objetivo) <= tolerancia:
            return x1, f1
        pendiente = (f1 - f0) / (x1 - x0) if x1 != x0 else 0.0
        if abs(pendiente) < 1e-9:
            pendiente = 1.0
        x2 = x1 + (objetivo - f1) / pendiente
        x0, f0 = x1, f1
        x1, f1 = x2, neto_de(x2)
    return x1, f1
