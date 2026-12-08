# -*- coding: utf-8 -*-
"""Cálculo del SDI bimestral por salario variable (LSS art. 30-II), sin Odoo,
para probarlo con pytest. La pantalla y la tarea automática están en
``wizard/imss_sdi_bimestre.py``.

Reproduce la hoja de RH «MOD SALARIAL VARIABLES 5o BIMESTRE 2026» (correo
«MODIFICACIONES 5TO BIMESTRE 2026», 5 y 6-nov-2026):

    SDI = SD × factor + (variables + excedentes) / días del bimestre,  topado a 25 UMA

* Factor sin redondear: 1 + (días de aguinaldo + vacaciones LFT × prima) / 365,
  25 días y 41 % la planta semanal, 16 días y 25 % los quincenales.
* Recibos del bimestre: los que tienen más de la mitad de sus días dentro
  (la semana del 31-ago al 6-sep cuenta en septiembre-octubre, como en NOI).
* Días: naturales del bimestre dentro del contrato menos incapacidades
  (61 en septiembre-octubre; 43 con 18 de incapacidad).
* Excedentes (LSS art. 27): premios de asistencia y de puntualidad arriba del
  10 % del salario base de cotización de esos días (fracción VII) y despensa
  arriba del 40 % de la UMA diaria por día (fracción VI). Las horas extra
  dobles dentro de las 9 semanales no integran; las que pasan de 9 ya vienen
  en ``H_SENC`` («Otras percepciones») y entran completas como variable.
"""
UMA_TOPE_VECES = 25
PREMIO_TOPE = 0.10      # 10 % del SBC, cada premio por separado
DESPENSA_TOPE = 0.40    # 40 % de la UMA diaria


def bimestre_de(fecha):
    """(año, bimestre) del último bimestre cerrado antes de ``fecha``."""
    actual = (fecha.month - 1) // 2 + 1
    if actual == 1:
        return fecha.year - 1, 6
    return fecha.year, actual - 1


def recibo_en_bimestre(desde, hasta, inicio, fin):
    """True si más de la mitad de los días del recibo caen dentro del bimestre."""
    if not desde or not hasta or hasta < desde:
        return False
    total = (hasta - desde).days + 1
    dentro = (min(hasta, fin) - max(desde, inicio)).days + 1
    return dentro * 2 > total


def dias_bimestre(inicio, fin, alta=None, baja=None, dias_incapacidad=0):
    """Días naturales del bimestre dentro del contrato, menos incapacidades."""
    desde = max(inicio, alta) if alta else inicio
    hasta = min(fin, baja) if baja else fin
    if hasta < desde:
        return 0
    return max(0, (hasta - desde).days + 1 - int(dias_incapacidad or 0))


def excedente(monto, tope):
    return round(max(0.0, (monto or 0.0) - (tope or 0.0)), 2)


def calcular(sd, factor, dias, variables=0.0, premios=None, despensa=0.0, sbc_vigente=0.0, uma=0.0):
    """Devuelve el detalle del SDI del bimestre.

    ``premios``: {código: importe del bimestre} de asistencia y puntualidad.
    ``sbc_vigente``: SDI con el que cotizó en el bimestre (para el tope del 10 %);
    sin él, SD × factor."""
    premios = premios or {}
    base = sbc_vigente or sd * factor
    tope_premio = round(PREMIO_TOPE * base * dias, 2)
    exc_premios = round(sum(excedente(m, tope_premio) for m in premios.values()), 2)
    exc_despensa = excedente(despensa, DESPENSA_TOPE * (uma or 0.0) * dias) if uma else 0.0
    integra = round((variables or 0.0) + exc_premios + exc_despensa, 2)
    sdv = integra / dias if dias and integra else 0.0
    sdi = round(sd * factor + sdv, 2)
    tope = round(UMA_TOPE_VECES * uma, 2) if uma else 0.0
    return {
        'sdi_fijo': round(sd * factor, 2), 'excedente_premios': exc_premios,
        'excedente_despensa': exc_despensa, 'integra': integra, 'sdv': round(sdv, 4),
        'sdi_calculado': sdi, 'sdi_nuevo': min(sdi, tope) if tope else sdi, 'topado': bool(tope and sdi > tope),
    }

