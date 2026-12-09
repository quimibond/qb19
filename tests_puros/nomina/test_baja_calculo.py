# -*- coding: utf-8 -*-
"""Pytest puro de las bajas (quimibond_nomina 1.51.0, models/baja_calculo.py).

Caso de referencia: Genaro Oscar González (Q-117), alta 9-mar-2026, finiquito de RH en NOI con
baja 11-dic-2026 (correo de Jose, 8-dic-2026): vacaciones 9.14 días (6.14 tras 3 tomadas),
aguinaldo 12.19 días de 16, sueldo 11.2083 días (11,119.87 / 992.11)."""
import importlib.util
import os
from datetime import date

_RUTA = os.path.join(os.path.dirname(__file__), '..', '..', 'addons', 'quimibond_nomina', 'models',
                     'baja_calculo.py')
_spec = importlib.util.spec_from_file_location('qb_baja_calculo', _RUTA)
calc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(calc)

ALTA = date(2026, 3, 9)
BAJA = date(2026, 12, 11)
SD = 992.11


def test_antiguedad_oscar():
    completos, dias, anios = calc.antiguedad(ALTA, BAJA)
    assert completos == 0
    assert dias == 278
    assert round(anios, 4) == 0.7616


def test_antiguedad_con_aniversario():
    completos, dias, anios = calc.antiguedad(date(2020, 3, 9), date(2026, 3, 9))
    assert completos == 6 and dias == 1
    assert calc.ultimo_aniversario(date(2020, 3, 9), date(2026, 12, 11)) == date(2026, 3, 9)


def test_vacaciones_proporcionales_como_rh():
    assert round(calc.vacaciones_proporcionales(ALTA, BAJA), 2) == 9.14
    # Séptimo año de servicio: 22 días LFT.
    assert round(calc.vacaciones_proporcionales(date(2020, 3, 9), date(2026, 9, 8)), 2) == round(22 * 184 / 365, 2)


def test_aguinaldo_proporcional_como_rh():
    dias = calc.aguinaldo_proporcional(16, ALTA, BAJA)
    assert round(dias, 2) == 12.19
    # Importe de RH: 12,090.15.
    assert abs(dias * SD - 12090.15) < 0.1
    # Con alta en otro año cuenta desde el 1-ene.
    assert calc.dias_trabajados_en_el_anio(date(2020, 1, 1), date(2026, 1, 31)) == 31


def test_sueldo_pendiente_quincenal_como_noi():
    assert calc.dias_sueldo_pendiente('bi-weekly', date(2026, 12, 1), BAJA) == 11.2083
    assert round(11.2083 * SD, 0) == round(11119.87, 0)
    # Segunda quincena de febrero completa (13 días naturales) = 15.2083.
    assert calc.dias_sueldo_pendiente('bi-weekly', date(2027, 2, 16), date(2027, 2, 28)) == 15.2083
    # Arranque a media quincena: días naturales.
    assert calc.dias_sueldo_pendiente('bi-weekly', date(2026, 12, 5), BAJA) == 7.0
    assert calc.dias_sueldo_pendiente('weekly', date(2026, 12, 7), BAJA) == 5.0


def test_prima_antiguedad_por_causa():
    _c, _d, anios = calc.antiguedad(date(2026, 3, 9), date(2026, 12, 8))
    # Despido: 12 × años × 2 salarios mínimos 2026 (315.04). Recibo 5988: 5,696.61.
    assert calc.prima_antiguedad('despido_injustificado', 0, anios, SD, 315.04) == round(12 * anios * 630.08, 2)
    assert abs(calc.prima_antiguedad('despido_injustificado', 0, anios, SD, 315.04) - 5696.61) < 0.5
    # Renuncia o mutuo acuerdo: solo con 15 años o más (RH no la pagó a Oscar).
    assert calc.prima_antiguedad('renuncia', 0, anios, SD, 315.04) == 0.0
    assert calc.prima_antiguedad('mutuo', 0, anios, SD, 315.04) == 0.0
    assert calc.prima_antiguedad('renuncia', 15, 15.2, SD, 315.04) > 0


def test_salario_integrado_e_indemnizacion_oscar():
    integrado = calc.salario_integrado(SD, 16, 12, 0.25, 20)
    assert abs(integrado - 1242.17) < 0.01
    tres, veinte = calc.indemnizacion('despido_injustificado', integrado, 275 / 365.0)
    assert round(tres, 0) == round(111795.63, 0)
    assert abs(veinte - 18717.69) < 1
    assert calc.indemnizacion('despido_injustificado', integrado, 0.75, incluir_20_dias=False)[1] == 0.0
    assert calc.indemnizacion('renuncia', integrado, 0.75) == (0.0, 0.0)


def test_aviso_imss_cinco_dias_habiles():
    # Viernes 11-dic-2026 → viernes 18-dic-2026.
    assert calc.mas_dias_habiles(BAJA, 5) == date(2026, 12, 18)
    assert calc.mas_dias_habiles(BAJA, 5, inhabiles={date(2026, 12, 14)}) == date(2026, 12, 21)


def test_limite_aviso_imss_cuenta_el_dia_de_baja():
    # Lorena, 9-dic-2026: baja el viernes 11-dic → el aviso vence el jueves 17-dic.
    assert calc.limite_aviso_imss(BAJA) == date(2026, 12, 17)
    # Baja en sábado: cuenta desde el lunes siguiente.
    assert calc.limite_aviso_imss(date(2026, 12, 12)) == date(2026, 12, 18)


def test_resolver_monto_por_tramos():
    # Neto que sube 1:1 hasta 10,000 de pago y luego al 70 % (como un tramo de ISR).
    base = 19800.0

    def neto_de(x):
        return base + min(x, 10000) + max(x - 10000, 0) * 0.7

    x, neto = calc.resolver_monto(neto_de, 65000.0, x0=0.0, x1=30000.0, tolerancia=0.01)
    assert abs(neto - 65000.0) <= 0.01
    assert abs(x - (10000 + (65000 - base - 10000) / 0.7)) < 0.05


def test_resolver_monto_objetivo_igual_al_base():
    x, neto = calc.resolver_monto(lambda x: 1000 + x, 1000.0)
    assert x == 0.0 and neto == 1000.0
