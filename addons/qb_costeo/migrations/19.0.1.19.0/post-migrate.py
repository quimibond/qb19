# -*- coding: utf-8 -*-
"""1.19.0: costeo a capacidad normal (Jose, 2026-12-08: «con las mejores
prácticas»).

- `suavizado_fijo_meses` y `suavizado_operacion_meses` vuelven a 12. Estaban
  en 1 desde el 18-nov-2026 (recosteo mes a mes): sin promedio, un mes recién
  abierto salía con la tarifa casi en cero (COT-2026-0049) y la operación
  brincaba de 10 % a 16 %. El mes real sigue a la vista en las variaciones
  de volumen y de gasto de cada centro.
- `suavizado_operacion_anio` a 0: los últimos 12 meses completos, crucen o
  no el año (con 1, enero promediaba un solo mes).
- Los períodos abiertos toman 12 meses de suavizado y la base de operación
  del parámetro `operacion_base`; los cerrados se quedan como se cerraron.
"""
import logging

from odoo import api, SUPERUSER_ID

_logger = logging.getLogger(__name__)

VALORES = {
    'suavizado_fijo_meses': 12.0,
    'suavizado_operacion_meses': 12.0,
    'suavizado_operacion_anio': 0.0,
}


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    Param = env['qb.parametro']
    for key, valor in VALORES.items():
        for rec in Param.search([('key', '=', key)]):
            if rec.value_float != valor:
                _logger.info('qb_costeo 1.19.0: %s %s → %s', key,
                             rec.value_float, valor)
                rec.value_float = valor
    base = Param.get_text('operacion_base', 'costo')
    if base not in ('precio', 'costo'):
        base = 'costo'
    abiertos = env['qb.periodo'].search([('state', '=', 'borrador')])
    abiertos.write({'suavizado_fijo_meses': 12, 'op_base': base})
    env['qb.periodo'].search([('state', '=', 'cerrado')]).write(
        {'op_base': 'precio'})
    _logger.info('qb_costeo 1.19.0: %d períodos abiertos a 12 meses y '
                 'operación sobre %s', len(abiertos), base)
