# -*- coding: utf-8 -*-
"""1.29.0: NOI tiene un catálogo por nómina (semanal, quincenal Toluca,
quincenal CDMX) y cada concepto dice a cuáles aplica. El catálogo es
``noupdate``: en una base que ya lo tiene, las casillas nuevas nacen en las
tres nóminas y aquí se restringen, sólo en los conceptos que siguen así (lo que
RH haya cambiado a mano se respeta):

* LOGRO_OBJ (P015 LOGRO DE OBJETIVOS), H_SENC con clave P017 y VALES DE
  DESPENSA: solo semanal. En las quincenales los dan P021 OTRAS PERCEPCIONES
  y P014 DESPENSA, que crea ``data/conceptos_noi.xml``.
* PA (P015 PREMIOS DE ASISTENCIA): solo las quincenales.
* FAE con clave D006: semanal y quincenal Toluca (en CDMX es D008, también del XML).
* Festivo trabajado sin clave: P028 DIA FESTIVO LABORADO (RH, 25-nov-2026)."""
from odoo import SUPERUSER_ID, api

SOLO_SEMANAL = {'en_quincenal': False, 'en_cdmx': False}


def _normal(codigos):
    return ','.join(p.strip() for p in (codigos or '').replace(';', ',').split(',') if p.strip())


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    Concepto = env['qb.nomina.concepto.noi'].with_context(active_test=False)
    for c in Concepto.search([('en_semanal', '=', True), ('en_quincenal', '=', True), ('en_cdmx', '=', True)]):
        codigos = _normal(c.codigos)
        if codigos == 'LOGRO_OBJ' or (codigos == 'H_SENC' and c.clave == 'P017'):
            c.write(SOLO_SEMANAL)
        elif codigos == 'TAX_MEAL_VOUCH,NO_TAX_MEAL_VOUCHER' and c.name == 'VALES DE DESPENSA':
            c.write(SOLO_SEMANAL)
        elif codigos == 'PA':
            c.write({'en_semanal': False})
        elif codigos == 'FAE' and c.clave == 'D006':
            c.write({'en_cdmx': False})
    festivo = Concepto.search([('codigos', 'ilike', 'FEST_TAX'), ('clave', 'in', (False, ''))])
    festivo.write({'clave': 'P028', 'name': 'DIA FESTIVO LABORADO'})
