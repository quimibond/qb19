# -*- coding: utf-8 -*-
"""1.22.0: diciembre de 2025 sale de los promedios del costeo (decisión de
Dirección del 2026-12-08: el mes trae ajustes de cierre de año; la base es
enero a noviembre de 2026 y se vuelve a 12 meses con diciembre de 2026
cerrado). Se crea en las compañías que ya costean; se puede quitar en
Configuración de costos → Meses fuera de los promedios."""
from datetime import date

from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    Mes = env['qb.mes.excluido']
    for company in env['qb.periodo'].search([]).mapped('company_id'):
        if Mes.search([('company_id', '=', company.id),
                       ('period', '=', date(2025, 12, 1))], limit=1):
            continue
        Mes.create({
            'period': date(2025, 12, 1), 'company_id': company.id,
            'motivo': 'Ajustes de cierre de año: no es un mes normal '
                      '(Dirección, 2026-12-08)'})
