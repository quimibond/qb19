# -*- coding: utf-8 -*-
"""3.41.2: el VE-03 («Cobertura del pronóstico con pedidos») estaba en «error» desde la 3.0.0: sus
términos leían ``coverage_state`` de sgi.sales.budget.line, que esa versión quitó. Se pasan al
pronóstico vigente (qb.forecast.line). Solo toca los términos que mencionan ese campo."""
import logging

from odoo import SUPERUSER_ID, api

_logger = logging.getLogger(__name__)


def migrate(cr, version):
    if not version:
        return
    env = api.Environment(cr, SUPERUSER_ID, {})
    terms = env['sgi.indicator.term'].search([('domain', 'like', 'coverage_state')])
    fixed = terms.indicator_id.with_context(active_test=False)._qb_ve03_fix()
    _logger.info("3.41.2: indicador(es) pasados al pronóstico vigente: %s", fixed.mapped('code'))
