# -*- coding: utf-8 -*-
"""3.38.0 (Jose, 30-nov): las líneas del pronóstico que ya vinieron de un release reciben la planta de su perfil
aunque el perfil tenga dirección de entrega (FXI Juárez: 23 líneas sin planta), y todas las líneas se ligan a la
parte del catálogo por cliente + parte o, sin parte, por cliente + producto. No cambia cantidades."""
import logging

from odoo import SUPERUSER_ID, api

_logger = logging.getLogger(__name__)


def migrate(cr, version):
    if not version:
        return
    cr.execute("""
        UPDATE qb_forecast_line l
           SET plant = p.plant
          FROM qb_release r
          JOIN qb_release_profile p ON p.id = r.profile_id
         WHERE l.release_id = r.id
           AND l.ship_to_id IS NOT NULL AND l.ship_to_id = p.ship_to_id
           AND COALESCE(l.plant, '') = '' AND COALESCE(p.plant, '') <> ''
           AND NOT EXISTS (
                SELECT 1 FROM qb_forecast_line o
                 WHERE o.company_id = l.company_id AND o.partner_id IS NOT DISTINCT FROM l.partner_id
                   AND o.ship_to_id = l.ship_to_id AND o.plant = p.plant
                   AND o.product_id = l.product_id AND o.week = l.week)""")
    _logger.info("Pronóstico: %d línea(s) del release reciben la planta del perfil", cr.rowcount)
    env = api.Environment(cr, SUPERUSER_ID, {})
    Line = env['qb.forecast.line'].with_context(active_test=False)
    changed = Line.search([])._qb_link_customer_part()
    _logger.info("Pronóstico: %d línea(s) ligadas a la parte del catálogo", len(changed))
