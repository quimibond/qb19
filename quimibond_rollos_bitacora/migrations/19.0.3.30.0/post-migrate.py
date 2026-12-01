# -*- coding: utf-8 -*-
"""3.30.0: los lotes de los rollos finales ya registrados toman su clasificación y las siglas de sus defectos."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    env['mrp.rollo.final'].search([('lot_id', '!=', False)])._actualizar_lote_inventario()
