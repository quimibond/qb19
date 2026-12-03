# -*- coding: utf-8 -*-
"""3.33.0 (Dirección, 2026-12-03): se retira Liberación como ubicación de entrada de la tela (interruptor apagado) y se
crean los tipos de operación DESPERDICIOS ACABADO y ENTRADA PRODUCTO TERMINADO en cada almacén que fabrica en kg."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    env['ir.config_parameter'].sudo().set_param('quimibond_rollos_bitacora.ingreso_liberacion', '0')
    tipos_kg = env['stock.picking.type'].with_context(active_test=False).search([
        ('code', '=', 'mrp_operation'), ('sequence_code', '=', 'OP-KG')])
    for tipo in tipos_kg:
        # Un registro de orden en kg del almacén solo para resolver almacén, origen (Ubic. 10) y empresa.
        orden = env['mrp.production'].new({
            'picking_type_id': tipo.id, 'company_id': tipo.company_id.id or env.company.id,
            'location_dest_id': tipo.default_location_dest_id.id})
        for clave in ('DESP', 'ENT'):
            orden._tipo_traslado(clave)
