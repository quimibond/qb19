# -*- coding: utf-8 -*-
"""1.21.0: el avance de operaciones se puede leer por MCP (solo lectura),
para dar seguimiento al trabajo de Ingeniería sin entrar a la base. El
`post_init_hook` solo corre al instalar."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    if 'mcp.enabled.model' not in env:
        return
    Enabled = env['mcp.enabled.model'].sudo()
    ir_model = env['ir.model']._get('qb.producto.operaciones')
    if not ir_model or Enabled.with_context(active_test=False).search(
            [('model_id', '=', ir_model.id)], limit=1):
        return
    Enabled.create({
        'model_id': ir_model.id, 'active': True, 'allow_read': True,
        'allow_create': False, 'allow_write': False, 'allow_unlink': False,
        'allow_method_calls': False,
        'notes': 'qb_costeo 1.21.0: avance de operaciones, solo lectura.'})
