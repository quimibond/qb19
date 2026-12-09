# -*- coding: utf-8 -*-
from . import models


def post_init_hook(env):
    """Al instalar: modelos en MCP. (Hasta 1.6.1 también importaba la
    clasificación de cuentas de `qb_capacidad_costeo`, retirado el
    2026-10-22.)"""
    _habilitar_mcp(env)


def _habilitar_mcp(env):
    """Si el servidor MCP del repo está instalado, expone los modelos del
    módulo para configurarlos y operarlos por MCP (lectura, alta, cambio y
    métodos). Sin `mcp_server` no hace nada."""
    if 'mcp.enabled.model' not in env:
        return
    Enabled = env['mcp.enabled.model'].sudo()
    for model in ('qb.centro', 'qb.cuenta.clase', 'qb.parametro',
                  'qb.periodo', 'qb.tarifa', 'qb.producto.validacion',
                  'qb.producto.horas', 'qb.producto.mp',
                  'qb.producto.rendimiento', 'qb.producto.kg',
                  'qb.costo.unitario', 'qb.costo.unitario.centro',
                  'qb.periodo.energia'):
        ir_model = env['ir.model']._get(model)
        if not ir_model or Enabled.with_context(active_test=False).search(
                [('model_id', '=', ir_model.id)], limit=1):
            continue
        Enabled.create({
            'model_id': ir_model.id, 'active': True, 'allow_read': True,
            'allow_create': True, 'allow_write': True,
            'allow_unlink': False, 'allow_method_calls': True,
            'notes': 'qb_costeo: habilitado al instalar.'})
    # 1.21.0: el avance de operaciones, solo lectura.
    ir_model = env['ir.model']._get('qb.producto.operaciones')
    if ir_model and not Enabled.with_context(active_test=False).search(
            [('model_id', '=', ir_model.id)], limit=1):
        Enabled.create({
            'model_id': ir_model.id, 'active': True, 'allow_read': True,
            'allow_create': False, 'allow_write': False,
            'allow_unlink': False, 'allow_method_calls': False,
            'notes': 'qb_costeo: avance de operaciones, solo lectura.'})
