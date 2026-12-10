# -*- coding: utf-8 -*-
from odoo import fields


def post_init_hook(env):
    """Valores al instalar (no se pisan si ya están).

    * Los avisos de proceso cuentan desde hoy: la primera lectura de los libros no avisa de todo el historial.
    * CoA automático encendido y ventana del tablero de 6 meses."""
    params = env['ir.config_parameter'].sudo()
    valores = {
        'qb_calidad_mediciones.alertas_desde': fields.Date.to_string(fields.Date.context_today(env['res.users'])),
        'qb_calidad_mediciones.coa_automatico': '1',
        'qb_calidad_mediciones.meses': '6',
    }
    for clave, valor in valores.items():
        if not params.get_param(clave):
            params.set_param(clave, valor)
