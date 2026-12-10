# -*- coding: utf-8 -*-
from odoo import fields


def releer_libros(env):
    """Vuelve a leer los libros de Drive ya leídos para que sus mediciones tomen lote, etapa y datos del rollo.

    Las mediciones que se leyeron antes de instalar este módulo quedaron sin esos datos; la lectura corrige las
    que ya existen (no duplica). Va en segundo plano con la acción planificada de ``qb_calidad_drive``."""
    if 'qb.calidad.drive.libro' not in env:
        return
    libros = env['qb.calidad.drive.libro'].with_context(active_test=False).search([('estado', '=', 'leido')])
    if not libros:
        return
    libros.write({'modificado_leido': False})
    cron = env.ref('qb_calidad_drive.cron_leer_drive', raise_if_not_found=False)
    if cron:
        cron.sudo()._trigger(fields.Datetime.now())


def post_init_hook(env):
    """Valores al instalar (no se pisan si ya están) y relectura de los libros de Drive.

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
    releer_libros(env)
