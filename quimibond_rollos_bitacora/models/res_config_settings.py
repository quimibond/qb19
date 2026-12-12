# -*- coding: utf-8 -*-
from odoo import fields, models


class ResConfigSettings(models.TransientModel):
    _inherit = 'res.config.settings'

    rollos_alerta_metros_insp = fields.Float(
        'Alerta 1: diferencia de metros contra Inspección (m)', digits=(12, 2),
        config_parameter='quimibond_rollos_bitacora.alerta_metros_insp', default=1.0)
    rollos_alerta_diferencia_pct = fields.Float(
        'Alerta 2: diferencia de metros contra el teórico (%)', digits=(12, 2),
        config_parameter='quimibond_rollos_bitacora.alerta_diferencia_pct', default=3.0)
    rollos_etiqueta_ancho = fields.Integer(
        'Etiquetas: ancho (puntos ZPL)',
        config_parameter='quimibond_rollos_bitacora.etiqueta_ancho', default=800)
    rollos_etiqueta_alto = fields.Integer(
        'Etiquetas: alto (puntos ZPL)',
        config_parameter='quimibond_rollos_bitacora.etiqueta_alto', default=608)
    rollos_ingreso_liberacion = fields.Boolean(
        'Los rollos clasificados entran a Liberación',
        config_parameter='quimibond_rollos_bitacora.ingreso_liberacion', default=False)
    rollos_control_operaciones = fields.Boolean(
        'Control por empleado de iniciar, pausar y terminar',
        config_parameter='quimibond_rollos_bitacora.control_operaciones', default=False)
