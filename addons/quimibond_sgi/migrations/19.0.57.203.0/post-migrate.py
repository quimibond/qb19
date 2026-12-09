# -*- coding: utf-8 -*-
"""19.0.57.203.0 — Jose 2026-12-09: el SGI se alimenta solo de lo que ya está en
Odoo. Conecta con su registro las actividades de ``SGI_CONECTORES`` que hoy
se capturan a mano y ya tienen registros en los últimos 90 días; las demás
las prueba el cron diario «SGI: Conectar actividades con Odoo». No borra nada;
los cambios quedan en el historial de cada actividad. Prefijo en el log:
«SGI conectores»."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    if not version:
        return
    env = api.Environment(cr, SUPERUSER_ID, {})
    env['sgi.deliverable']._sgi_conectar()
