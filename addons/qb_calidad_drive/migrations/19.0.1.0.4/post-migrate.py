# -*- coding: utf-8 -*-
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    """La relectura que dejó pendiente 1.0.3 no arrancó (la acción planificada fallaba): se lanza otra vez."""
    env = api.Environment(cr, SUPERUSER_ID, {})
    cron = env.ref('qb_calidad_drive.cron_leer_drive', raise_if_not_found=False)
    if cron:
        cron.write({'failure_count': 0, 'first_failure_date': False})
        cron._trigger()
