# -*- coding: utf-8 -*-
"""1.0.3: «MÁX -3» y «MIN 40» ya se dictaminan (por valor absoluto). Se vuelven a leer todos los libros de Drive
para dictaminar lo que entró «Por hacer», en segundo plano."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    cr.execute("UPDATE qb_calidad_drive_libro SET modificado_leido = NULL WHERE estado IN ('leido', 'error')")
    env = api.Environment(cr, SUPERUSER_ID, {})
    cron = env.ref('qb_calidad_drive.cron_leer_drive', raise_if_not_found=False)
    if cron:
        cron._trigger()
