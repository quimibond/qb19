# -*- coding: utf-8 -*-
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    """1.0.8: los libros con error se vuelven a leer y la lectura se lanza enseguida (la de 1.0.6 se detuvo en un
    libro de Inspección con una orden «1» de otro producto y dejó la carpeta sin leer)."""
    cr.execute("UPDATE qb_calidad_drive_libro SET modificado_leido = NULL WHERE estado = 'error'")
    env = api.Environment(cr, SUPERUSER_ID, {})
    cron = env.ref('qb_calidad_drive.cron_leer_drive', raise_if_not_found=False)
    if cron:
        cron._trigger()
