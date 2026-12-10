# -*- coding: utf-8 -*-
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    """1.0.6: se vuelven a leer los libros leídos para corregir el lote ajeno (rollo «1» → lote «1» de otro
    producto) y la fecha de control (Odoo ponía la de la lectura al cambiar el dictamen)."""
    cr.execute("UPDATE qb_calidad_drive_libro SET modificado_leido = NULL WHERE estado IN ('leido', 'error')")
    env = api.Environment(cr, SUPERUSER_ID, {})
    cron = env.ref('qb_calidad_drive.cron_leer_drive', raise_if_not_found=False)
    if cron:
        cron._trigger()
