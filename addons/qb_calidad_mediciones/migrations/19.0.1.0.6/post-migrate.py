# -*- coding: utf-8 -*-
"""1.0.6: la fecha del libro futura (2028–2029, capturas de 2025) queda vacía, como el control_date de Drive. Se
limpian las que ya están; no hace falta volver a leer los libros."""
from odoo import api, fields, SUPERUSER_ID


def migrate(cr, version):
    if not version:
        return
    env = api.Environment(cr, SUPERUSER_ID, {})
    checks = env['quality.check'].sudo().with_context(tracking_disable=True, mail_notrack=True).search(
        [('qb_fecha_libro', '>', fields.Date.today())])
    checks.write({'qb_fecha_libro': False})
