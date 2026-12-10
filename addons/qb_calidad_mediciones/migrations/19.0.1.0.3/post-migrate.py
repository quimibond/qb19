# -*- coding: utf-8 -*-
"""1.0.3: los avisos contaban por la fecha de la medición, y una medición sin «FECHA» en el libro toma la de la
lectura. En main (10-dic-2026) eso abrió ~10,500 avisos de todo el historial. Se borran los avisos abiertos de este
módulo y se vuelven a leer los libros para llenar la fecha del libro; los avisos que de verdad tocan (fecha del libro
desde ``alertas_desde``) se crean otra vez en esa lectura."""
from odoo import api, SUPERUSER_ID

from odoo.addons.qb_calidad_mediciones.hooks import releer_libros


def migrate(cr, version):
    if not version:
        return
    env = api.Environment(cr, SUPERUSER_ID, {})
    Activity = env['mail.activity'].sudo().with_context(active_test=False)
    if 'sgi_cron_key' in Activity._fields:
        Activity.search(['&', ('res_model', '=', 'quality.check'), '|',
                         ('sgi_cron_key', '=like', 'qb_fuera_spec:%'),
                         ('sgi_cron_key', '=like', 'qb_fuera_control:%')]).unlink()
    releer_libros(env)
