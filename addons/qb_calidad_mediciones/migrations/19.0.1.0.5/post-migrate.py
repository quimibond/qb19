# -*- coding: utf-8 -*-
"""1.0.5: las mediciones ligadas a un lote que se llama solo con un número («1», «2») se vuelven a leer para tomar el
lote de la orden del libro (o quedarse sin lote)."""
from odoo import api, SUPERUSER_ID

from odoo.addons.qb_calidad_mediciones.hooks import releer_libros


def migrate(cr, version):
    if not version:
        return
    releer_libros(api.Environment(cr, SUPERUSER_ID, {}))
