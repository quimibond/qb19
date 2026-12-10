# -*- coding: utf-8 -*-
"""1.0.2 (relectura de 1.0.1): las mediciones que se leyeron antes de instalar 1.0.0 (main, 10-dic-2026) quedaron sin lote, etapa ni
datos del rollo. Se vuelven a leer los libros de Drive en segundo plano; la lectura corrige las existentes."""
from odoo import api, SUPERUSER_ID

from odoo.addons.qb_calidad_mediciones.hooks import releer_libros


def migrate(cr, version):
    if not version:
        return
    releer_libros(api.Environment(cr, SUPERUSER_ID, {}))
