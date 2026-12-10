# -*- coding: utf-8 -*-
"""1.0.7: el ancho de tela se dictamina contra el ancho de tela relajada de la ficha (si la trae), no contra el del
libro. Se vuelven a leer los libros para que los puntos de ancho tomen la especificación de la ficha y cada rollo su
dictamen nuevo; la lectura corrige las mediciones que ya existen (no duplica)."""
from odoo import api, SUPERUSER_ID

from odoo.addons.qb_calidad_mediciones.hooks import releer_libros


def migrate(cr, version):
    if not version:
        return
    releer_libros(api.Environment(cr, SUPERUSER_ID, {}))
