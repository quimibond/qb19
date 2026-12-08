# -*- coding: utf-8 -*-
"""3.34.1: liga los renglones del catálogo de metraje con su contacto de Odoo cuando el nombre da un único contacto."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    env['mrp.rollo.metraje']._ligar_contactos()
