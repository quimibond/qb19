# -*- coding: utf-8 -*-
"""19.0.57.208.0 — Revisión por persona (Jose, 2026-12-09): las tarjetas
STOP (E2.15), la liberación firmada «INV-…» (C5.07), el cambio documental
F-P-G01-06 (E2.01) y el preventivo de PC (S6.02) se miden con su firma en
Sign. C5.07, E2.01 y S6.02 ya tenían entregable: se cambian solo si Sign tiene
más registros en 90 días que lo que las medía. Idempotente; nota en el
historial de cada actividad. Prefijo en el log: «SGI conectores»."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    if not version:
        return
    env = api.Environment(cr, SUPERUSER_ID, {})
    env['sgi.deliverable']._sgi_conectar()
    env['sgi.activity.execution']._sgi_auto_close()
