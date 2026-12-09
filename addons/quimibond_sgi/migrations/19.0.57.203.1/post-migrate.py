# -*- coding: utf-8 -*-
"""19.0.57.203.1 — en producción, 57.203.0 no conectó E1.06, S3.08 ni S3.14:
marcarlas «Automático» chocaba con su rol «Ejecuta» (_sgi_check_roles) y se
quedaron manuales. Ya no se toca la automatización: se vuelve a correr
``_sgi_conectar()`` y luego el cierre por evidencia, para que los renglones
abiertos de Mis pendientes con registro en su periodo se cierren ya y no
hasta el respaldo nocturno. Idempotente. Prefijo en el log: «SGI conectores»."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    if not version:
        return
    env = api.Environment(cr, SUPERUSER_ID, {})
    env['sgi.deliverable']._sgi_conectar()
    env['sgi.activity.execution']._sgi_auto_close()
