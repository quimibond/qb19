# -*- coding: utf-8 -*-
"""3.40.0 (Jose, 7-dic-2026): «Semanas antes del inicio del mes» de las condiciones de entrega ahora cuenta hasta la
fecha de entrega (1 = el último lunes del mes anterior) y el embarque sale con los días hábiles de adelanto. Antes
contaba hasta el embarque (2), así que se le resta 1 para que el embarque quede en la misma semana.

Las líneas de release que Ventas no ajustó reciben su «Propuesta del release» (lo que escribió el release); en las
ajustadas queda vacía hasta el siguiente release."""
import logging

_logger = logging.getLogger(__name__)


def migrate(cr, version):
    if not version:
        return
    cr.execute("UPDATE qb_delivery_terms SET month_lead_weeks = GREATEST(COALESCE(month_lead_weeks, 2) - 1, 0)")
    _logger.info("Condiciones de entrega: %d con la entrega contada antes del mes", cr.rowcount)
    cr.execute("""
        UPDATE qb_forecast_line
           SET qty_propuesta = qty_venta
         WHERE release_id IS NOT NULL AND NOT COALESCE(ajustado, FALSE)
           AND COALESCE(qty_propuesta, 0) = 0""")
    _logger.info("Pronóstico: %d línea(s) de release con su propuesta", cr.rowcount)
