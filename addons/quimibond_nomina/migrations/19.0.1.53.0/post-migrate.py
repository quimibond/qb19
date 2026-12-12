# -*- coding: utf-8 -*-
"""1.53.0: la lista quincenal cuenta las incidencias desfasadas (del 23 del mes anterior al 7, o del 8 al
22), como la semanal con su corte de miércoles (RH, 10-dic-2026). Las listas que ya existen reciben su
«Incidencias desde»; las quincenales que no se han pasado a recibos toman además el corte nuevo (la de
Toluca del 1 al 15 de diciembre quedó con corte al 9 y se vuelve a generar del 23-nov al 7-dic).

1.53.1: por SQL y no con ``write``. En producción hay listas semanales viejas con el corte fuera de su
semana; el ``write`` de ``desde`` disparaba ``_check_corte`` y tumbaba la actualización (10-dic-2026)."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    cr.execute("UPDATE qb_nomina_incidencias SET desde = fecha_inicio "
               "WHERE desde IS NULL AND COALESCE(nomina, 'semanal') = 'semanal'")
    env = api.Environment(cr, SUPERUSER_ID, {})
    Lista = env['qb.nomina.incidencias']
    cr.execute("SELECT id, nomina, fecha_inicio, state FROM qb_nomina_incidencias "
               "WHERE desde IS NULL AND fecha_inicio IS NOT NULL")
    for lista_id, nomina, inicio, state in cr.fetchall():
        desde = Lista._desde_default(inicio, nomina)
        if state != 'pasada':
            cr.execute("UPDATE qb_nomina_incidencias SET desde = %s, corte = %s WHERE id = %s",
                       (desde, Lista._corte_default(inicio, nomina), lista_id))
        else:
            cr.execute("UPDATE qb_nomina_incidencias SET desde = %s WHERE id = %s", (desde, lista_id))
    Lista.invalidate_model(['desde', 'corte'])
