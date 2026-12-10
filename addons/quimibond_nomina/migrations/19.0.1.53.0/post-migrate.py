# -*- coding: utf-8 -*-
"""1.53.0: la lista quincenal cuenta las incidencias desfasadas (del 23 del mes anterior al 7, o del 8 al
22), como la semanal con su corte de miércoles (RH, 10-dic-2026). Las listas que ya existen reciben su
«Incidencias desde»; las quincenales que no se han pasado a recibos toman además el corte nuevo (la de
Toluca del 1 al 15 de diciembre quedó con corte al 9 y se vuelve a generar del 23-nov al 7-dic)."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    Lista = env['qb.nomina.incidencias'].with_context(active_test=False, tracking_disable=True)
    for lista in Lista.search([('desde', '=', False)]):
        nomina = lista.nomina or 'semanal'
        vals = {'desde': Lista._desde_default(lista.fecha_inicio, nomina)}
        if nomina != 'semanal' and lista.state != 'pasada':
            vals['corte'] = Lista._corte_default(lista.fecha_inicio, nomina)
        lista.write(vals)
