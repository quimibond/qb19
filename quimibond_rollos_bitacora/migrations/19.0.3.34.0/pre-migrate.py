# -*- coding: utf-8 -*-
def migrate(cr, version):
    """3.34.0: se retiran QUITAR TRAMO (``rollo.tramo.wizard``) y la ventana vieja por rollo de Rama
    (``rollo.inspeccion.wizard``); JUNTAR TRAMOS pasa a ETIQUETAR TRAMOS (``rollo.tramos.etiquetar.wizard``). Se borran sus
    vistas antes de cargar los datos nuevos para que Odoo no revalide una vista de un modelo que ya no existe."""
    cr.execute("""
        DELETE FROM ir_ui_view
         WHERE model IN ('rollo.tramo.wizard', 'rollo.inspeccion.wizard', 'rollo.tramos.juntar.wizard')""")
