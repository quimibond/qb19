# -*- coding: utf-8 -*-
"""3.25.0: todas las etiquetas miden 10 x 7.6 cm (800 x 608). Se borran los tamaños por tipo de etiqueta."""


def migrate(cr, version):
    cr.execute("""
        DELETE FROM ir_config_parameter
         WHERE key IN ('quimibond_rollos_bitacora.etiqueta_rama_ancho', 'quimibond_rollos_bitacora.etiqueta_rama_alto',
                       'quimibond_rollos_bitacora.etiqueta_prelim_ancho', 'quimibond_rollos_bitacora.etiqueta_prelim_alto',
                       'quimibond_rollos_bitacora.etiqueta_final_ancho', 'quimibond_rollos_bitacora.etiqueta_final_alto')
    """)
