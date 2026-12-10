# -*- coding: utf-8 -*-
"""1.2.0: la celda del libro pasa de ``qb_hoja_ref`` (de este módulo) a ``qb_libro_ref`` (de qb_calidad_drive, que
comparten los libros de Odoo y los de Drive). Se copia para que la siguiente lectura no duplique las mediciones."""


def migrate(cr, version):
    cr.execute("""SELECT 1 FROM information_schema.columns
                   WHERE table_name = 'quality_check' AND column_name = 'qb_hoja_ref'""")
    if not cr.fetchone():
        return
    cr.execute("""UPDATE quality_check SET qb_libro_ref = qb_hoja_ref
                   WHERE qb_libro_ref IS NULL AND qb_hoja_ref IS NOT NULL""")
