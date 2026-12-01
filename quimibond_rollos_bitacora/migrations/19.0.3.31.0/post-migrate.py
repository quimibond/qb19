# -*- coding: utf-8 -*-
def migrate(cr, version):
    """3.31.0: las órdenes que laboratorio ya liberó (completas) dejan sus rollos como liberados rollo por rollo."""
    cr.execute("""
        UPDATE mrp_rollo_final r SET liberado_lab = TRUE
          FROM mrp_production p
         WHERE r.production_m_id = p.id AND p.liberada_lab AND r.liberado_lab IS NOT TRUE""")
