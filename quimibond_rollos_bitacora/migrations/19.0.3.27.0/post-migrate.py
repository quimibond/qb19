# -*- coding: utf-8 -*-
"""3.27.0: el Desperdicio Orillas pesado antes de las bolsas pasa a ser la bolsa B01 de su orden."""


def migrate(cr, version):
    cr.execute("""
        INSERT INTO mrp_desperdicio_bolsa (production_id, numero, kg, lote_id, operador, fecha, manual, motivo,
                                           create_uid, write_uid, create_date, write_date)
        SELECT p.id, 1, p.desperdicio_orillas_kg, p.desperdicio_orillas_lote_id, p.desperdicio_orillas_operador,
               p.desperdicio_orillas_fecha, p.desperdicio_orillas_manual, p.desperdicio_orillas_motivo,
               1, 1, NOW() AT TIME ZONE 'UTC', NOW() AT TIME ZONE 'UTC'
          FROM mrp_production p
         WHERE COALESCE(p.desperdicio_orillas_kg, 0) > 0
           AND NOT EXISTS (SELECT 1 FROM mrp_desperdicio_bolsa b WHERE b.production_id = p.id)
    """)
