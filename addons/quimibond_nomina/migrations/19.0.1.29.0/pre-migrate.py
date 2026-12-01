# -*- coding: utf-8 -*-
"""1.29.0: claves de NOI de la nómina quincenal.

En producción, P015 PREMIOS DE ASISTENCIA y P026 RETROACTIVO SUELDOS se dieron
de alta a mano el 24-nov-2026 (sin xmlid). ``data/conceptos_noi.xml`` ahora los
trae con xmlid; sin ligarlos antes, la actualización los crearía otra vez y el
reporte sumaría esas reglas dos veces. Aquí se les pone el xmlid (noupdate)
a los que ya existen, para que la carga de datos los salte."""

LIGAR = (  # xmlid → códigos de reglas del concepto
    ('concepto_noi_p015_quincenal', 'PA'),
    ('concepto_noi_p026', 'RETRO_SUELDO'),
)


def _normal(codigos):
    return ','.join(p.strip() for p in (codigos or '').replace(';', ',').split(',') if p.strip())


def migrate(cr, version):
    cr.execute("SELECT id, codigos FROM qb_nomina_concepto_noi ORDER BY active DESC, id")
    conceptos = cr.fetchall()
    for nombre, codigos in LIGAR:
        cr.execute("SELECT 1 FROM ir_model_data WHERE module = 'quimibond_nomina' AND name = %s", (nombre,))
        if cr.fetchone():
            continue
        res_id = next((cid for cid, cods in conceptos if _normal(cods) == codigos), None)
        if not res_id:
            continue
        cr.execute("""
            INSERT INTO ir_model_data (module, name, model, res_id, noupdate, create_uid, write_uid,
                                       create_date, write_date)
            VALUES ('quimibond_nomina', %s, 'qb.nomina.concepto.noi', %s, TRUE, 1, 1,
                    NOW() AT TIME ZONE 'UTC', NOW() AT TIME ZONE 'UTC')
        """, (nombre, res_id))
