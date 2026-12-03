# -*- coding: utf-8 -*-
"""1.4.0: el nombre del expediente deja de ser el número de pedimento y pasa
a ser un folio consecutivo (PED00001). Los expedientes que ya existían toman
su folio en el orden en que se dieron de alta. Además nace el tipo de operación
(comercial, mensajería, muestras)."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    seq = env.ref('qb_pedimento.seq_qb_pedimento', raise_if_not_found=False)
    if seq:
        for ped in env['qb.pedimento'].with_context(active_test=False).search([], order='id'):
            if not (ped.name or '').startswith(seq.prefix):
                ped.name = seq.next_by_id()
    # Los expedientes que ya existían quedan como «Compra o venta comercial»;
    # muestras y mensajería se marcan a mano (cambiar el tipo rehace el checklist).
    comercial = env.ref('qb_pedimento.modalidad_comercial', raise_if_not_found=False)
    if comercial:
        cr.execute('UPDATE qb_pedimento SET modalidad_id = %s WHERE modalidad_id IS NULL', (comercial.id,))
