# -*- coding: utf-8 -*-
"""1.4.0: el nombre del expediente deja de ser el número de pedimento y pasa
a ser un folio consecutivo (PED00001). Los expedientes que ya existían toman
su folio en el orden en que se dieron de alta."""
from odoo import SUPERUSER_ID, api


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    seq = env.ref('qb_pedimento.seq_qb_pedimento', raise_if_not_found=False)
    if not seq:
        return
    pedimentos = env['qb.pedimento'].with_context(active_test=False).search([], order='id')
    for ped in pedimentos:
        if not (ped.name or '').startswith(seq.prefix):
            ped.name = seq.next_by_id()
