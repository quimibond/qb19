# -*- coding: utf-8 -*-
from odoo import fields, models, _
from odoo.exceptions import UserError

from .mrp_rollo_bitacora import CLASIFICACIONES


class StockLot(models.Model):
    _inherit = 'stock.lot'

    clasificacion_rollo = fields.Selection(
        CLASIFICACIONES, 'Clasificación del rollo', copy=False, index=True,
        help='PQ, FE, Segunda o Desperdicio con que el rollo entró a inventario (la definitiva de Empaque si existe).')
    siglas_defectos_rollo = fields.Char(
        'Defectos del rollo', copy=False,
        help='Siglas de los defectos que se le asignaron al inspeccionarlo y clasificarlo (FE, Segunda y Desperdicio).')

    def write(self, vals):
        # El lote-serie del rollo (Orden de Fabricación + No. de rollo) es inmutable (§12.4).
        if 'name' in vals:
            Bitacora = self.env['mrp.rollo.bitacora'].sudo()
            for lote in self:
                if lote.name != vals['name'] and Bitacora.search_count(
                        ['|', ('lot_id', '=', lote.id), ('lot_b_id', '=', lote.id)]):
                    raise UserError(_('El lote «%s» es el de un rollo de la bitácora y no se puede renombrar.',
                                      lote.name))
        return super().write(vals)
