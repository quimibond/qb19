# -*- coding: utf-8 -*-
from collections import Counter

from odoo import _, api, fields, models


class StockLot(models.Model):
    _inherit = 'stock.lot'

    qb_bitacora_rollo_ids = fields.Many2many(
        'qb.inspeccion.rollo', 'qb_inspeccion_rollo_lot_rel', 'lot_id', 'rollo_id', string="Rollos de Inspección")
    qb_bit_rollos = fields.Integer(string="Rollos inspeccionados", compute='_compute_qb_bitacora', store=True)
    qb_bit_metros = fields.Float(string="Metros inspeccionados", compute='_compute_qb_bitacora', store=True,
                                 digits=(16, 0))
    qb_bit_primera_pct = fields.Float(string="% primera (metros)", compute='_compute_qb_bitacora', store=True,
                                      digits=(16, 1), aggregator='avg')
    qb_bit_fe_pct = fields.Float(string="% FE (metros)", compute='_compute_qb_bitacora', store=True,
                                 digits=(16, 1), aggregator='avg')
    qb_bit_segunda_pct = fields.Float(string="% segunda (metros)", compute='_compute_qb_bitacora', store=True,
                                      digits=(16, 1), aggregator='avg')
    qb_bit_desperdicio_pct = fields.Float(string="% desperdicio (metros)", compute='_compute_qb_bitacora',
                                          store=True, digits=(16, 1), aggregator='avg')
    qb_bit_defectos = fields.Char(string="Defectos visuales que más metros bajaron", compute='_compute_qb_bit_defectos')

    @api.depends('qb_bitacora_rollo_ids.metros', 'qb_bitacora_rollo_ids.calidad')
    def _compute_qb_bitacora(self):
        for lot in self:
            rollos = lot.qb_bitacora_rollo_ids
            total = sum(rollos.mapped('metros'))
            pct = {}
            for cal in ('primera', 'fe', 'segunda', 'desperdicio'):
                m = sum(r.metros for r in rollos if r.calidad == cal)
                pct[cal] = 100.0 * m / total if total else 0.0
            lot.qb_bit_rollos = len(rollos)
            lot.qb_bit_metros = total
            lot.qb_bit_primera_pct = pct['primera']
            lot.qb_bit_fe_pct = pct['fe']
            lot.qb_bit_segunda_pct = pct['segunda']
            lot.qb_bit_desperdicio_pct = pct['desperdicio']

    def _compute_qb_bit_defectos(self):
        for lot in self:
            metros = Counter()
            for r in lot.qb_bitacora_rollo_ids.filtered(lambda x: x.calidad != 'primera'):
                for d in r.defecto_ids:
                    metros[d.code] += r.metros
            lot.qb_bit_defectos = ', '.join('%s %d m' % (c, m) for c, m in metros.most_common(4)) or False

    def action_qb_ver_bitacora(self):
        action = self.env['ir.actions.act_window']._for_xml_id('qb_inspeccion_bitacora.qb_inspeccion_rollo_action')
        action.update(name=_("Rollos de Inspección del lote"), domain=[('lot_ids', 'in', self.ids)],
                      context={'create': False})
        return action
