# -*- coding: utf-8 -*-
"""Trazabilidad del lote: de una reclamación o una NC a lo que midió el laboratorio y a quién más se le embarcó.

Del lote salen sus mediciones (Rama e Inspección) y, de ellas, lo que anotó el laboratorio: orden, máquina de tejido,
rama, operador de rama, laboratorista e hilo con su lote. Y las salidas a clientes del mismo lote, para la contención.
Funciona en cuanto la reclamación (``sgi_lot_id``) o la NC (``lot_ids``) traen el lote."""
from odoo import _, fields, models


def _valores(checks, campo):
    return ', '.join(sorted({(c[campo] or '').strip() for c in checks if (c[campo] or '').strip()})) or '-'


class StockLot(models.Model):
    _inherit = 'stock.lot'

    qb_medicion_count = fields.Integer(string="Mediciones de Calidad", compute='_compute_qb_mediciones')
    qb_medicion_fuera = fields.Integer(string="Mediciones fuera de especificación", compute='_compute_qb_mediciones')
    qb_trazabilidad = fields.Text(string="Lo que anotó el laboratorio", compute='_compute_qb_mediciones',
                                  help="Orden, máquina de tejido, rama, operador, laboratorista e hilo de los rollos "
                                       "medidos de este lote (libros de Rama e Inspección).")

    def _qb_checks(self):
        return self.env['quality.check'].sudo().search([('lot_ids', 'in', self.ids), ('qb_etapa', '!=', False)])

    def _compute_qb_mediciones(self):
        for lot in self:
            checks = lot._qb_checks() if lot.id else self.env['quality.check']
            lot.qb_medicion_count = len(checks)
            lot.qb_medicion_fuera = len(checks.filtered(lambda c: c.quality_state == 'fail'))
            if not checks:
                lot.qb_trazabilidad = False
                continue
            rollos = {(c.qb_etapa, c.qb_libro_ref.rpartition(' · ')[0]) for c in checks if c.qb_libro_ref}
            lot.qb_trazabilidad = '\n'.join([
                _("Rollos medidos: %(r)s en Rama, %(i)s en Inspección.",
                  r=len([1 for e, _r in rollos if e == 'rama']), i=len([1 for e, _r in rollos if e == 'inspeccion'])),
                _("Orden: %s", _valores(checks, 'qb_orden_libro')),
                _("Máquina de tejido: %s", _valores(checks, 'qb_maquina_tejido')),
                _("Rama: %s", _valores(checks, 'qb_rama')),
                _("Operador de rama: %s", _valores(checks, 'qb_operador_rama')),
                _("Laboratorista: %s", _valores(checks, 'qb_laboratorista')),
                _("Hilo / lote: %s", _valores(checks, 'qb_hilo_lote')),
            ])

    def action_qb_ver_mediciones(self):
        return self.env['quality.check']._qb_accion_mediciones(
            [('lot_ids', 'in', self.ids), ('qb_etapa', '!=', False)], _("Mediciones del lote"),
            {'search_default_qb_por_caracteristica': 1})

    def action_qb_ver_embarques(self):
        pickings = self.env['stock.move.line'].sudo().search([
            ('lot_id', 'in', self.ids), ('state', '=', 'done'), ('location_dest_id.usage', '=', 'customer'),
        ]).picking_id
        return {
            'type': 'ir.actions.act_window', 'name': _("Embarques del lote"), 'res_model': 'stock.picking',
            'view_mode': 'list,form', 'domain': [('id', 'in', pickings.ids)], 'context': {'create': False},
        }


class HelpdeskTicket(models.Model):
    _inherit = 'helpdesk.ticket'

    def action_qb_ver_mediciones(self):
        self.ensure_one()
        return self.sgi_lot_id.action_qb_ver_mediciones()

    def action_qb_ver_embarques(self):
        self.ensure_one()
        return self.sgi_lot_id.action_qb_ver_embarques()


class QualityAlert(models.Model):
    _inherit = 'quality.alert'

    def action_qb_ver_mediciones(self):
        self.ensure_one()
        return self.lot_ids.action_qb_ver_mediciones()

    def action_qb_ver_embarques(self):
        self.ensure_one()
        return self.lot_ids.action_qb_ver_embarques()
