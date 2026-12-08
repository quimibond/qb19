# -*- coding: utf-8 -*-
from odoo import fields, models


class QbCotizadorCotizacion(models.Model):
    _inherit = 'qb.cotizador.cotizacion'

    lead_id = fields.Many2one('crm.lead', string='Oportunidad', index='btree_not_null', copy=True,
                              tracking=True, help="Oportunidad del CRM de la que nació la cotización.")

    def _vals_ganada(self, sale_order=None, **kwargs):
        # El pedido que gana la cotización queda en la oportunidad (botón «Órdenes» nativo).
        vals = super()._vals_ganada(sale_order=sale_order, **kwargs)
        if sale_order and self.lead_id and not sale_order.opportunity_id:
            sale_order.opportunity_id = self.lead_id
        return vals
