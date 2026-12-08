# -*- coding: utf-8 -*-
from odoo import api, fields, models


class CrmLead(models.Model):
    _inherit = 'crm.lead'

    qb_cotizacion_ids = fields.One2many('qb.cotizador.cotizacion', 'lead_id', string='Cotizaciones de costo')
    qb_cotizacion_count = fields.Integer(string='Número de cotizaciones de costo', compute='_compute_qb_counts')
    qb_project_ids = fields.One2many('project.project', 'qb_lead_id', string='Proyectos de desarrollo')
    qb_project_count = fields.Integer(string='Número de proyectos de desarrollo', compute='_compute_qb_counts')

    @api.depends('qb_cotizacion_ids', 'qb_project_ids')
    def _compute_qb_counts(self):
        for lead in self:
            lead.qb_cotizacion_count = len(lead.qb_cotizacion_ids)
            lead.qb_project_count = len(lead.qb_project_ids)

    def action_sale_quotations_new(self):
        """«Nueva cotización» (sale_crm) ya no abre un pedido de venta: pregunta si es producto de
        línea (cotizador) o producto nuevo (proyecto de desarrollo)."""
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window',
            'name': 'Nueva cotización',
            'res_model': 'qb.crm.cotizar.wizard',
            'view_mode': 'form',
            'target': 'new',
            'context': {'default_lead_id': self.id},
        }

    def action_qb_cotizaciones(self):
        self.ensure_one()
        action = self.env['ir.actions.act_window']._for_xml_id('qb_cotizador.action_qb_cotizador_cotizacion')
        action['domain'] = [('lead_id', '=', self.id)]
        action['context'] = {'default_lead_id': self.id, 'default_partner_id': self.partner_id.id}
        if len(self.qb_cotizacion_ids) == 1:
            action.update(views=[(False, 'form')], res_id=self.qb_cotizacion_ids.id)
        return action

    def action_qb_proyectos(self):
        self.ensure_one()
        action = self.env['ir.actions.act_window']._for_xml_id('project.open_view_project_all')
        action['domain'] = [('qb_lead_id', '=', self.id)]
        action['context'] = {'default_qb_lead_id': self.id, 'default_partner_id': self.partner_id.id}
        if len(self.qb_project_ids) == 1:
            action.update(views=[(self.env.ref('project.edit_project').id, 'form')], res_id=self.qb_project_ids.id)
        return action
