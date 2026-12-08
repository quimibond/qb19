# -*- coding: utf-8 -*-
"""Asistente de «Nueva cotización» en la oportunidad: producto de línea → cotizador; producto nuevo →
proyecto de desarrollo desde una plantilla de Proyectos."""
from odoo import api, fields, models
from odoo.exceptions import UserError

TIPOS = [
    ('linea', "Producto de línea"),
    ('nuevo', "Producto nuevo (desarrollo)"),
]


class QbCrmCotizarWizard(models.TransientModel):
    _name = 'qb.crm.cotizar.wizard'
    _description = "Nueva cotización desde la oportunidad"

    lead_id = fields.Many2one('crm.lead', string='Oportunidad', required=True, readonly=True, ondelete='cascade')
    partner_id = fields.Many2one('res.partner', string='Cliente', required=True,
                                 default=lambda self: self._lead_default().partner_id)
    tipo = fields.Selection(TIPOS, string='¿Qué se cotiza?', required=True,
                            help="De línea: el producto ya existe en Odoo y se cotiza en el cotizador. "
                                 "Nuevo: hay que desarrollarlo; se abre un proyecto de desarrollo.")
    product_id = fields.Many2one('product.product', string='Producto', domain=[('sale_ok', '=', True)],
                                 help="Producto de línea que pide el cliente.")
    template_id = fields.Many2one('project.project', string='Plantilla del proyecto',
                                  domain=[('is_template', '=', True)], default=lambda self: self._default_template(),
                                  help="Plantilla de Proyectos de la que nace el desarrollo (Entretelas, TAC…).")
    producto_nombre = fields.Char(string='Producto que pide el cliente',
                                  default=lambda self: self._lead_default().name,
                                  help="Cómo llama el cliente al producto mientras no tiene código de artículo.")

    @api.model
    def _default_template(self):
        Project = self.env['project.project']
        domain = [('is_template', '=', True)]
        if 'sgi_is_ft' in Project._fields:
            domain.append(('sgi_is_ft', '=', True))
        templates = Project.search(domain, limit=2)
        return templates if len(templates) == 1 else Project

    @api.model
    def _lead_default(self):
        return self.env['crm.lead'].browse(self.env.context.get('default_lead_id')).exists()

    def action_confirmar(self):
        self.ensure_one()
        lead = self.lead_id
        if not lead.partner_id:
            lead.partner_id = self.partner_id
        if self.tipo == 'linea':
            return self._abrir_cotizador()
        return self._abrir_proyecto()

    def _abrir_cotizador(self):
        if not self.product_id:
            raise UserError("Elija el producto de línea que se va a cotizar.")
        lead = self.lead_id
        return {
            'type': 'ir.actions.act_window',
            'name': 'Cotización de costo',
            'res_model': 'qb.cotizador.cotizacion',
            'view_mode': 'form',
            'views': [(False, 'form')],
            'target': 'current',
            'context': {
                'default_lead_id': lead.id,
                'default_partner_id': self.partner_id.id,
                'default_product_id': self.product_id.id,
                'default_user_id': (lead.user_id or self.env.user).id,
                'default_company_id': (lead.company_id or self.env.company).id,
            },
        }

    def _vals_proyecto(self):
        lead = self.lead_id
        Project = self.env['project.project']
        nombre = (self.producto_nombre or lead.name or '').strip()
        vals = {
            'name': nombre,
            'partner_id': self.partner_id.id,
            'qb_lead_id': lead.id,
            'user_id': (lead.user_id or self.env.user).id,
        }
        # Con el SGI instalado el proyecto nace como desarrollo de producto (C1) con lo que trae la oportunidad.
        sgi = {
            'sgi_is_ft': True,
            'sgi_dev_origin': 'cliente',
            'sgi_dev_product_name': nombre,
            'sgi_dev_date': fields.Date.context_today(self),
            'sgi_dev_team_id': lead.team_id.id,
            'sgi_dev_salesperson_id': lead.user_id.id,
            'sgi_dev_contact_id': self.partner_id.id if self.partner_id.parent_id else False,
            'sgi_dev_requester': lead.contact_name or (self.partner_id.name if self.partner_id.parent_id else False),
        }
        vals.update({k: v for k, v in sgi.items() if k in Project._fields})
        return vals

    def _abrir_proyecto(self):
        vals = self._vals_proyecto()
        if not vals['name']:
            raise UserError("Escriba el producto que pide el cliente.")
        if self.template_id:
            project = self.template_id.action_create_from_template(vals)
        else:
            project = self.env['project.project'].create(vals)
        self.lead_id.message_post(body="Proyecto de desarrollo creado: %s." % project.display_name)
        return {
            'type': 'ir.actions.act_window',
            'name': project.display_name,
            'res_model': 'project.project',
            'res_id': project.id,
            'view_mode': 'form',
            'views': [(self.env.ref('project.edit_project').id, 'form')],
            'target': 'current',
        }
