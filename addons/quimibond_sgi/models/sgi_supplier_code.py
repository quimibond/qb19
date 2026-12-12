# -*- coding: utf-8 -*-
"""57.212.0 (Ventas, 11-dic-2026): un cliente puede darle a Quimibond un código de proveedor por planta.

Saltillo Lamination factura a una sola razón social, pero cada planta tiene su número de proveedor. En el
contacto, «Códigos de proveedor por planta» guarda un renglón por planta (nombre, código y fuente). En el PPAP
se elige la planta y su código pasa al PSW.

Regla para llenar el código del PSW (solo si está vacío):

1. La planta elegida en el PPAP.
2. Si el cliente tiene una sola planta, esa.
3. Si tiene varias y no se eligió ninguna, el código se queda vacío: no se adivina cuál.
4. Sin plantas, el «Código de proveedor en el cliente» de siempre.
"""
from odoo import api, fields, models


class SgiSupplierCode(models.Model):
    _name = 'sgi.supplier.code'
    _description = "Código de proveedor de Quimibond en una planta del cliente"
    _order = 'partner_id, plant, id'
    _check_company_auto = True

    partner_id = fields.Many2one('res.partner', string="Cliente", required=True, ondelete='cascade', index=True)
    plant = fields.Char(string="Planta", required=True, help="Nombre o número de la planta del cliente.")
    code = fields.Char(string="Código de proveedor", required=True,
                       help="El número de proveedor que esta planta le dio a Quimibond.")
    company_id = fields.Many2one('res.company', string="Compañía", required=True,
                                 default=lambda self: self.env.company)
    note = fields.Char(string="Fuente", help="De dónde sale el código (correo, portal del cliente).")

    _plant_uniq = models.Constraint(
        'unique(partner_id, plant, company_id)',
        "El cliente ya tiene un código de proveedor para esa planta.")

    @api.depends('plant', 'code')
    def _compute_display_name(self):
        for line in self:
            line.display_name = "%s (%s)" % (line.plant or '', line.code or '')


class ResPartnerSupplierCode(models.Model):
    _inherit = 'res.partner'

    sgi_supplier_code_ids = fields.One2many(
        'sgi.supplier.code', 'partner_id', string="Códigos de proveedor por planta",
        domain=lambda self: [('company_id', '=', self.env.company.id)],
        help="Si cada planta del cliente le dio a Quimibond un número de proveedor distinto, uno por planta.")


class SgiPpapSupplierCode(models.Model):
    _inherit = 'sgi.ppap'

    sgi_supplier_code_id = fields.Many2one(
        'sgi.supplier.code', string="Planta del cliente",
        domain="[('partner_id', '=', sgi_commercial_partner_id)]",
        help="Planta a la que va el PPAP cuando el cliente tiene un código de proveedor por planta.")
    sgi_commercial_partner_id = fields.Many2one(related='partner_id.commercial_partner_id',
                                                string="Empresa del cliente")

    @api.onchange('sgi_supplier_code_id')
    def _onchange_sgi_supplier_code_id(self):
        if self.sgi_supplier_code_id:
            self.psw_supplier_code = self.sgi_supplier_code_id.code

    def _sgi_pick_supplier_code(self):
        """La planta que vale para el PSW, o vacío si hay varias y nadie eligió."""
        self.ensure_one()
        if self.sgi_supplier_code_id:
            return self.sgi_supplier_code_id
        lines = self.env['sgi.supplier.code'].search([
            ('partner_id', '=', self.partner_id.commercial_partner_id.id),
            ('company_id', '=', self.env.company.id)])
        return lines if len(lines) == 1 else lines.browse()

    def _sgi_header_vals(self, project):
        vals = super()._sgi_header_vals(project)
        lines = self.env['sgi.supplier.code'].search_count([
            ('partner_id', '=', self.partner_id.commercial_partner_id.id),
            ('company_id', '=', self.env.company.id)])
        if not lines or self.psw_supplier_code:
            return vals
        line = self._sgi_pick_supplier_code()
        if line:
            vals['psw_supplier_code'] = line.code
            if not self.sgi_supplier_code_id:
                vals['sgi_supplier_code_id'] = line.id
        else:
            # Varias plantas y ninguna elegida: el código general sería una de ellas, no se adivina.
            vals.pop('psw_supplier_code', None)
        return vals
