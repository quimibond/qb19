# -*- coding: utf-8 -*-
"""Beneficiarios de la pensión alimenticia (1.38.0).

La regla CHILD_SUPPORT retiene la pensión del recibo del trabajador; aquí va a
quién se le deposita y en qué proporción, para armar los archivos «PENSION
BBVA» y «PENSION OB» de la dispersión, como los que RH sube hoy desde NOI."""
from odoo import _, api, fields, models
from odoo.exceptions import ValidationError

from . import dispersion_bbva as disp


class NominaPensionBeneficiario(models.Model):
    _name = 'qb.nomina.pension.beneficiario'
    _description = "Beneficiario de pensión alimenticia"
    _order = 'employee_id, sequence, id'

    employee_id = fields.Many2one('hr.employee', string="Trabajador", required=True, ondelete='cascade',
                                  index=True)
    sequence = fields.Integer(string="Orden", default=10)
    name = fields.Char(string="Beneficiario", required=True,
                       help="Nombre como lo tiene el banco; en el archivo sale en mayúsculas y sin acentos.")
    porcentaje = fields.Float(
        string="% de la pensión", required=True, default=100.0,
        help="Parte de lo que se le retiene al trabajador que se deposita a este beneficiario. "
             "Los del mismo trabajador deben sumar 100; el último se lleva los centavos que falten.")
    clabe = fields.Char(string="CLABE", size=18, help="CLABE de 18 dígitos (de BBVA o de otro banco).")
    cuenta_bbva = fields.Char(string="Cuenta BBVA", size=10,
                              help="Cuenta BBVA de 10 dígitos, si no se tiene la CLABE.")
    active = fields.Boolean(default=True)
    company_id = fields.Many2one(related='employee_id.company_id', store=True)

    @api.constrains('clabe', 'cuenta_bbva')
    def _check_cuenta(self):
        for rec in self:
            tipo, motivo, _banco = disp.cuenta_de_dispersion(rec.clabe, rec.cuenta_bbva, True)
            if tipo is None:
                raise ValidationError(_("%(nombre)s: %(motivo)s.", nombre=rec.name, motivo=motivo))

    @api.constrains('porcentaje')
    def _check_porcentaje(self):
        for rec in self:
            if not 0 < rec.porcentaje <= 100:
                raise ValidationError(_("%s: el porcentaje va de 0 a 100.", rec.name))
