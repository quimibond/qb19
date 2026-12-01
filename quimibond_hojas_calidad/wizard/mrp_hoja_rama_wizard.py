# -*- coding: utf-8 -*-
from odoo import api, fields, models, _
from odoo.exceptions import UserError


class MrpHojaRamaWizard(models.TransientModel):
    """Calidad → Registro Rama: pide la orden en kg y abre el libro de Rama del artículo. Lo hace control de calidad, no
    el operador de Rama (Junta de Calidad, 2026-11-13)."""
    _name = 'mrp.hoja.rama.wizard'
    _inherit = ['rollo.acceso.mixin']
    _description = 'Registro Rama (libro de Rama)'

    production_domain_ids = fields.Many2many('mrp.production', compute='_compute_production_domain_ids')
    production_id = fields.Many2one('mrp.production', 'Orden de fabricación en kg', required=True)
    producto_id = fields.Many2one(related='production_id.product_id')

    clave_acceso = 'calidad_rama'
    restringido = fields.Boolean(compute='_compute_restringido')
    empleado_numero = fields.Char('Número de empleado', help='Solo se pide si el botón tiene empleados asignados en Calidad → Configuración.')
    empleado_nombre = fields.Char('Empleado', compute='_compute_empleado')

    @api.depends_context('uid')
    def _compute_restringido(self):
        restringido = bool(self.env['mrp.rollo.acceso']._lista(self.clave_acceso))
        for wiz in self:
            wiz.restringido = restringido

    @api.depends('empleado_numero')
    def _compute_empleado(self):
        for wiz in self:
            emp = self.env['hr.employee']._qb_operador(wiz.empleado_numero)
            wiz.empleado_nombre = emp.name if emp else (_('EMPLEADO NO ENCONTRADO') if wiz.empleado_numero else False)

    def _verificar_empleado(self):
        """3.1.0: con lista de empleados en Configuración, solo ellos abren el libro."""
        if self.env['mrp.rollo.acceso']._lista(self.clave_acceso):
            if not (self.empleado_numero or '').strip():
                raise UserError(_('Captura tu número de empleado.'))
            self.env['hr.employee']._qb_operador_requerido(self.empleado_numero, self.clave_acceso)

    @api.depends_context('uid')
    def _compute_production_domain_ids(self):
        ordenes = self.env['mrp.production'].sudo()._ordenes_rama()
        for wiz in self:
            wiz.production_domain_ids = ordenes

    def action_abrir(self):
        self.ensure_one()
        self._verificar_empleado()
        orden = self.production_id.sudo()
        if orden not in self.env['mrp.production'].sudo()._ordenes_rama():
            raise UserError(_('La orden %s no está abierta o su operación de Rama aún no inicia: no se registran rollos.',
                              orden.name))
        return self.env['mrp.hoja.calidad']._abrir(orden.product_id, 'rama')
