# -*- coding: utf-8 -*-
from odoo import api, fields, models, _
from odoo.exceptions import UserError


class MrpHojaRevisionWizard(models.TransientModel):
    """Calidad → Revisión tela acabada: pide la orden en metros para identificar el producto y abre su libro de Inspección."""
    _name = 'mrp.hoja.revision.wizard'
    _description = 'Revisión de tela acabada (libro de Inspección)'

    production_domain_ids = fields.Many2many('mrp.production', compute='_compute_production_domain_ids')
    production_id = fields.Many2one('mrp.production', 'Orden de fabricación en metros', required=True)
    producto_id = fields.Many2one(related='production_id.product_id')

    clave_acceso = 'calidad_revision'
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
        ordenes = self.env['mrp.production'].sudo()._ordenes_clasificacion(solo_no_liberadas=True)
        for wiz in self:
            wiz.production_domain_ids = ordenes

    def action_abrir(self):
        self.ensure_one()
        self._verificar_empleado()
        orden = self.production_id.sudo()
        if orden not in self.env['mrp.production'].sudo()._ordenes_clasificacion(solo_no_liberadas=True):
            raise UserError(_('La orden %s ya no está abierta o laboratorio ya la liberó: no se revisa tela acabada.',
                              orden.name))
        return self.env['mrp.hoja.calidad']._abrir(self.production_id.sudo().product_id, 'inspeccion')
