# -*- coding: utf-8 -*-
from markupsafe import Markup
from odoo import api, fields, models, _
from odoo.exceptions import UserError

from ..models.mrp_operacion_permiso import ACCIONES, METODOS


class MrpOperacionWizard(models.TransientModel):
    """Iniciar, pausar o terminar una operación con el número de empleado (3.35.0).

    Valida el usuario de Odoo (en piso es compartido) y el empleado para la acción y el centro de trabajo, y llama al
    método nativo. Guarda quién fue en el tiempo de la operación y en el chatter de la orden. Los administradores de
    Manufactura pueden dejar el número vacío."""
    _name = 'mrp.operacion.wizard'
    _description = 'Iniciar, pausar o terminar una operación con número de empleado'

    workorder_id = fields.Many2one('mrp.workorder', 'Operación', required=True, readonly=True)
    accion = fields.Selection(ACCIONES, 'Acción', required=True, readonly=True)
    centro_id = fields.Many2one(related='workorder_id.workcenter_id', string='Centro de trabajo')
    orden = fields.Char(related='workorder_id.production_id.name', string='Orden')
    es_admin = fields.Boolean(compute='_compute_es_admin')
    empleado_numero = fields.Char('Número de empleado')
    empleado_nombre = fields.Char('Empleado', compute='_compute_empleado_nombre')

    @api.depends_context('uid')
    def _compute_es_admin(self):
        admin = self.env['mrp.operacion.permiso']._es_admin()
        for wiz in self:
            wiz.es_admin = admin

    @api.depends('empleado_numero')
    def _compute_empleado_nombre(self):
        Emp = self.env['hr.employee']
        for wiz in self:
            emp = Emp._qb_operador(wiz.empleado_numero)
            wiz.empleado_nombre = emp.name if emp else False

    @api.onchange('empleado_numero')
    def _onchange_empleado_numero(self):
        """Avisa al teclear el número si ese empleado no puede hacer la acción en este centro."""
        for wiz in self:
            numero = (wiz.empleado_numero or '').strip()
            if not numero or not wiz.workorder_id or not wiz.accion:
                continue
            try:
                emp = self.env['hr.employee']._qb_operador_requerido(numero)
                if not self.env['mrp.operacion.permiso']._es_admin():
                    self.env['mrp.operacion.permiso']._verificar(wiz.accion, emp, wiz.workorder_id.workcenter_id)
            except UserError as error:
                wiz.empleado_numero = False
                return {'warning': {'title': _('Sin permiso'), 'message': error.args[0]}}

    def action_confirmar(self):
        self.ensure_one()
        wo = self.workorder_id
        Permiso = self.env['mrp.operacion.permiso']
        admin = Permiso._es_admin()
        numero = (self.empleado_numero or '').strip()
        if numero or not admin:
            emp = self.env['hr.employee']._qb_operador_requerido(numero)
        else:
            emp = self.env['hr.employee']
        if not admin:
            Permiso._verificar(self.accion, emp, wo.workcenter_id)
        abiertos = wo.time_ids.filtered(lambda t: not t.date_end)
        getattr(wo.with_context(qb_op_ok=True), METODOS[self.accion])()
        emp_sudo = emp.sudo()
        if emp_sudo:
            if self.accion == 'iniciar':
                nuevos = wo.time_ids.filtered(lambda t: not t.date_end and not t.qb_empleado_inicio_id)
                nuevos.sudo().write({'qb_empleado_inicio_id': emp_sudo.id})
            else:
                abiertos.filtered('date_end').sudo().write({'qb_empleado_fin_id': emp_sudo.id})
        quien = emp_sudo.name if emp_sudo else _('administrador %s', self.env.user.name)
        verbo = {'iniciar': _('iniciada'), 'pausar': _('pausada'), 'terminar': _('terminada')}[self.accion]
        wo.production_id.message_post(body=Markup('%s: %s') % (
            _('Operación %(op)s (%(c)s) %(v)s por', op=wo.name, c=wo.workcenter_id.display_name, v=verbo), quien))
        return {'type': 'ir.actions.act_window_close'}
