# -*- coding: utf-8 -*-
"""Permisos para iniciar, pausar y terminar operaciones (3.35.0, pruebas en piso del 2026-12-11).

Tres registros (Iniciar, Pausar, Terminar). Cada uno dice:
  * qué usuarios de Odoo pueden operar (en piso se comparte un usuario) y
  * qué empleados pueden hacerlo y en qué centros de trabajo (línea sin centros y sin «todos» = no autoriza nada).

Con el control encendido (Ajustes de Manufactura) los botones nativos ▶ ⏸ ✓ se cambian por unos que piden el número de
empleado, y el servidor rechaza la llamada directa a los métodos nativos desde la interfaz. Los administradores de
Manufactura no tienen control. Las llamadas internas de Odoo (Producir, cambios de centro, etc.) no se bloquean.
"""
from odoo import api, fields, http, models, _
from odoo.exceptions import UserError

PARAM_CONTROL = 'quimibond_rollos_bitacora.control_operaciones'

ACCIONES = [
    ('iniciar', 'Iniciar'),
    ('pausar', 'Pausar'),
    ('terminar', 'Terminar'),
]
METODOS = {'iniciar': 'button_start', 'pausar': 'button_pending', 'terminar': 'button_finish'}


class MrpOperacionPermiso(models.Model):
    _name = 'mrp.operacion.permiso'
    _description = 'Permisos para iniciar, pausar o terminar operaciones'
    _order = 'sequence, id'

    clave = fields.Selection(ACCIONES, 'Acción', required=True, readonly=True)
    name = fields.Char('Nombre de la acción', compute='_compute_name')
    sequence = fields.Integer(default=10)
    user_ids = fields.Many2many(
        'res.users', 'mrp_operacion_permiso_user_rel', 'permiso_id', 'user_id', 'Usuarios de Odoo autorizados',
        help='Usuarios de Odoo desde los que se puede hacer esta acción (en piso, el usuario compartido). Con el '
             'control encendido, sin usuarios nadie la puede hacer, salvo los administradores.')
    linea_ids = fields.One2many('mrp.operacion.permiso.linea', 'permiso_id', 'Empleados autorizados')

    _clave_unica = models.Constraint('UNIQUE(clave)', 'Cada acción tiene un solo registro de permisos.')

    @api.depends('clave')
    def _compute_name(self):
        nombres = dict(ACCIONES)
        for reg in self:
            reg.name = nombres.get(reg.clave, reg.clave)

    # -- reglas -------------------------------------------------------------------------------------------------
    @api.model
    def _control_activo(self):
        return self.env['ir.config_parameter'].sudo().get_param(PARAM_CONTROL) in ('1', 'True', 'true')

    @api.model
    def _es_admin(self, user=None):
        user = user or self.env.user
        return user.has_group('mrp.group_mrp_manager') or user.has_group('base.group_system')

    @api.model
    def _verificar(self, clave, empleado, centro):
        """Error si el usuario de Odoo o el empleado no pueden hacer la acción en el centro de trabajo."""
        nombre = dict(ACCIONES).get(clave, clave)
        permiso = self.sudo().search([('clave', '=', clave)], limit=1)
        if self.env.user.id not in permiso.user_ids.ids:
            raise UserError(_('Este usuario de Odoo (%(u)s) no está autorizado para «%(a)s» operaciones. Pide a tu '
                              'responsable que lo agregue en Manufactura → Configuración → Permisos de operaciones.',
                              u=self.env.user.name, a=nombre))
        if not empleado:
            raise UserError(_('Teclea tu número de empleado.'))
        lineas = permiso.linea_ids.filtered(lambda l: l.employee_id.id == empleado.sudo().id)
        if not any(l.todos_centros or centro.id in l.workcenter_ids.ids for l in lineas):
            raise UserError(_('%(emp)s no tiene permiso para «%(a)s» en el centro de trabajo %(c)s. Pide a tu '
                              'responsable que lo agregue en Configuración.',
                              emp=empleado.sudo().name, a=nombre, c=centro.display_name))

    @api.model
    def _llamada_directa_ui(self, modelo, metodos):
        """True si la petición HTTP en curso es la interfaz web llamando directo a uno de los métodos (botón de lista,
        formulario o tableta) o a una acción de servidor del menú Acción sobre operaciones. Las llamadas internas de
        Odoo (Producir llama a button_finish por dentro) vienen de otro método de la petición y no cuentan."""
        req = getattr(http, 'request', None)
        if not req or not getattr(req, 'httprequest', None):
            return False
        params = getattr(req, 'params', None) or {}
        if not isinstance(params, dict):
            return False
        metodo = params.get('method')
        if params.get('model') == modelo and metodo in metodos:
            return True
        if params.get('model') == 'ir.actions.server' and metodo == 'run':
            contexto = (params.get('kwargs') or {}).get('context') or {}
            return contexto.get('active_model') == modelo
        return False


class MrpOperacionPermisoLinea(models.Model):
    _name = 'mrp.operacion.permiso.linea'
    _description = 'Empleado autorizado y sus centros de trabajo'
    _order = 'permiso_id, employee_id'

    permiso_id = fields.Many2one('mrp.operacion.permiso', required=True, ondelete='cascade', index=True)
    employee_id = fields.Many2one('hr.employee', 'Empleado', required=True, ondelete='cascade')
    todos_centros = fields.Boolean('Todos los centros')
    workcenter_ids = fields.Many2many(
        'mrp.workcenter', 'mrp_operacion_permiso_linea_wc_rel', 'linea_id', 'workcenter_id', 'Centros de trabajo')

    _empleado_unico = models.Constraint('UNIQUE(permiso_id, employee_id)', 'El empleado ya está en la lista de esta acción.')


class MrpWorkcenterProductivity(models.Model):
    _inherit = 'mrp.workcenter.productivity'

    qb_empleado_inicio_id = fields.Many2one(
        'hr.employee', 'Empleado que inició', copy=False,
        help='Con el usuario de Odoo compartido, quién inició el tiempo (3.35.0).')
    qb_empleado_fin_id = fields.Many2one(
        'hr.employee', 'Empleado que pausó o terminó', copy=False)
