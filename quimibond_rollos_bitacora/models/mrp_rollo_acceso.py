# -*- coding: utf-8 -*-
"""Empleados con acceso a cada botón de planta y de Calidad (3.26.0, junta del piloto del 26-nov-2026).

Cada botón tiene su lista de empleados (se eligen por su ficha; al teclear su número en el asistente se busca como
siempre, por la referencia de nómina). Lista vacía = sin restricción: el botón lo usa cualquier empleado válido, como
antes de 3.26.0. Con lista, solo los de la lista; otro número recibe un error con el nombre del botón.
"""
from odoo import api, fields, models, _
from odoo.exceptions import UserError

CLAVES_ACCESO = [
    # (clave, nombre del botón, área)
    ('rama_pesaje', 'Rama: registro y etiquetado de rollos', 'manufactura'),
    ('rama_desperdicio', 'Rama: registro y etiquetado de desperdicios', 'manufactura'),
    ('inspeccion', 'Inspección: registro y etiquetado de rollos', 'manufactura'),
    ('juntar_tramos', 'Inspección: Etiquetar Tramos', 'manufactura'),
    ('clasificacion', 'Empaque: Clasificar y etiquetar rollos (Clasificación)', 'manufactura'),
    ('calidad_rama', 'Calidad: Registro Rama', 'calidad'),
    ('calidad_revision', 'Calidad: Revisión tela acabada', 'calidad'),
    ('calidad_liberar', 'Calidad: Liberar para Empaque', 'calidad'),
]


class MrpRolloAcceso(models.Model):
    _name = 'mrp.rollo.acceso'
    _description = 'Empleados con acceso a un botón de rollos'
    _order = 'sequence, id'

    clave = fields.Selection([(c, n) for c, n, _a in CLAVES_ACCESO], 'Botón', required=True, readonly=True)
    name = fields.Char('Nombre del botón', compute='_compute_name')
    area = fields.Selection([('manufactura', 'Manufactura'), ('calidad', 'Calidad')], 'Área', required=True, readonly=True)
    sequence = fields.Integer(default=10)
    employee_ids = fields.Many2many(
        'hr.employee', 'mrp_rollo_acceso_employee_rel', 'acceso_id', 'employee_id', 'Empleados con acceso',
        help='Vacío = cualquier empleado válido puede usar el botón.')
    restringido = fields.Boolean('Restringido', compute='_compute_restringido')

    _clave_unica = models.Constraint('UNIQUE(clave)', 'Cada botón tiene un solo registro de acceso.')

    @api.depends('clave')
    def _compute_name(self):
        nombres = {c: n for c, n, _a in CLAVES_ACCESO}
        for reg in self:
            reg.name = nombres.get(reg.clave, reg.clave)

    @api.depends('employee_ids')
    def _compute_restringido(self):
        for reg in self:
            reg.restringido = bool(reg.employee_ids)

    @api.model
    def _lista(self, clave):
        """Empleados con acceso al botón; vacío = sin restricción."""
        return self.sudo().search([('clave', '=', clave)], limit=1).employee_ids

    @api.model
    def _verificar(self, clave, empleado):
        """Error si el botón tiene lista y el empleado no está en ella."""
        lista = self._lista(clave)
        if not lista:
            return
        if not empleado or empleado.sudo() not in lista:
            nombre = dict((c, n) for c, n, _a in CLAVES_ACCESO).get(clave, clave)
            raise UserError(_('%(emp)s no tiene acceso al botón «%(boton)s». Pide a tu responsable que te agregue en '
                              'Configuración.', emp=empleado.sudo().name if empleado else _('Ese número'), boton=nombre))


class RolloAccesoMixin(models.AbstractModel):
    """3.31.2 (prueba del piloto, 2026-12-01): el acceso por botón se valida al teclear el número de empleado, no hasta
    el final. Antes, quien no estaba en la lista veía todo el formulario y solo recibía el error al registrar.

    Los asistentes que piden «Número de empleado» heredan este mixin y declaran ``clave_acceso``. Con lista de empleados
    en el botón, un número que no esté en ella recibe el aviso y el campo se limpia (el formulario no se abre). Sin
    lista no se restringe a nadie. La validación al registrar se conserva, por si el asistente se abre por otra vía."""
    _name = 'rollo.acceso.mixin'
    _description = 'Valida el acceso por botón al teclear el número de empleado'

    clave_acceso = None

    @api.onchange('empleado_numero')
    def _onchange_empleado_numero_acceso(self):
        for wiz in self:
            numero = (wiz.empleado_numero or '').strip()
            if not numero or not wiz.clave_acceso:
                continue
            try:
                self.env['mrp.rollo.acceso']._verificar(wiz.clave_acceso, self.env['hr.employee']._qb_operador(numero))
            except UserError as error:
                wiz.empleado_numero = False
                return {'warning': {'title': _('Sin acceso'), 'message': error.args[0]}}
