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
    ('juntar_tramos', 'Inspección: Juntar Tramos', 'manufactura'),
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
