# -*- coding: utf-8 -*-
"""Registro patronal IMSS por contrato.

Odoo guarda un solo registro patronal, en ``res.company.l10n_mx_imss_id``
(verificado: el campo existe únicamente en ``res.company`` y en
``res.config.settings``). Quimibond tiene dos, confirmados contra los CFDI que
timbra el despacho: ``C-675994510-1`` (Toluca) y ``Y6087828106`` (México). El
campo vive en ``hr.version`` (el contrato en Odoo 19) y se refleja en el
empleado como hacen los demás campos de la localización."""
from odoo import api, fields, models
from odoo.tools import float_round

from .turno_catalogo import seleccion_turnos


DIVISOR_SALARIO_DIARIO = {'daily': 1, 'weekly': 7, '10_days': 10, '14_days': 14, 'bi-weekly': 15.2083,
                          'monthly': 30.4, 'bi-monthly': 60.8}


def salario_diario(sueldo, periodicidad):
    """Salario diario del sueldo del periodo, a 2 decimales (quincenal ÷ 15.2083 como NOI)."""
    divisor = DIVISOR_SALARIO_DIARIO.get(periodicidad or 'monthly', 30.4)
    return float_round((sueldo or 0.0) / divisor, precision_digits=2)


def sueldo_del_periodo(diario, periodicidad):
    """Inverso de ``salario_diario``: sueldo del periodo a 2 decimales (quincena = SD × 15.2083)."""
    divisor = DIVISOR_SALARIO_DIARIO.get(periodicidad or 'monthly', 30.4)
    return float_round((diario or 0.0) * divisor, precision_digits=2)


AYUDA_SALARIO_DIARIO = (
    "Salario diario del contrato. Puede capturarlo aquí y el sueldo del periodo se calcula solo "
    "(semanal × 7, quincenal × 15.2083, como NOI), o capturar el sueldo y este se calcula "
    "(sueldo ÷ 7 o ÷ 15.2083).")


class HrVersion(models.Model):
    _inherit = 'hr.version'

    l10n_mx_employer_registration = fields.Char(
        string='Registro patronal IMSS',
        size=20,
        groups='hr.group_hr_user',
        help="Registro patronal con el que este contrato cotiza ante el IMSS. Sale en "
             "nomina12:Emisor/@RegistroPatronal del CFDI de nómina. Vacío = el de la compañía.",
    )

    # Salario diario como lo usan las reglas (BASIC, DESC_FALTAS, HE…): quincenal
    # sueldo / 15.2083 a 2 decimales, como NOI; semanal sueldo / 7. Ninguna regla lo
    # lee. Desde 1.49.0 se captura (Jose, 8-dic-2026): al escribirlo, el sueldo del
    # periodo se calcula solo (semanal × 7, quincenal × 15.2083, como NOI guarda la
    # quincena). Ida y vuelta exacta al centavo para cualquier salario diario.
    qb_salario_diario = fields.Monetary(
        string="Salario diario", compute='_compute_qb_salario_diario', inverse='_inverse_qb_salario_diario',
        currency_field='currency_id', groups='hr.group_hr_user',
        help=AYUDA_SALARIO_DIARIO)

    @api.depends('wage', 'schedule_pay')
    def _compute_qb_salario_diario(self):
        for version in self:
            version.qb_salario_diario = salario_diario(version.wage, version.schedule_pay)

    def _inverse_qb_salario_diario(self):
        for version in self:
            sueldo = sueldo_del_periodo(version.qb_salario_diario, version.schedule_pay)
            if float_round(version.wage - sueldo, precision_digits=2):
                version.wage = sueldo

    @api.onchange('qb_salario_diario')
    def _onchange_qb_salario_diario(self):
        for version in self:
            sueldo = sueldo_del_periodo(version.qb_salario_diario, version.schedule_pay)
            if float_round(version.wage - sueldo, precision_digits=2):
                version.wage = sueldo


class HrEmployee(models.Model):
    _inherit = 'hr.employee'

    l10n_mx_employer_registration = fields.Char(
        related='version_id.l10n_mx_employer_registration',
        readonly=False,
        groups='hr.group_hr_user',
    )
    # En la ficha del empleado se calcula del sueldo del empleado (relacionado con su
    # versión vigente) y no por relacionado, para que al capturarlo el sueldo cambie en
    # la pantalla antes de guardar.
    qb_salario_diario = fields.Monetary(
        string="Salario diario", compute='_compute_qb_salario_diario', inverse='_inverse_qb_salario_diario',
        currency_field='currency_id', groups='hr.group_hr_user', help=AYUDA_SALARIO_DIARIO)

    @api.depends('wage', 'schedule_pay')
    def _compute_qb_salario_diario(self):
        for employee in self:
            employee.qb_salario_diario = salario_diario(employee.wage, employee.schedule_pay)

    def _inverse_qb_salario_diario(self):
        for employee in self:
            sueldo = sueldo_del_periodo(employee.qb_salario_diario, employee.schedule_pay)
            if float_round(employee.wage - sueldo, precision_digits=2):
                employee.wage = sueldo

    @api.onchange('qb_salario_diario')
    def _onchange_qb_salario_diario(self):
        for employee in self:
            sueldo = sueldo_del_periodo(employee.qb_salario_diario, employee.schedule_pay)
            if float_round(employee.wage - sueldo, precision_digits=2):
                employee.wage = sueldo

    qb_turno = fields.Selection(
        seleccion_turnos, string="Turno (RH)", groups='hr.group_hr_user',
        help="El turno en que RH tiene a la persona (archivo de turnos del mes). La lista de incidencias "
             "reconoce el turno de cada semana desde las checadas y usa este como confirmación.")
    qb_turno_fijo = fields.Boolean(
        string="Turno fijo", groups='hr.group_hr_user',
        help="No rota cada 15 días. La lista de incidencias mide sus faltas con este turno aunque el checador "
             "vea otro (lo anota).")
