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
    # sueldo / 15.2083 a 2 decimales, como NOI; semanal sueldo / 7. Solo se muestra
    # (pedido de Jose, 8-dic-2026); no lo lee ninguna regla.
    qb_salario_diario = fields.Monetary(
        string="Salario diario", compute='_compute_qb_salario_diario', currency_field='currency_id',
        groups='hr.group_hr_user',
        help="Sueldo del contrato entre los días del periodo, como lo calcula la nómina: semanal "
             "÷ 7, quincenal ÷ 15.2083 (como NOI). Se calcula solo; para cambiarlo, cambie el sueldo.")

    @api.depends('wage', 'schedule_pay')
    def _compute_qb_salario_diario(self):
        for version in self:
            version.qb_salario_diario = salario_diario(version.wage, version.schedule_pay)


class HrEmployee(models.Model):
    _inherit = 'hr.employee'

    l10n_mx_employer_registration = fields.Char(
        related='version_id.l10n_mx_employer_registration',
        readonly=False,
        groups='hr.group_hr_user',
    )
    qb_salario_diario = fields.Monetary(
        related='version_id.qb_salario_diario', groups='hr.group_hr_user')

    qb_turno = fields.Selection(
        seleccion_turnos, string="Turno (RH)", groups='hr.group_hr_user',
        help="El turno en que RH tiene a la persona (archivo de turnos del mes). La lista de incidencias "
             "reconoce el turno de cada semana desde las checadas y usa este como confirmación.")
    qb_turno_fijo = fields.Boolean(
        string="Turno fijo", groups='hr.group_hr_user',
        help="No rota cada 15 días. Si el checador ve otro turno, la lista lo anota.")
