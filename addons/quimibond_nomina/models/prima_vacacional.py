# -*- coding: utf-8 -*-
"""Prima vacacional en el aniversario de ingreso, también para la planta (1.48.0; en producción como 1.40.3).

Hasta 1.40.2 las reglas ``PVAC_EXEMPT`` (467) y ``PVAC_TAX`` (468) de «Paga
regular» pagaban la prima sola en la quincena del aniversario solo a los
quincenales; a la planta semanal RH la capturaba a mano como entrada
``PRIMA_VAC`` (importe), igual que en NOI. Jose, 8-dic-2026: en planta también
se paga por aniversario, así que la semana del aniversario la calcula Odoo.

``_qb_prima_vac_monto`` es lo que pagan las dos reglas (textos en el README,
sección 40):

- Si el recibo trae la entrada «Prima vacacional» (``PRIMA_VAC``), manda lo
  capturado, aunque sea **cero** (así RH quita la automática en un caso
  especial).
- Si no, en el periodo que contiene el aniversario de ingreso: días de
  vacaciones de la LFT por los años cumplidos × salario diario × la tasa de
  prima del contrato (``l10n_mx_holiday_bonus_rate``: 41 % planta, 25 %
  quincenales).
- No se paga sola si ya hay una prima pagada (recibo validado o pagado) en los
  300 días antes del periodo: RH la adelantó en otra semana y no se paga doble."""
from datetime import timedelta

from dateutil.relativedelta import relativedelta

from odoo import models

from .imss import dias_vacaciones_lft

CODIGOS_PRIMA = ('PVAC_EXEMPT', 'PVAC_TAX')
DIAS_SIN_REPETIR = 300


class HrPayslip(models.Model):
    _inherit = 'hr.payslip'

    def _qb_aniversario_en_periodo(self):
        """(aniversario, años cumplidos) si un aniversario de ingreso cae dentro del periodo; si no, None.
        Revisa el año de las dos fechas porque la última semana del año cruza a enero."""
        self.ensure_one()
        if not self.employee_id or not self.date_from or not self.date_to:
            return None
        alta = self.employee_id._get_first_version_date()
        if not alta:
            return None
        for anio in sorted({self.date_from.year, self.date_to.year}):
            aniversario = alta + relativedelta(year=anio)
            if self.date_from <= aniversario <= self.date_to and anio > alta.year:
                return aniversario, anio - alta.year
        return None

    def _qb_salario_diario_prima(self):
        """Salario diario con los días reales del periodo: 7 la semanal y 15.2083 (365/24) la quincenal,
        no los 15 de ``l10n_mx_daily_salary``."""
        self.ensure_one()
        dias = self._rule_parameter('l10n_mx_schedule_table')[self.version_id.schedule_pay]
        if dias >= 15:
            dias = (dias / 30) * (365 / 12)
        return self.version_id._get_contract_wage() / dias

    def _qb_prima_ya_pagada(self, desde):
        """¿Hay prima vacacional en un recibo validado o pagado del trabajador desde ``desde``?"""
        self.ensure_one()
        lineas = self.env['hr.payslip.line'].sudo().search([
            ('slip_id.employee_id', '=', self.employee_id.id),
            ('slip_id.state', 'in', ['validated', 'paid']),
            ('slip_id', '!=', self.id or 0),
            ('slip_id.date_to', '>=', desde),
            ('slip_id.date_from', '<', self.date_from),
            ('code', 'in', list(CODIGOS_PRIMA)),
            ('total', '>', 0),
        ], limit=1)
        return bool(lineas)

    def _qb_prima_vac_monto(self):
        """Prima vacacional del recibo antes de separar exenta y gravada (reglas 467 y 468)."""
        self.ensure_one()
        capturada = self.input_line_ids.filtered(lambda l: l.input_type_id.code == 'PRIMA_VAC')
        if capturada:
            return sum(capturada.mapped('amount'))
        encontrado = self._qb_aniversario_en_periodo()
        if not encontrado:
            return 0.0
        aniversario, anios = encontrado
        if self._qb_prima_ya_pagada(self.date_from - timedelta(days=DIAS_SIN_REPETIR)):
            return 0.0
        tasa = (self.version_id.l10n_mx_holiday_bonus_rate or 0.0) / 100
        return dias_vacaciones_lft(anios) * self._qb_salario_diario_prima() * tasa
