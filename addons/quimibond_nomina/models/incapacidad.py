# -*- coding: utf-8 -*-
"""Incapacidades del IMSS por días naturales, como NOI.

Con la incapacidad aprobada en Ausencias, Odoo descuenta el sueldo por las
**horas** de las entradas de trabajo de incapacidad contra las horas del
periodo: María del Refugio Corona, semana 50 de 2026, incapacidad del martes
al viernes (38 de 67.2 horas) = 3.958 días, sueldo 1,009.23. NOI descuenta
**días naturales del certificado** (4) y conserva el séptimo día, porque la
causa no es imputable al trabajador: 2,322.60 / 7 × 3 = 995.40. Con una
incapacidad de viernes a lunes la diferencia crece (Odoo 1.875 días, NOI 4).

Desde 1.37.0 las reglas de la base lo hacen así (textos en el README,
sección 32):

- ``BASIC`` devuelve el sueldo de las horas de incapacidad (``_qb_incap_monto_horas``),
  como si se hubieran trabajado.
- ``DESC_FALTAS`` y ``DIAS_IMSS`` suman a la entrada ``INCAP`` los días
  naturales de las incapacidades aprobadas (``_qb_incap_dias``): un día de
  sueldo por día y sin cuotas del IMSS esos días, como ya hacían con ``INCAP``
  capturada a mano (Paula De la Luz, semana 22)."""
from odoo import models

CODIGOS_INCAPACIDAD = ('LEAVE1000', 'LEAVE1100', 'LEAVE1200')


class HrPayslip(models.Model):
    _inherit = 'hr.payslip'

    def _qb_incap_dias(self):
        """Días naturales de incapacidad del IMSS aprobada (riesgo de trabajo, maternidad, enfermedad)
        dentro del periodo del recibo. Cada día cuenta una vez aunque se encimen dos ausencias."""
        self.ensure_one()
        if not self.employee_id or not self.date_from or not self.date_to:
            return 0
        leaves = self.env['hr.leave'].sudo().search([
            ('employee_id', '=', self.employee_id.id),
            ('state', '=', 'validate'),
            ('holiday_status_id.work_entry_type_id.code', 'in', list(CODIGOS_INCAPACIDAD)),
            ('request_date_from', '<=', self.date_to),
            ('request_date_to', '>=', self.date_from),
        ])
        dias = set()
        for leave in leaves:
            dia = max(leave.request_date_from, self.date_from)
            fin = min(leave.request_date_to or leave.request_date_from, self.date_to)
            while dia <= fin:
                dias.add(dia)
                dia = dia.fromordinal(dia.toordinal() + 1)
        return len(dias)

    def _qb_incap_monto_horas(self):
        """Lo que Odoo dejó de pagar por las horas de incapacidad de las entradas de trabajo: el sueldo
        del periodo por las horas de incapacidad entre las horas del periodo. ``BASIC`` lo suma para que
        el descuento lo haga ``DESC_FALTAS`` por días naturales."""
        self.ensure_one()
        lineas = self.worked_days_line_ids
        total = sum(lineas.mapped('number_of_hours'))
        incap = sum(lineas.filtered(
            lambda l: l.work_entry_type_id.code in CODIGOS_INCAPACIDAD).mapped('number_of_hours'))
        if not total or not incap:
            return 0.0
        return self.version_id._get_contract_wage() * incap / total
