# -*- coding: utf-8 -*-
from odoo import api, models

from . import regla

# Reportes de account_reports que deben ver el resultado del año sin la
# póliza de cierre. La balanza de comprobación no va: Odoo México ya la trata.
REPORTES = (
    'account_reports.profit_and_loss',
    'account_reports.balance_sheet',
    'account_reports.executive_summary',
)


class AccountReport(models.Model):
    _inherit = 'account.report'

    @api.model
    def _qb_reportes_cierre_anual(self):
        reportes = self.browse()
        for xmlid in REPORTES:
            reportes |= self.env.ref(xmlid, raise_if_not_found=False) or self.browse()
        return reportes

    def get_options(self, previous_options=None):
        options = super().get_options(previous_options or {})
        reporte = self.root_report_id or self
        if reporte in self._qb_reportes_cierre_anual():
            company = self.env.company
            regla.aplicar(options, lambda fecha: company.compute_fiscalyear_dates(fecha)['date_from'])
        return options
