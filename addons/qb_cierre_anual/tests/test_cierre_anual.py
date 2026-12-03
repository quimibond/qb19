# -*- coding: utf-8 -*-
from odoo.tests import tagged
from odoo.tests.common import TransactionCase


@tagged('post_install', '-at_install', '-standard', 'qb_cierre_anual')
class TestCierreAnual(TransactionCase):
    """Corre a mano en Odoo.sh: ``--test-tags qb_cierre_anual`` (Enterprise)."""

    def _opciones(self, xmlid, date_from, date_to, mode):
        report = self.env.ref(xmlid)
        return report.get_options({
            'date': {'date_from': date_from, 'date_to': date_to, 'mode': mode, 'filter': 'custom'},
        })

    def _dominios(self, options):
        return [g.get('forced_domain') or [] for g in options['column_groups'].values()]

    def test_estado_de_resultados_excluye_el_cierre_del_ejercicio(self):
        options = self._opciones('account_reports.profit_and_loss', '2025-01-01', '2025-12-31', 'range')
        for dom in self._dominios(options):
            self.assertIn(('move_id.l10n_mx_closing_move', '=', False), [tuple(t) for t in dom if isinstance(t, (list, tuple))])
            self.assertIn(('date', '<', '2025-01-01'), [tuple(t) for t in dom if isinstance(t, (list, tuple))])

    def test_balance_general_toma_el_ejercicio_del_corte(self):
        options = self._opciones('account_reports.balance_sheet', False, '2025-12-31', 'single')
        for dom in self._dominios(options):
            self.assertIn(('date', '<', '2025-01-01'), [tuple(t) for t in dom if isinstance(t, (list, tuple))])

    def test_balanza_no_se_toca(self):
        report = self.env.ref('account_reports.trial_balance_report')
        options = report.get_options({
            'date': {'date_from': '2025-01-01', 'date_to': '2025-12-31', 'mode': 'range', 'filter': 'custom'},
        })
        for dom in self._dominios(options):
            self.assertNotIn(('date', '<', '2025-01-01'),
                             [tuple(t) for t in dom if isinstance(t, (list, tuple))])

    def test_el_resultado_del_ano_no_sale_en_cero(self):
        company = self.env.company
        Account = self.env['account.account']
        ingreso = Account.create({'code': '401991', 'name': 'Prueba ingreso', 'account_type': 'income'})
        caja = Account.create({'code': '101991', 'name': 'Prueba caja', 'account_type': 'asset_current'})
        capital = Account.create({'code': '305991', 'name': 'Prueba resultado', 'account_type': 'equity'})
        diario = self.env['account.journal'].search(
            [('type', '=', 'general'), ('company_id', '=', company.id)], limit=1)
        Move = self.env['account.move']
        venta = Move.create({'journal_id': diario.id, 'date': '2031-06-30', 'line_ids': [
            (0, 0, {'account_id': caja.id, 'debit': 1000.0}),
            (0, 0, {'account_id': ingreso.id, 'credit': 1000.0}),
        ]})
        cierre = Move.create({'journal_id': diario.id, 'date': '2031-12-31', 'l10n_mx_closing_move': True, 'line_ids': [
            (0, 0, {'account_id': ingreso.id, 'debit': 1000.0}),
            (0, 0, {'account_id': capital.id, 'credit': 1000.0}),
        ]})
        (venta | cierre).action_post()

        report = self.env.ref('account_reports.profit_and_loss')
        options = report.get_options({
            'date': {'date_from': '2031-01-01', 'date_to': '2031-12-31', 'mode': 'range', 'filter': 'custom'},
        })
        nep = report.line_ids.filtered(lambda l: l.code == 'NEP')
        self.assertTrue(nep, 'El estado de resultados nativo trae el renglón NEP (utilidad neta).')
        valores = [c.get('no_format') for l in report._get_lines(options) for c in l['columns']
                   if c.get('report_line_id') == nep.id]
        # Sin la regla, la póliza de cierre deja la utilidad del año en cero.
        self.assertAlmostEqual(valores[0], 1000.0)
