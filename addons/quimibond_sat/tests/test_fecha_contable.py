# -*- coding: utf-8 -*-
"""La factura de proveedor va al mes de su fecha de factura: no se publica con
fecha contable de un mes anterior sin motivo escrito (caso de la luz emitida
el 2-nov que se refechó al 31-oct)."""
from odoo import fields
from odoo.exceptions import UserError
from odoo.tests import tagged

from .common import SatCommon


@tagged('post_install', '-at_install', 'quimibond_sat')
class TestSatFechaContable(SatCommon):

    def _bill(self, invoice_day, date_day):
        bill = self._invoice(self.proveedor, 1000.0, post=False, day=invoice_day)
        bill.date = fields.Date.from_string(date_day)
        return bill

    def test_previous_month_needs_reason(self):
        bill = self._bill('2026-11-02', '2026-10-31')
        self.assertTrue(bill.sat_fecha_anterior)
        with self.assertRaises(UserError):
            bill.action_post()
        bill.sat_fecha_anterior_motivo = 'Devengo autorizado por Dirección'
        bill.action_post()
        self.assertEqual(bill.state, 'posted')

    def test_same_or_later_month_posts(self):
        same = self._bill('2026-11-20', '2026-11-02')
        self.assertFalse(same.sat_fecha_anterior)
        same.action_post()
        later = self._bill('2026-10-30', '2026-11-03')
        self.assertFalse(later.sat_fecha_anterior)
        later.action_post()
        self.assertEqual((same | later).mapped('state'), ['posted', 'posted'])

    def test_customer_invoice_not_checked(self):
        inv = self._invoice(self.cliente, 1000.0, move_type='out_invoice', post=False, day='2026-11-02')
        inv.date = fields.Date.from_string('2026-10-31')
        self.assertFalse(inv.sat_fecha_anterior)
