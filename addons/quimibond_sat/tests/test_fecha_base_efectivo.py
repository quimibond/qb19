# -*- coding: utf-8 -*-
"""El traslado de IVA en base de efectivo va en la fecha más reciente entre
el pago y la factura (regla de Quimibond), no en la del pago (Odoo 19)."""
from odoo import Command, fields
from odoo.addons.account.tests.common import AccountTestInvoicingCommon
from odoo.tests import tagged


@tagged('post_install', '-at_install', 'quimibond_sat')
class TestFechaBaseEfectivo(AccountTestInvoicingCommon):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.env.company.tax_exigibility = True
        transicion = cls.env['account.account'].create({
            'name': 'IVA PENDIENTE', 'code': 'QBTWAIT',
            'account_type': 'liability_current', 'reconcile': True,
        })
        Tax = cls.env['account.tax']
        cls.iva_venta = Tax.create({
            'name': 'IVA 16% flujo venta (prueba)', 'amount_type': 'percent', 'amount': 16.0,
            'type_tax_use': 'sale', 'tax_exigibility': 'on_payment',
            'cash_basis_transition_account_id': transicion.id,
        })
        cls.iva_compra = Tax.create({
            'name': 'IVA 16% flujo compra (prueba)', 'amount_type': 'percent', 'amount': 16.0,
            'type_tax_use': 'purchase', 'tax_exigibility': 'on_payment',
            'cash_basis_transition_account_id': transicion.id,
        })

    def _factura(self, move_type, day, tax):
        move = self.env['account.move'].create({
            'move_type': move_type, 'partner_id': self.partner_a.id,
            'invoice_date': day, 'date': day,
            'invoice_line_ids': [Command.create({
                'product_id': self.product_a.id, 'price_unit': 1000.0, 'tax_ids': [Command.set(tax.ids)],
            })],
        })
        move.action_post()
        return move

    def _pago(self, day, amount, proveedor):
        payment = self.env['account.payment'].create({
            'partner_id': self.partner_a.id, 'amount': amount, 'date': day,
            'payment_type': 'outbound' if proveedor else 'inbound',
            'partner_type': 'supplier' if proveedor else 'customer',
        })
        payment.action_post()
        return payment

    def _fecha_traslado(self, move_type, fecha_factura, fecha_pago, bloqueo=None):
        proveedor = move_type == 'in_invoice'
        self.env.company.fiscalyear_lock_date = False
        factura = self._factura(move_type, fecha_factura, self.iva_compra if proveedor else self.iva_venta)
        pago = self._pago(fecha_pago, factura.amount_total, proveedor)
        if bloqueo:
            self.env.company.fiscalyear_lock_date = fields.Date.from_string(bloqueo)
        tipo = 'liability_payable' if proveedor else 'asset_receivable'
        (factura + pago.move_id).line_ids.filtered(lambda l: l.account_id.account_type == tipo).reconcile()
        traslado = self.env['account.move'].search([('tax_cash_basis_origin_move_id', '=', factura.id)])
        self.assertEqual(len(traslado), 1)
        return fields.Date.to_string(traslado.date)

    def test_fechas(self):
        casos = [
            # (factura, pago, bloqueo, traslado esperado)
            ('2026-12-03', '2026-11-05', None, '2026-12-03'),          # pago anticipado: mes de la factura (Syltzer)
            ('2026-11-05', '2026-12-03', None, '2026-12-03'),          # pago posterior: mes del pago
            ('2026-11-05', '2026-12-03', '2026-12-31', '2027-01-01'),  # mes bloqueado: primer día abierto
        ]
        for move_type in ('in_invoice', 'out_invoice'):
            for factura, pago, bloqueo, esperado in casos:
                with self.subTest(move_type=move_type, factura=factura, pago=pago, bloqueo=bloqueo):
                    self.assertEqual(self._fecha_traslado(move_type, factura, pago, bloqueo), esperado)
