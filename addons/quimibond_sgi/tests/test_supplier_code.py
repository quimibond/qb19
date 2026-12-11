# -*- coding: utf-8 -*-
"""57.212.0: código de proveedor por planta del cliente."""
from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestSupplierCode(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.cliente = cls.env['res.partner'].create({'name': 'CLIENTE PLANTAS', 'is_company': True,
                                                    'sgi_supplier_code': '999'})
        cls.tela = cls.env['product.product'].create({'name': 'tela plantas', 'default_code': 'WJ999PLANTA',
                                                     'type': 'consu'})

    def _ppap(self):
        return self.env['sgi.ppap'].create({'partner_id': self.cliente.id, 'reason': 'recertificacion',
                                            'product_tmpl_id': self.tela.product_tmpl_id.id})

    def _codigo(self, plant, code):
        return self.env['sgi.supplier.code'].create({'partner_id': self.cliente.id, 'plant': plant, 'code': code})

    def test_01_sin_plantas_usa_el_codigo_general(self):
        self.assertEqual(self._ppap().psw_supplier_code, '999')

    def test_02_una_planta(self):
        linea = self._codigo('Planta 1', '111')
        ppap = self._ppap()
        self.assertEqual(ppap.psw_supplier_code, '111')
        self.assertEqual(ppap.sgi_supplier_code_id, linea)

    def test_03_varias_plantas_no_adivina(self):
        self._codigo('Planta 1', '111')
        self._codigo('Planta 2', '222')
        ppap = self._ppap()
        self.assertFalse(ppap.psw_supplier_code)
        self.assertFalse(ppap.sgi_supplier_code_id)

    def test_04_planta_elegida(self):
        self._codigo('Planta 1', '111')
        linea2 = self._codigo('Planta 2', '222')
        ppap = self._ppap()
        ppap.sgi_supplier_code_id = linea2
        ppap.action_sgi_fill()
        self.assertEqual(ppap.psw_supplier_code, '222')
