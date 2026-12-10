# -*- coding: utf-8 -*-
"""57.211.0: PPAP en el formato del cliente (COPO DESDP-008)."""
import base64
import io

from odoo.exceptions import UserError
from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestPpapCopo(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.partner = cls.env['res.partner'].create({'name': 'CLIENTE DESDP', 'is_company': True,
                                                     'sgi_supplier_code': '777'})
        cls.tela = cls.env['product.product'].create({'name': 'tela desdp', 'default_code': 'WJ999DESDP',
                                                     'type': 'consu'})

    def _ppap(self):
        ppap = self.env['sgi.ppap'].with_context(sgi_ppap_no_fill=True).create({
            'partner_id': self.partner.id, 'product_tmpl_id': self.tela.product_tmpl_id.id,
            'reason': 'recertificacion', 'customer_part_number': '362110', 'psw_application': 'DOOR PANEL'})
        self.env['sgi.ppap.sample'].create([
            {'ppap_id': ppap.id, 'kind': 'dimensional', 'name': 'Peso', 'unit': 'g/m²', 'spec': '40 ± 3',
             'v1': 41.5, 'v2': 42.0, 'n': 2, 'measured': 'xx', 'result': 'ok'},
            {'ppap_id': ppap.id, 'kind': 'material', 'name': 'Encogimiento largo', 'spec': 'MÁX 5',
             'v1': 6.0, 'n': 1, 'measured': 'x', 'result': 'no_ok'}])
        return ppap

    def test_01_sin_formato_no_genera(self):
        ppap = self._ppap()
        self.assertFalse(ppap.sgi_customer_format)
        with self.assertRaises(UserError):
            ppap.action_sgi_customer_format()

    def test_02_desdp008_llena_lo_que_hay(self):
        self.partner.sgi_ppap_format = 'copo_desdp008'
        ppap = self._ppap()
        self.assertEqual(ppap.sgi_customer_format, 'copo_desdp008')
        ppap.action_sgi_customer_format()
        att = self.env['ir.attachment'].search([('res_model', '=', 'sgi.ppap'), ('res_id', '=', ppap.id),
                                                ('name', 'like', 'DESDP-008')])
        self.assertEqual(len(att), 1)
        import openpyxl
        book = openpyxl.load_workbook(io.BytesIO(base64.b64decode(att.datas)))
        self.assertEqual(book.sheetnames, ['INTRO', 'DIMENSIONAL', 'PERFORMANCE', 'GR&R VAR'])
        intro = {row[1]: row[2] for row in book['INTRO'].iter_rows(values_only=True) if row[1]}
        self.assertEqual(intro['Part Number'], '362110')
        self.assertEqual(intro['Supplier Code'], '777')
        self.assertEqual(intro['Application'], 'DOOR PANEL')
        self.assertIsNone(intro['Division'])
        dim = list(book['DIMENSIONAL'].iter_rows(min_row=8, max_row=8, values_only=True))[0]
        self.assertEqual(dim[1], 'Peso (g/m²)')
        self.assertEqual(dim[5], '41.5, 42')
        self.assertEqual((dim[6], dim[7]), ('X', None))
        perf = list(book['PERFORMANCE'].iter_rows(min_row=8, max_row=8, values_only=True))[0]
        self.assertEqual((perf[6], perf[7]), (None, 'X'))
