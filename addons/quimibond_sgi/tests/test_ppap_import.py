# -*- coding: utf-8 -*-
"""57.207.0: el listado de Calidad F-P-C14-01 se carga como antecedentes y la revalidación anual nace sola."""
import base64
import io
from datetime import datetime

from dateutil.relativedelta import relativedelta

from unittest.mock import patch

from odoo import fields
from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestPpapImport(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.partner = cls.env['res.partner'].create({'name': 'CLIENTE LISTADO PPAP', 'is_company': True,
                                                     'customer_rank': 1})
        cls.tela = cls.env['product.product'].create({'name': 'tela listado', 'default_code': 'WJ999LISTADO',
                                                      'type': 'consu'})

    def _xlsx(self, rows):
        import openpyxl
        book = openpyxl.Workbook()
        sheet = book.active
        sheet.title = '2025'
        sheet.append(['LISTADO DE EMISION DE PPAP'])
        sheet.append(['No.', 'Fecha de solicitud', 'Deadline', 'Numero de parte', 'Articulo', 'Cliente',
                      'Nivel de emision', 'Fecha de emision', 'Fecha de aprovacion', 'Estatus'])
        for row in rows:
            sheet.append(row)
        out = io.BytesIO()
        book.save(out)
        return base64.b64encode(out.getvalue())

    def test_01_probar_y_cargar(self):
        file = self._xlsx([
            [1, datetime(2025, 4, 4), 'NA', 'P-1', 'WJ999LISTADO', 'CLIENTE LISTADO PPAP', 3,
             datetime(2025, 4, 10), datetime(2025, 5, 1), 'APROBADO'],
            [2, datetime(2025, 9, 3), 'NA', 'P-1', 'WJ999LISTADO', 'CLIENTE LISTADO PPAP', 4,
             datetime(2025, 9, 8), None, 'EN ESPERA DE APROBACIÓN'],
            [3, datetime(2025, 9, 3), 'NA', 'P-2', 'NOEXISTE123', 'CLIENTE LISTADO PPAP', 3,
             datetime(2025, 9, 8), None, ''],
            [4, datetime(2025, 9, 3), 'NA', 'P-3', 'WJ999LISTADO', 'CLIENTE QUE NO EXISTE', 3,
             datetime(2025, 9, 8), None, ''],
        ])
        wiz = self.env['sgi.ppap.import'].create({'file': file, 'filename': 'listado.xlsx'})
        wiz.action_test()
        actions = wiz.line_ids.sorted('row').mapped('action')
        self.assertEqual(actions, ['create', 'create', 'skip', 'skip'])
        self.assertFalse(self.env['sgi.ppap'].search([('partner_id', '=', self.partner.id)]), "Probar no escribe")
        wiz.action_load()
        ppaps = self.env['sgi.ppap'].search([('partner_id', '=', self.partner.id)], order='date_submitted')
        self.assertEqual(ppaps.mapped('state'), ['aprobado', 'enviado'])
        self.assertTrue(all(ppaps.mapped('sgi_is_history')))
        self.assertFalse(any(ppaps.mapped('sgi_filled_at')), "Un antecedente no se llena desde Odoo")
        self.assertFalse(self.env['sgi.fmea'].search([('product_tmpl_id', '=', self.tela.product_tmpl_id.id)]),
                         "Ni crea AMEF")
        self.assertTrue(self.partner.sgi_requires_ppap)
        self.assertEqual(self.partner.sgi_ppap_level, '4', "Nivel del PPAP más reciente")
        self.assertTrue(self.partner.sgi_ppap_level_to_confirm, "Niveles distintos en el listado")
        wiz2 = self.env['sgi.ppap.import'].create({'file': file, 'filename': 'listado.xlsx'})
        wiz2.action_test()
        self.assertEqual(wiz2.line_ids.filtered(lambda l: l.row in (3, 4)).mapped('action'), ['exists', 'exists'],
                         "No se repite")

    def test_02_revalidacion_anual(self):
        self.partner.write({'sgi_requires_ppap': True, 'sgi_ppap_level': '3'})
        today = fields.Date.today()
        old = self.env['sgi.ppap'].with_context(sgi_ppap_no_fill=True).create({
            'partner_id': self.partner.id, 'product_tmpl_id': self.tela.product_tmpl_id.id, 'level': '3',
            'reason': 'solicitud_cliente', 'state': 'aprobado', 'sgi_is_history': True,
            'date_submitted': today - relativedelta(months=12), 'date_decision': today - relativedelta(months=11, days=20),
        })
        self.assertTrue(old.sgi_revalidation_due)
        created = self.env['sgi.ppap'].cron_sgi_ppap_revalidation()
        self.assertEqual(len(created), 1)
        self.assertEqual(created.reason, 'recertificacion')
        self.assertEqual(created.sgi_revalidation_of_id, old)
        self.assertFalse(self.env['sgi.ppap'].cron_sgi_ppap_revalidation(), "No se repite con una abierta")

    def test_03_una_parte_que_falla_no_detiene_la_revalidacion(self):
        """57.215.0: si el PPAP de una parte no se puede crear, las demás se crean y la falla queda registrada."""
        self.partner.write({'sgi_requires_ppap': True, 'sgi_ppap_level': '3'})
        otra = self.env['product.product'].create({'name': 'tela listado 2', 'default_code': 'WJ998LISTADO',
                                                   'type': 'consu'})
        today = fields.Date.today()
        Ppap = self.env['sgi.ppap'].with_context(sgi_ppap_no_fill=True)
        viejos = Ppap.create([{
            'partner_id': self.partner.id, 'product_tmpl_id': tmpl.id, 'level': '3', 'reason': 'solicitud_cliente',
            'state': 'aprobado', 'sgi_is_history': True, 'date_submitted': today - relativedelta(months=12),
            'date_decision': today - relativedelta(months=11, days=20),
        } for tmpl in (self.tela.product_tmpl_id, otra.product_tmpl_id)])
        mala = otra.product_tmpl_id
        original = type(self.env['sgi.ppap'])._sgi_fill_from_odoo

        def _fill(records, post=False):
            if mala in records.product_tmpl_id:
                raise ValueError("ruta rota de prueba")
            return original(records, post=post)

        antes = self.env['sgi.cron.failure'].search_count([])
        with patch.object(type(self.env['sgi.ppap']), '_sgi_fill_from_odoo', _fill):
            created = self.env['sgi.ppap'].cron_sgi_ppap_revalidation()
        self.assertEqual(created.product_tmpl_id, self.tela.product_tmpl_id, "La parte sana sí se revalida")
        self.assertEqual(self.env['sgi.cron.failure'].search_count([]), antes + 1)
        self.assertEqual(len(viejos), 2)
