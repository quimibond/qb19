# -*- coding: utf-8 -*-
from odoo.tests import TransactionCase, tagged
from odoo.exceptions import ValidationError
from odoo.tools import mute_logger

from .common_documents import sgi_hide_real_documents


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestSgiFormatMap(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        sgi_hide_real_documents(cls.env)
        cls.Map = cls.env['sgi.format.map']
        # Los mapeos son noupdate y MAST los edita en producción: la prueba
        # fija los de venta y compra que valida.
        cls.Map.search([('model_name', '=', 'sale.order')]).write(
            {'sgi_code': 'F-P-A28-12', 'sgi_code_alt': 'F-P-A28-06',
             'document_id': False, 'document_alt_id': False})
        cls.Map.search([('model_name', '=', 'purchase.order')]).write(
            {'sgi_code': 'F-P-A02-03', 'document_id': False})
        # Remisiones: los mapeos reales se archivan (se deshace al final) y la
        # prueba siembra el suyo. D-02 (57.84.0) le pone la clave nueva al
        # mapeo real ligado (F-P-A16-01 → F-…), y sgi_hide_real_documents lo
        # desliga: el banner mostraba esa clave nueva y no la que se valida.
        cls.Map.search([('model_name', '=', 'stock.picking')]).write({'active': False})
        cls.Map.create({'model_id': cls.env['ir.model']._get('stock.picking').id,
                        'sgi_code': 'F-P-A16-01', 'note': 'General prueba'})
        cls.partner = cls.env['res.partner'].create({'name': 'Cliente Formato'})
        cls.product = cls.env['product.product'].create({
            'name': 'Tela de prueba', 'type': 'consu', 'list_price': 10.0,
        })
        # Documento vigente para la clave de cotización (rev viva en Documentos)
        cls.doc_quote = cls.env['documents.document'].create({
            'name': 'F-P-A28-12 COTIZACION.xlsx',
            'type': 'binary',
            'sgi_is_controlled': True,
            'sgi_doc_type': 'formato',
            'sgi_code': 'F-P-A28-12',
            'sgi_revision': 3,
            'sgi_state': 'vigente',
        })

    def _new_sale(self):
        return self.env['sale.order'].create({
            'partner_id': self.partner.id,
            'order_line': [(0, 0, {'product_id': self.product.id, 'product_uom_qty': 1})],
        })

    def test_01_revision_viva_desde_documentos(self):
        order = self._new_sale()
        self.assertEqual(order.sgi_format_info(), "F-P-A28-12 · Rev. 03")
        # Sube la revisión en Documentos -> el registro la refleja sin tocar nada
        self.doc_quote.sgi_state = 'obsoleto'
        self.env['documents.document'].create({
            'name': 'F-P-A28-12 COTIZACION.xlsx',
            'type': 'binary',
            'sgi_is_controlled': True,
            'sgi_doc_type': 'formato',
            'sgi_code': 'F-P-A28-12',
            'sgi_revision': 4,
            'sgi_state': 'vigente',
        })
        order.invalidate_recordset()
        self.assertEqual(order.sgi_format_info(), "F-P-A28-12 · Rev. 04")

    def test_02_clave_sin_documento_vigente(self):
        # La OC está mapeada (F-P-A02-03; la 01 es la Requisición) pero no
        # cargamos su documento en el test: degrada a la clave sola.
        po = self.env['purchase.order'].create({'partner_id': self.partner.id})
        self.assertEqual(po.sgi_format_info(), "F-P-A02-03")

    def test_03_venta_clave_por_estado(self):
        order = self._new_sale()
        self.assertTrue(order.sgi_format_banner.startswith("F-P-A28-12"))
        order.action_confirm()
        order.invalidate_recordset()
        self.assertTrue(order.sgi_format_banner.startswith("F-P-A28-06"))

    def test_04_picking_solo_salidas(self):
        wh = self.env['stock.warehouse'].search([], limit=1)
        pick_in = self.env['stock.picking'].create({
            'picking_type_id': wh.in_type_id.id,
            'location_id': self.env.ref('stock.stock_location_suppliers').id,
            'location_dest_id': wh.lot_stock_id.id,
        })
        self.assertFalse(pick_in.sgi_format_banner)
        pick_out = self.env['stock.picking'].create({
            'picking_type_id': wh.out_type_id.id,
            'location_id': wh.lot_stock_id.id,
            'location_dest_id': self.env.ref('stock.stock_location_customers').id,
        })
        self.assertTrue(pick_out.sgi_format_banner.startswith("F-P-A16-01"))

    def test_05_modelo_sin_mapeo(self):
        self.Map.search([('model_name', '=', 'sale.order')]).unlink()
        order = self._new_sale()
        self.assertFalse(order.sgi_format_banner)

    def test_06_mapeo_unico_por_modelo(self):
        model = self.env['ir.model']._get('sale.order')
        with self.assertRaises(Exception), self.cr.savepoint(), \
                mute_logger('odoo.sql_db'):
            self.Map.create({'model_id': model.id, 'sgi_code': 'F-P-A28-12'})
            self.env.flush_all()

    def test_07_clave_invalida(self):
        model = self.env['ir.model']._get('res.company')
        with self.assertRaises(ValidationError):
            self.Map.create({'model_id': model.id, 'sgi_code': 'FORMATO-XYZ'})

    def test_08_render_pie_de_pagina(self):
        order = self._new_sale()
        html = str(self.env['ir.qweb']._render(
            'quimibond_sgi.sgi_format_footer', {'sgi_rec': order}))
        self.assertIn('F-P-A28-12', html)
        self.assertIn('Rev. 03', html)
        # Sin registro -> el pie no pinta nada
        empty = str(self.env['ir.qweb']._render(
            'quimibond_sgi.sgi_format_footer', {'sgi_rec': False}))
        self.assertNotIn('Formato controlado', empty)
        # Las herencias de los reportes nativos existen
        for xmlid in ('quimibond_sgi.report_saleorder_document_sgi',
                      'quimibond_sgi.report_purchaseorder_document_sgi',
                      'quimibond_sgi.report_delivery_document_sgi'):
            self.assertTrue(self.env.ref(xmlid))

    def test_09_clave_heredada_sin_tipos_que_exijan_clave(self):
        """56.38.2: al actualizar desde 56.28, ningún tipo exige clave todavía
        (la 56.32.0 lo enciende después de cargar los XML). La clave heredada
        del Dropbox tiene que pasar igual, o el update revienta en
        sgi_format_map_data.xml."""
        self.env['sgi.document.type'].search([]).write({'code_required': False})
        fmap = self.Map.create({'sgi_code': 'F-P-A01-32', 'note': 'Prueba 56.38.2'})
        self.assertEqual(fmap.sgi_code, 'F-P-A01-32')
        with self.assertRaises(ValidationError), mute_logger('odoo.sql_db'):
            self.Map.create({'sgi_code': 'NO-ES-CLAVE', 'note': 'Prueba 56.38.2'})
