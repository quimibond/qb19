# -*- coding: utf-8 -*-
"""57.210.0: tabla de 10 rollos (elementos 9 y 10) y anexos solos del PPAP."""
import base64
from datetime import datetime, timedelta

from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestPpapSample(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.partner = cls.env['res.partner'].create({'name': 'CLIENTE TABLA', 'is_company': True})
        cls.tela = cls.env['product.product'].create({'name': 'tela tabla', 'default_code': 'WJ999TABLA',
                                                     'type': 'consu', 'is_storable': True, 'tracking': 'lot'})
        cls.team = cls.env['quality.alert.team'].search([], limit=1) or \
            cls.env['quality.alert.team'].create({'name': 'Lab tabla'})
        measure = cls.env.ref('quality_control.test_type_measure')
        picking = cls.env.ref('stock.picking_type_in')
        Point = cls.env['quality.point']
        cls.peso = Point.create({'title': 'Peso', 'sgi_characteristic': 'Peso', 'team_id': cls.team.id,
                                 'test_type_id': measure.id, 'product_ids': [(4, cls.tela.id)],
                                 'tolerance_min': 37.0, 'tolerance_max': 47.0, 'norm_unit': 'g/m²',
                                 'picking_type_ids': [(4, picking.id)]})
        cls.encog = Point.create({'title': 'Encogimiento largo', 'sgi_characteristic': 'Encogimiento largo',
                                  'team_id': cls.team.id, 'test_type_id': measure.id,
                                  'product_ids': [(4, cls.tela.id)], 'tolerance_min': -5.0, 'tolerance_max': 5.0,
                                  'picking_type_ids': [(4, picking.id)]})

    def _rollos(self, n, peso=42.0):
        Check = self.env['quality.check']
        Lot = self.env['stock.lot']
        base = datetime(2026, 8, 1, 12)
        for i in range(n):
            lot = Lot.create({'name': 'TABLA-%02d' % i, 'product_id': self.tela.id})
            when = base + timedelta(days=i)
            for point, valor in ((self.peso, peso + i * 0.1), (self.encog, 0.0)):
                lie, lse = point.tolerance_min, point.tolerance_max
                Check.create({'point_id': point.id, 'team_id': self.team.id, 'product_id': self.tela.id,
                              'measure': valor, 'lot_ids': [(6, 0, lot.ids)], 'control_date': when,
                              'quality_state': 'pass' if lie <= valor <= lse else 'fail'})

    def _ppap(self):
        return self.env['sgi.ppap'].create({'partner_id': self.partner.id, 'product_tmpl_id': self.tela.product_tmpl_id.id,
                                            'reason': 'recertificacion'})

    def _el(self, ppap, seq):
        return ppap.element_ids.filtered(lambda e: e.template_id.sequence == seq)

    def test_01_diez_rollos_mas_recientes(self):
        self._rollos(14)
        ppap = self._ppap()
        peso = ppap.sample_ids.filtered(lambda s: s.name == 'Peso')
        self.assertEqual(len(ppap.sample_ids), 2)
        self.assertEqual(peso.kind, 'dimensional')
        self.assertEqual(peso.n, 10)
        # Del más viejo al más nuevo de los últimos 10 (rollos 4 a 13).
        self.assertAlmostEqual(peso.v1, 42.4)
        self.assertAlmostEqual(peso.v10, 43.3)
        self.assertEqual(peso.spec, '37 – 47 g/m²')
        self.assertEqual(peso.result, 'ok')
        encog = ppap.sample_ids.filtered(lambda s: s.name == 'Encogimiento largo')
        self.assertEqual(encog.kind, 'material')
        self.assertEqual(encog._sgi_values()[0], 0.0, "Un cero medido se imprime, no queda en blanco")
        self.assertIn('TABLA-04', ppap.sample_lots)
        self.assertNotIn('TABLA-03', ppap.sample_lots)
        self.assertEqual(ppap.sample_period, 'ago-2026')
        self.assertEqual(self._el(ppap, 9).state, 'listo', self._el(ppap, 9).source_note)
        self.assertIn('Tabla de 10 rollos', self._el(ppap, 10).source_note)

    def test_02_no_ok_deja_pendiente(self):
        self._rollos(10, peso=46.5)
        ppap = self._ppap()
        peso = ppap.sample_ids.filtered(lambda s: s.name == 'Peso')
        self.assertEqual(peso.result, 'no_ok', "Rollos arriba de 47 g/m²")
        self.assertEqual(self._el(ppap, 9).state, 'pendiente')
        self.assertIn('NO OK', self._el(ppap, 9).source_note)

    def test_03_anexos_de_documentos(self):
        if 'documents.document' not in self.env:
            self.skipTest("Sin Documentos")
        Doc = self.env['documents.document']
        pdf = base64.b64encode(b'%PDF-1.4 prueba')
        iso = Doc.create({'name': 'Certificado ISO 9001_2015 prueba.pdf', 'datas': pdf})
        Doc.create({'name': 'MSDS de otro producto.pdf', 'datas': pdf})
        msds = Doc.create({'name': 'MSDS WJ999TABLA.pdf', 'datas': pdf})
        ppap = self._ppap()
        anexos = self._el(ppap, 17).attachment_ids
        self.assertIn(iso.attachment_id, anexos)
        self.assertIn(msds.attachment_id, anexos)
        self.assertEqual(len(anexos.filtered(lambda a: 'MSDS' in a.name)), 1, "Solo la MSDS del producto")
        self.assertEqual(self._el(ppap, 17).state, 'listo')
        ppap.action_sgi_fill()
        self.assertEqual(self._el(ppap, 17).attachment_ids, anexos, "No se duplican al actualizar")
