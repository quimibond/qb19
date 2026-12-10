# -*- coding: utf-8 -*-
"""Un libro de Revisión de tela acabada se lee (JSON base + revisiones) y cada rollo × característica queda como
inspección con medida; el PPAP la ve como resultado de producción. Mediciones de prueba, inventadas para la prueba."""
import json
import uuid

from odoo.tests import TransactionCase, tagged


def _captura(extra=None):
    celdas = {
        'A3': 'PESO', 'B3': 'gr/m2', 'C3': 'MT001', 'D3': '38 +5/-3', 'E3': '1', 'E4': '2',
        'A5': 'ENCOGIMIENTO ANCHO\n10x10 cm', 'B5': '%', 'C5': 'MT006', 'D5': 'MÁX -3', 'E5': '1',
        'A7': 'DATOS', 'C7': 'FECHA', 'E7': '1', 'C8': '# ORDEN', 'C9': '# ROLLO', 'C10': 'LABORATORISTA',
        # rollo 1 (columna F)
        'F3': '39', 'F4': '41', 'F5': '-1.5', 'F7': '03/12/2026', 'F9': 'NO-EXISTE-0001',
        # rollo 2 (columna G): fuera de especificación
        'G3': '50', 'G7': '04/12/2026',
    }
    celdas.update(extra or {})
    return {'version': '18.5.10', 'sheets': [{'id': 's1', 'name': 'SPECS', 'cells': {}},
                                              {'id': 's2', 'name': 'CAPTURA LAB', 'cells': celdas}]}


@tagged('post_install', '-at_install', '-standard', 'qb_sgi', 'qb_hojas_calidad_sgi')
class TestPasarMediciones(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.producto = cls.env['product.product'].create({'name': 'Tela prueba libro', 'default_code': 'WJ999LIBRO',
                                                          'type': 'consu'})
        cls.doc = cls.env['documents.document'].create({
            'name': 'libro prueba', 'handler': 'spreadsheet', 'mimetype': 'application/o-spreadsheet',
            'spreadsheet_data': json.dumps(_captura())})
        plantilla = cls.env['mrp.hoja.calidad.plantilla'].create({
            'articulo': 'WJ999LIBRO', 'tipo': 'inspeccion', 'plantilla_id': cls.doc.id})
        cls.hoja = cls.env['mrp.hoja.calidad'].create({'plantilla_id': plantilla.id, 'documento_id': cls.doc.id,
                                                       'numero': 1})

    def _checks(self):
        return self.env['quality.check'].search([('qb_hoja_id', '=', self.hoja.id)])

    def test_01_pasa_mediciones_y_punto_bajo_pedido(self):
        self.hoja._qb_pasar_mediciones(forzar=True)
        checks = self._checks()
        self.assertEqual(len(checks), 3)  # rollo 1: peso y encogimiento; rollo 2: peso
        peso1 = checks.filtered(lambda c: c.qb_libro_ref.endswith('columna F · PESO'))
        self.assertAlmostEqual(peso1.measure, 40.0)  # promedio de 39 y 41
        self.assertEqual(peso1.quality_state, 'pass')
        peso2 = checks.filtered(lambda c: c.qb_libro_ref.endswith('columna G · PESO'))
        self.assertEqual(peso2.quality_state, 'fail')
        enc = checks.filtered(lambda c: 'ENCOGIMIENTO' in c.qb_libro_ref)
        self.assertEqual(enc.quality_state, 'pass')  # «MÁX -3» por valor absoluto: -1.5 encoge menos de 3 %
        self.assertEqual((enc.point_id.tolerance_min, enc.point_id.tolerance_max), (-3.0, 3.0))
        punto = peso1.point_id
        self.assertEqual(punto.measure_frequency_type, 'on_demand')
        self.assertEqual((punto.tolerance_min, punto.tolerance_max), (35.0, 43.0))
        self.assertIn('sin lote', self.hoja.qb_lectura)

    def test_02_revision_cambia_y_borra(self):
        self.hoja._qb_pasar_mediciones(forzar=True)
        for cmd in ({'type': 'UPDATE_CELL', 'sheetId': 's2', 'col': 6, 'row': 2, 'content': '40'},
                    {'type': 'UPDATE_CELL', 'sheetId': 's2', 'col': 5, 'row': 4, 'content': ''}):
            self.doc.dispatch_spreadsheet_message({
                'type': 'REMOTE_REVISION', 'serverRevisionId': self.doc.current_revision_uuid,
                'nextRevisionId': str(uuid.uuid4()), 'version': 1, 'commands': [cmd], 'clientId': 'prueba'})
        self.hoja._qb_pasar_mediciones()
        checks = self._checks()
        self.assertEqual(len(checks), 2)
        self.assertEqual(checks.filtered(lambda c: c.qb_libro_ref.endswith('columna G · PESO')).quality_state, 'pass')

    def test_03_sin_cambios_no_relee(self):
        self.hoja._qb_pasar_mediciones(forzar=True)
        leido = self.hoja.qb_leido_el
        self.hoja._qb_pasar_mediciones()
        self.assertEqual(self.hoja.qb_leido_el, leido)

    def test_04_ppap_ve_las_mediciones(self):
        self.hoja._qb_pasar_mediciones(forzar=True)
        partner = self.env['res.partner'].create({'name': 'CLIENTE LIBRO', 'is_company': True})
        ppap = self.env['sgi.ppap'].with_context(sgi_ppap_no_fill=True).create({
            'partner_id': partner.id, 'product_tmpl_id': self.producto.product_tmpl_id.id, 'level': '3',
            'reason': 'recertificacion'})
        stats = {st['name']: st for st in ppap._sgi_production_stats()}
        self.assertEqual(stats['PESO']['n'], 2)
        self.assertEqual(stats['PESO']['fails'], 1)


@tagged('post_install', '-at_install', '-standard', 'qb_sgi', 'qb_hojas_calidad_sgi')
class TestLibroRama(TransactionCase):
    """1.1.0: el libro de Rama pasa sus mediciones a puntos propios («PESO · RAMA»), aparte de Inspección."""

    def _hoja(self, tipo, producto):
        doc = self.env['documents.document'].create({
            'name': 'libro %s' % tipo, 'handler': 'spreadsheet', 'mimetype': 'application/o-spreadsheet',
            'spreadsheet_data': json.dumps(_captura())})
        plantilla = self.env['mrp.hoja.calidad.plantilla'].create({
            'articulo': producto.default_code, 'tipo': tipo, 'plantilla_id': doc.id})
        return self.env['mrp.hoja.calidad'].create({'plantilla_id': plantilla.id, 'documento_id': doc.id, 'numero': 1})

    def test_rama_en_su_propio_punto(self):
        producto = self.env['product.product'].create({'name': 'Tela prueba rama', 'default_code': 'WJ998RAMA',
                                                       'type': 'consu'})
        rama, insp = self._hoja('rama', producto), self._hoja('inspeccion', producto)
        self.env['mrp.hoja.calidad'].cron_qb_pasar_mediciones()
        peso_rama = rama.qb_check_ids.filtered(lambda c: c.qb_libro_ref.endswith('columna F · PESO'))
        peso_insp = insp.qb_check_ids.filtered(lambda c: c.qb_libro_ref.endswith('columna F · PESO'))
        self.assertEqual(len(rama.qb_check_ids), 3)
        self.assertEqual(peso_rama.point_id.sgi_characteristic, 'PESO · RAMA')
        self.assertEqual(peso_insp.point_id.sgi_characteristic, 'PESO')
        self.assertNotEqual(peso_rama.point_id, peso_insp.point_id)


@tagged('post_install', '-at_install', '-standard', 'qb_sgi', 'qb_hojas_calidad_sgi')
class TestDriveAOdoo(TransactionCase):
    """1.2.0: cuando un artículo ya se captura en un libro de Odoo, su libro de Google Drive deja de leerse."""

    def test_libro_de_drive_pasa_a_odoo(self):
        producto = self.env['product.product'].create({'name': 'Tela prueba cambio', 'default_code': 'WJ996CAMBIO',
                                                       'type': 'consu'})
        carpeta = self.env['qb.calidad.drive.carpeta'].create({'name': 'Prueba', 'folder_id': 'carpeta-cambio',
                                                               'tipo': 'inspeccion'})
        libro = self.env['qb.calidad.drive.libro'].create({'name': 'WJ996 INSPECCION', 'file_id': 'x-cambio',
                                                           'carpeta_id': carpeta.id, 'articulo': 'WJ996CAMBIO'})
        self.assertFalse(libro._qb_en_odoo())
        doc = self.env['documents.document'].create({
            'name': 'libro cambio', 'handler': 'spreadsheet', 'mimetype': 'application/o-spreadsheet',
            'spreadsheet_data': json.dumps(_captura())})
        plantilla = self.env['mrp.hoja.calidad.plantilla'].create({
            'articulo': producto.default_code, 'tipo': 'inspeccion', 'plantilla_id': doc.id})
        hoja = self.env['mrp.hoja.calidad'].create({'plantilla_id': plantilla.id, 'documento_id': doc.id,
                                                    'numero': 1})
        self.assertFalse(libro._qb_en_odoo())  # libro de Odoo sin mediciones: Drive sigue
        hoja._qb_pasar_mediciones(forzar=True)
        self.assertTrue(libro._qb_en_odoo())
