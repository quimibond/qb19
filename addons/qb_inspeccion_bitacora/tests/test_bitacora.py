# -*- coding: utf-8 -*-
"""Lectura de una bitácora de prueba: rollos, lote por la orden, defectos fuera del catálogo, releer sin duplicar,
corrección en el Excel y lote con sus porcentajes. Renglones inventados con el formato real de «Lecturas (2)»."""
import base64
import datetime as dt
import io

from odoo.tests import TransactionCase, tagged

ENC = ('ARTICULO', 'ASTERISCO', 'CLAVE', 'MTS', 'KG', 'LOTE', 'LETRA', 'ROLLO', 'DEFECTO', 'FOLIO', 'DIA')
D = dt.datetime(2026, 12, 3)


def _excel(filas):
    import openpyxl
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = 'Lecturas (2)'
    for f in [ENC] + filas:
        ws.append(list(f))
    buf = io.BytesIO()
    wb.save(buf)
    return base64.b64encode(buf.getvalue())


@tagged('post_install', '-at_install', '-standard', 'qb_sgi', 'qb_inspeccion_bitacora')
class TestBitacora(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.producto = cls.env['product.product'].create({
            'name': 'Tela prueba bitácora', 'default_code': 'WJ997BITACORA', 'is_storable': True, 'tracking': 'lot'})
        cls.lote = cls.env['stock.lot'].create({'name': '30002 J1', 'product_id': cls.producto.id})
        cls.filas = [
            ('WJ997BITACORA', '*', 590, 500, 40.0, '30002 J', None, 1, None, 70001, D),
            ('WJ997BITACORA*', '*', '590F', 100, 8.0, '30002 J', None, 2, 'JLS ZZQ', 70001, D),
            ('WJ997BITACORA', '*', 590, 400, 32.0, '30002 J', None, 3, None, 70001, D),
        ]

    def _leer(self, filas):
        archivo = self.env['qb.inspeccion.archivo'].create({'name': 'prueba.xlsx', 'datas': _excel(filas)})
        archivo.action_leer()
        archivo._qb_leer()
        return archivo

    def test_leer_y_releer(self):
        a1 = self._leer(self.filas)
        self.assertEqual(a1.state, 'leido')
        self.assertEqual(a1.rollos_nuevos, 3)
        rollos = self.env['qb.inspeccion.rollo'].search([('product_id', '=', self.producto.id)])
        self.assertEqual(len(rollos), 3)
        self.assertEqual(rollos.lot_ids, self.lote)
        fe = rollos.filtered(lambda r: r.calidad == 'fe')
        self.assertEqual(sorted(fe.defecto_ids.mapped('code')), ['JLS', 'ZZQ'])
        self.assertFalse(fe.defecto_ids.filtered(lambda d: d.code == 'ZZQ').en_catalogo)
        self.assertEqual(self.lote.qb_bit_rollos, 3)
        self.assertAlmostEqual(self.lote.qb_bit_primera_pct, 90.0)
        self.assertAlmostEqual(self.lote.qb_bit_fe_pct, 10.0)
        # El mismo archivo otra vez: repetido, no duplica.
        a2 = self._leer(self.filas)
        self.assertEqual(a2.state, 'repetido')
        # La bitácora del día siguiente: un rollo más y el rollo 3 corregido (450 m).
        filas = self.filas[:2] + [
            ('WJ997BITACORA', '*', 590, 450, 32.0, '30002 J', None, 3, None, 70001, D),
            ('WJ997BITACORA', '*', 590, 500, 40.0, '30002 J', None, 4, None, 70001, D),
        ] + [('WJ997BITACORA', '*', 590, 500, 40.0, '30002 J', None, 10 + i, None, 70001, D) for i in range(40)]
        a3 = self._leer(filas)
        self.assertEqual(a3.rollos_nuevos, 42)
        self.assertEqual(a3.rollos_quitados, 1)
        rollos = self.env['qb.inspeccion.rollo'].search([('product_id', '=', self.producto.id)])
        self.assertEqual(len(rollos), 44)
        self.assertEqual(rollos.filtered(lambda r: r.rollo == '3').metros, 450)

    def test_sin_hoja(self):
        import openpyxl
        wb = openpyxl.Workbook()
        wb.active.append(['NADA'])
        buf = io.BytesIO()
        wb.save(buf)
        archivo = self.env['qb.inspeccion.archivo'].create({'name': 'otro.xlsx',
                                                            'datas': base64.b64encode(buf.getvalue())})
        archivo.action_leer()
        archivo._qb_leer()
        self.assertEqual(archivo.state, 'descartado')

    def test_mediciones_del_rollo(self):
        self._leer(self.filas)
        rollo = self.env['qb.inspeccion.rollo'].search([('product_id', '=', self.producto.id)], limit=1)
        accion = rollo.action_ver_mediciones()
        self.assertEqual(accion['res_model'], 'quality.check')
        self.assertIn(('lot_ids', 'in', self.lote.ids), accion['domain'])
