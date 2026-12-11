# -*- coding: utf-8 -*-
"""Mediciones de un libro de Inspección de prueba (sin red): lote por la orden, datos del rollo, aviso, tablero y CoA.
Mediciones inventadas para la prueba."""
from unittest.mock import patch

from odoo import fields
from odoo.tests import TransactionCase, tagged


def _captura(articulo, orden, pesos, con_fecha=True):
    """CAPTURA LAB con PESO (38 +5/-3) en un rollo por columna desde la F, y los datos del rollo."""
    filas = [[''] * (5 + len(pesos)) for _ in range(16)]
    celdas = {(0, 0): 'ARTICULO', (1, 0): articulo,
              (0, 2): 'PESO', (1, 2): 'gr/m2', (2, 2): 'MT001', (3, 2): '38 +5/-3', (4, 2): 1,
              (0, 6): 'DATOS', (2, 6): 'FECHA', (4, 6): 1, (2, 7): '# ORDEN', (2, 8): '# ROLLO',
              (2, 9): 'MAQUINA DE TEJIDO', (2, 10): 'RAMA', (2, 11): 'OPERADOR DE RAMA', (2, 12): 'LABORATORISTA',
              (2, 13): 'HILO/ LOTE'}
    for i, peso in enumerate(pesos):
        col = 5 + i
        celdas.update({(col, 2): peso, (col, 6): fields.Date.today().strftime('%d/%m/%Y') if con_fecha else '', (col, 7): orden, (col, 8): str(i + 1),
                       (col, 9): '28', (col, 10): '2', (col, 11): 'OPERADOR PRUEBA', (col, 12): 'LAB PRUEBA',
                       (col, 13): '75/36 H*PRUEBA'})
    for (c, r), v in celdas.items():
        filas[r][c] = v
    return filas


class _Cliente:
    def __init__(self, archivos, hojas):
        self.archivos, self.hojas = archivos, hojas

    def listar(self, folder_id):
        return list(self.archivos)

    def valores(self, file_id, hoja):
        return self.hojas.get(file_id)


@tagged('post_install', '-at_install', '-standard', 'qb_sgi', 'qb_calidad_mediciones')
class TestMediciones(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.producto = cls.env['product.product'].create({
            'name': 'Tela prueba mediciones', 'default_code': 'WJ996MEDICION', 'is_storable': True,
            'tracking': 'lot'})
        cls.lote = cls.env['stock.lot'].create({'name': '30001 J2', 'product_id': cls.producto.id})
        cls.otro_lote = cls.env['stock.lot'].create({'name': '300011 J2', 'product_id': cls.producto.id})
        # Lote de carga de inventario con el mismo nombre que el «# ROLLO» del libro: no debe tomarse (1.0.5).
        cls.lote_numero = cls.env['stock.lot'].create({'name': '1', 'product_id': cls.producto.id})
        cls.carpeta = cls.env['qb.calidad.drive.carpeta'].create({
            'name': 'Prueba inspección', 'folder_id': 'carpeta-medicion', 'tipo': 'inspeccion'})
        cls.env['ir.config_parameter'].sudo().set_param(
            'qb_calidad_mediciones.alertas_desde', fields.Date.to_string(fields.Date.today()))
        cls.env['ir.config_parameter'].sudo().set_param(
            'qb_calidad_mediciones.usuario_alertas', str(cls.env.ref('base.user_admin').id))

    def _leer(self, pesos, orden='30001-J', con_fecha=True):
        archivo = {'id': 'm1', 'name': 'WJ996 INSPECCION', 'mimeType': 'application/vnd.google-apps.spreadsheet',
                   'modifiedTime': fields.Datetime.now().strftime('%Y-%m-%dT%H:%M:%S.000Z'), 'ruta': ''}
        with patch.object(type(self.env['qb.calidad.drive.carpeta']), '_qb_cliente',
                          lambda s: _Cliente([archivo], {'m1': _captura('WJ996MEDICION', orden, pesos, con_fecha)})):
            self.carpeta._qb_leer(forzar=True)
        return self.env['quality.check'].search([('product_id', '=', self.producto.id), ('qb_etapa', '!=', False)],
                                                order='id')

    def test_01_lote_por_orden_y_datos_del_rollo(self):
        checks = self._leer([39, 40])
        self.assertEqual(len(checks), 2)
        self.assertEqual(checks.lot_ids, self.lote)          # no confunde 300011 con 30001
        self.assertEqual(checks[0].qb_fecha_libro, fields.Date.today())
        self.assertEqual(set(checks.mapped('qb_etapa')), {'inspeccion'})
        self.assertEqual(checks[0].qb_orden_libro, '30001-J')
        self.assertEqual(checks[0].qb_maquina_tejido, '28')
        self.assertEqual(checks[0].qb_operador_rama, 'OPERADOR PRUEBA')
        self.assertEqual(checks[0].qb_hilo_lote, '75/36 H*PRUEBA')
        self.assertEqual(checks[0].qb_especificacion, '38 +5/-3')
        self.assertEqual(self.lote.qb_medicion_count, 2)
        self.assertIn('OPERADOR PRUEBA', self.lote.qb_trazabilidad)

    def test_02_aviso_fuera_de_especificacion(self):
        checks = self._leer([39, 50])
        malo = checks.filtered(lambda c: c.quality_state == 'fail')
        self.assertEqual(len(malo), 1)
        avisos = self.env['mail.activity'].search([('res_model', '=', 'quality.check'), ('res_id', 'in', checks.ids),
                                                   ('sgi_cron_key', '=like', 'qb_fuera_spec:%')])
        self.assertEqual(len(avisos), 1)
        # Volver a leer no repite el aviso.
        self._leer([39, 50])
        self.assertEqual(self.env['mail.activity'].search_count([
            ('res_model', '=', 'quality.check'), ('sgi_cron_key', '=like', 'qb_fuera_spec:%'),
            ('res_id', 'in', checks.ids)]), 1)

    def test_02b_sin_fecha_no_avisa(self):
        # Sin «FECHA» la medición toma la fecha de la lectura: no debe avisar (main, 10-dic-2026: ~10,500 avisos).
        checks = self._leer([39, 50], con_fecha=False)
        self.assertFalse(checks.mapped('qb_fecha_libro'))
        self.assertFalse(self.env['mail.activity'].search_count([
            ('res_model', '=', 'quality.check'), ('res_id', 'in', checks.ids),
            ('sgi_cron_key', '=like', 'qb_fuera_%')]))

    def test_03_tablero(self):
        self._leer([39, 40, 41, 40, 39])
        self.env['qb.calidad.capacidad']._qb_recalcular()
        fila = self.env['qb.calidad.capacidad'].search([('product_id', '=', self.producto.id)])
        self.assertEqual(len(fila), 1)
        self.assertEqual((fila.n, fila.etapa, fila.caracteristica), (5, 'inspeccion', 'PESO'))
        self.assertAlmostEqual(fila.media, 39.8)
        self.assertTrue(fila.tiene_cpk and fila.pocas)

    def test_04_coa_del_embarque(self):
        self._leer([39, 40])
        cliente = self.env['res.partner'].create({'name': 'Cliente CoA prueba', 'sgi_requires_coa': True})
        stock = self.env.ref('stock.stock_location_stock')
        self.env['stock.quant']._update_available_quantity(self.producto, stock, 100, lot_id=self.lote)
        tipo = self.env['stock.picking.type'].search([('code', '=', 'outgoing'),
                                                      ('company_id', '=', self.env.company.id)], limit=1)
        picking = self.env['stock.picking'].create({
            'partner_id': cliente.id, 'picking_type_id': tipo.id, 'location_id': stock.id,
            'location_dest_id': self.env.ref('stock.stock_location_customers').id,
            'move_ids': [(0, 0, {'product_id': self.producto.id, 'product_uom_qty': 10,
                                 'product_uom': self.producto.uom_id.id, 'location_id': stock.id,
                                 'location_dest_id': self.env.ref('stock.stock_location_customers').id})]})
        picking.action_confirm()
        picking.action_assign()
        picking.move_ids.quantity = 10
        picking.move_ids.picked = True
        picking._action_done()
        # Validar no genera el CoA (1.0.4: no estorba el surtido); lo hace la acción planificada.
        self.assertEqual(picking.sgi_coa_status, 'pendiente')
        self.env['stock.picking'].cron_qb_coa_pendientes()
        self.assertEqual(picking.sgi_coa_status, 'adjunto')
        aviso = self.env['mail.activity'].search([('res_model', '=', 'stock.picking'), ('res_id', '=', picking.id),
                                                  ('sgi_cron_key', '=like', 'qb_coa_listo:%')])
        self.assertEqual(len(aviso), 1)
        lineas = picking._qb_coa_lineas()
        self.assertEqual(lineas[0]['caracteristicas'][0]['dictamen'], 'conforme')
        self.assertEqual(lineas[0]['caracteristicas'][0]['n'], 2)

    def test_05_ancho_contra_tela_relajada_de_la_ficha(self):
        """1.0.7: el punto de ancho toma la tela relajada de la ficha (aquí simulada) en lugar del libro."""
        Volcado = self.env['qb.calidad.volcado']
        car = {'nombre': 'ANCHO DE TELA', 'unidad': 'm', 'metodo': 'MT002', 'spec': '1.6 +0.05/-0.02',
               'nominal': 1.6, 'minimo': 1.58, 'maximo': 1.65}
        rel = {'nominal': 1.71, 'lie': 1.685, 'lse': 1.74, 'ficha': 'WJ996MEDICION', 'texto': '1.71 +0.03/-0.025'}
        with patch.object(type(Volcado), '_qb_ancho_relajado', lambda s, p: rel):
            punto = Volcado._qb_punto(self.producto, car, 'inspeccion', 'Prueba', {})
        self.assertAlmostEqual(punto.tolerance_min, 1.685)
        self.assertAlmostEqual(punto.tolerance_max, 1.74)
        self.assertEqual(Volcado._qb_limites(punto), (1.685, 1.74))
        # Otra característica no se toca, y sin ficha el ancho se queda con el libro.
        peso = dict(car, nombre='PESO', unidad='gr/m2', spec='38 +5/-3', nominal=38, minimo=35, maximo=43)
        with patch.object(type(Volcado), '_qb_ancho_relajado', lambda s, p: rel):
            punto_peso = Volcado._qb_punto(self.producto, peso, 'inspeccion', 'Prueba', {})
        self.assertAlmostEqual(punto_peso.tolerance_max, 43)
        otro = self.env['product.product'].create({'name': 'Sin ficha', 'default_code': 'WJ995SINFICHA'})
        with patch.object(type(Volcado), '_qb_ancho_relajado', lambda s, p: None):
            punto_libro = Volcado._qb_punto(otro, car, 'inspeccion', 'Prueba', {})
        self.assertAlmostEqual(punto_libro.tolerance_min, 1.58)
        self.assertAlmostEqual(punto_libro.tolerance_max, 1.65)
