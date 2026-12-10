# -*- coding: utf-8 -*-
"""Lectura de una carpeta de Drive con un cliente de prueba (sin red). Mediciones inventadas para la prueba."""
from unittest.mock import patch

from odoo.tests import TransactionCase, tagged

from odoo.addons.qb_calidad_drive.models import drive


def _captura(articulo, peso_g='50'):
    filas = [[''] * 8 for _ in range(12)]
    for (c, r), v in {(0, 0): 'ARTICULO', (1, 0): articulo,
                      (0, 2): 'PESO', (1, 2): 'gr/m2', (2, 2): 'MT001', (3, 2): '38 +5/-3', (4, 2): 1, (4, 3): 2,
                      (0, 7): 'DATOS', (2, 7): 'FECHA', (4, 7): 1, (2, 8): '# ORDEN', (2, 9): '# ROLLO',
                      (5, 2): 39, (5, 3): 41, (5, 7): 46000, (5, 9): 'NO-EXISTE-0001',
                      (6, 2): peso_g, (6, 7): 46001}.items():
        filas[r][c] = v
    return filas


class _Cliente:
    def __init__(self, archivos, hojas):
        self.archivos, self.hojas = archivos, hojas

    def listar(self, folder_id):
        return list(self.archivos)

    def valores(self, file_id, hoja):
        return self.hojas.get(file_id)


@tagged('post_install', '-at_install', '-standard', 'qb_sgi', 'qb_calidad_drive')
class TestLeerDrive(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.producto = cls.env['product.product'].create({'name': 'Tela prueba Drive', 'default_code': 'WJ997DRIVE',
                                                          'type': 'consu'})
        cls.carpeta = cls.env['qb.calidad.drive.carpeta'].create({'name': 'Prueba', 'folder_id': 'carpeta-prueba',
                                                                  'tipo': 'rama'})
        # Las carpetas reales (datos del módulo) no entran a la prueba de la acción planificada.
        cls.env['qb.calidad.drive.carpeta'].search([('id', '!=', cls.carpeta.id)]).active = False

    def _leer(self, archivos, hojas):
        with patch.object(type(self.env['qb.calidad.drive.carpeta']), '_qb_cliente',
                          lambda s: _Cliente(archivos, hojas)):
            self.carpeta._qb_leer(forzar=False)
        return self.env['qb.calidad.drive.libro'].with_context(active_test=False).search(
            [('carpeta_id', '=', self.carpeta.id)])

    def _archivo(self, fid, nombre, t='2026-12-01T10:00:00.000Z'):
        return {'id': fid, 'name': nombre, 'mimeType': 'application/vnd.google-apps.spreadsheet',
                'modifiedTime': t, 'ruta': ''}

    def test_01_lee_principal_omite_base_y_copias(self):
        libros = self._leer(
            [self._archivo('a', 'WJ997-175 RAMA.'), self._archivo('b', 'BASE RAMA'),
             self._archivo('c', 'WJ997-175 RAMA (1)')],
            {'a': _captura('WJ997DRIVE'), 'b': _captura('WJ997DRIVE'), 'c': _captura('WJ997DRIVE')})
        a = libros.filtered(lambda lib: lib.file_id == 'a')
        self.assertEqual(a.estado, 'leido')
        self.assertEqual(a.product_id, self.producto)
        self.assertEqual(len(a.check_ids), 2)
        peso = a.check_ids.filtered(lambda c: c.qb_libro_ref.endswith('columna F · PESO'))
        self.assertAlmostEqual(peso.measure, 40.0)
        self.assertEqual(peso.point_id.sgi_characteristic, 'PESO · RAMA')
        self.assertEqual(peso.point_id.measure_frequency_type, 'on_demand')
        self.assertEqual(a.check_ids.filtered(lambda c: 'columna G' in c.qb_libro_ref).quality_state, 'fail')
        self.assertEqual(set((libros - a).mapped('estado')), {'omitido'})
        self.assertFalse((libros - a).check_ids)

    def test_02_mismo_articulo_gana_el_mas_reciente(self):
        libros = self._leer(
            [self._archivo('a', 'WJ997 RAMA', '2026-11-01T10:00:00Z'),
             self._archivo('b', 'WJ997 RAMA NUEVO', '2026-12-05T10:00:00Z')],
            {'a': _captura('WJ997DRIVE'), 'b': _captura('WJ997DRIVE')})
        a, b = (libros.filtered(lambda lib, f=f: lib.file_id == f) for f in ('a', 'b'))
        self.assertEqual((a.estado, b.estado), ('omitido', 'leido'))
        self.assertFalse(a.check_ids)
        self.assertEqual(len(b.check_ids), 2)

    def test_03_sin_cambios_no_relee_y_cambio_corrige(self):
        archivos = [self._archivo('a', 'WJ997 RAMA')]
        libro = self._leer(archivos, {'a': _captura('WJ997DRIVE')})
        leido = libro.leido_el
        self._leer(archivos, {'a': _captura('WJ997DRIVE', peso_g='40')})
        self.assertEqual(libro.leido_el, leido)  # misma versión de Drive: no se baja otra vez
        self._leer([self._archivo('a', 'WJ997 RAMA', '2026-12-09T10:00:00Z')], {'a': _captura('WJ997DRIVE', '40')})
        self.assertEqual(libro.check_ids.filtered(lambda c: 'columna G' in c.qb_libro_ref).quality_state, 'pass')

    def test_04_sin_producto_y_archivo_quitado(self):
        libro = self._leer([self._archivo('a', 'XX RAMA')], {'a': _captura('NO-EXISTE-EN-ODOO')})
        self.assertEqual(libro.estado, 'error')
        self.assertIn('NO-EXISTE-EN-ODOO', libro.motivo)
        self._leer([], {})
        self.assertFalse(libro.active)

    def test_05_ppap_ve_las_mediciones_de_drive(self):
        self._leer([self._archivo('a', 'WJ997 RAMA')], {'a': _captura('WJ997DRIVE')})
        partner = self.env['res.partner'].create({'name': 'CLIENTE DRIVE', 'is_company': True})
        ppap = self.env['sgi.ppap'].with_context(sgi_ppap_no_fill=True).create({
            'partner_id': partner.id, 'product_tmpl_id': self.producto.product_tmpl_id.id, 'level': '3',
            'reason': 'recertificacion'})
        # Las fechas de la hoja de prueba son de dic-2025: ventana amplia.
        self.env['ir.config_parameter'].sudo().set_param('quimibond_sgi.ppap_meses_produccion', '120')
        stats = {st['name']: st for st in ppap._sgi_production_stats()}
        self.assertEqual(stats['PESO · RAMA']['n'], 2)

    def test_06_por_lotes_y_sigue_en_segundo_plano(self):
        """1.0.1: el botón lee un lote y deja lo demás a la acción planificada (Odoo.sh corta una petición larga y
        Google limita las lecturas por minuto)."""
        otros = [self.env['product.product'].create({'name': 'Tela lote %s' % i, 'default_code': 'WJ99%sLOTE' % i,
                                                     'type': 'consu'}) for i in range(3)]
        archivos = [self._archivo('l%s' % i, 'WJ99%s RAMA' % i) for i in range(3)]
        hojas = {'l%s' % i: _captura(p.default_code) for i, p in enumerate(otros)}
        Cron = self.env.ref('qb_calidad_drive.cron_leer_drive')
        antes = self.env['ir.cron.trigger'].search_count([('cron_id', '=', Cron.id)])
        with patch.object(drive, 'LOTE', 2), patch.object(type(self.env['qb.calidad.drive.carpeta']), '_qb_cliente',
                                                           lambda s: _Cliente(archivos, hojas)):
            self.carpeta.action_leer()  # 1.0.2: solo registra los libros y lanza la acción planificada
            libros = self.carpeta.with_context(active_test=False).libro_ids
            self.assertEqual(set(libros.mapped('estado')), {'pendiente'})
            self.assertGreater(self.env['ir.cron.trigger'].search_count([('cron_id', '=', Cron.id)]), antes)
            self.env['qb.calidad.drive.carpeta'].cron_qb_leer_drive()
            self.assertEqual(sorted(libros.mapped('estado')), ['leido', 'leido', 'pendiente'])
            self.env['qb.calidad.drive.carpeta'].cron_qb_leer_drive()
            self.assertEqual(set(libros.mapped('estado')), {'leido'})

    def test_07_error_sin_cambios_no_se_reintenta_en_cada_pasada(self):
        libro = self._leer([self._archivo('a', 'XX RAMA')], {'a': _captura('NO-EXISTE-EN-ODOO')})
        self.assertEqual(libro.estado, 'error')
        self.assertFalse(libro._qb_por_leer())

    def test_08_limite_de_un_solo_lado(self):
        """1.0.3: «MIN 40» se guarda como mínima 40 y máxima 0 (sin máximo) y aprueba con 40 o más."""
        Volcado = self.env['qb.calidad.volcado']
        punto = self.env['quality.point'].new({'tolerance_min': 40.0, 'tolerance_max': 0.0})
        self.assertEqual(Volcado._qb_limites(punto), (40.0, None))
        punto = self.env['quality.point'].new({'tolerance_min': -3.0, 'tolerance_max': 3.0})
        self.assertEqual(Volcado._qb_limites(punto), (-3.0, 3.0))
        punto = self.env['quality.point'].new({'tolerance_min': 0.0, 'tolerance_max': 0.0})
        self.assertEqual(Volcado._qb_limites(punto), (None, None))

    def test_09_ppap_tabla_de_rollos_y_plan_de_control(self):
        """1.0.5: la tabla de 10 rollos lee las columnas del libro y, sin plan, se arma uno en borrador."""
        self._leer([self._archivo('a', 'WJ997 RAMA')], {'a': _captura('WJ997DRIVE')})
        tmpl = self.producto.product_tmpl_id
        self.assertFalse(tmpl.sgi_control_plan_id)
        partner = self.env['res.partner'].create({'name': 'CLIENTE TABLA DRIVE', 'is_company': True})
        ppap = self.env['sgi.ppap'].create({'partner_id': partner.id, 'product_tmpl_id': tmpl.id, 'level': '3',
                                            'reason': 'recertificacion'})
        plan = tmpl.sgi_control_plan_id
        self.assertTrue(plan, "Se arma el plan desde los libros")
        self.assertEqual(plan.state, 'borrador', "Nunca vigente solo: Calidad lo libera")
        self.assertEqual(plan.point_ids.mapped('sgi_characteristic'), ['PESO · RAMA'])
        self.assertIn('por definir', plan.notes)
        el7 = ppap.element_ids.filtered(lambda e: e.template_id.sequence == 7)
        self.assertEqual(el7.state, 'pendiente')
        fila = ppap.sample_ids
        self.assertEqual(len(fila), 1)
        self.assertEqual(fila.spec, '38 +5/-3', "La especificación como la escribió Calidad")
        self.assertEqual((fila.n, fila.measured[:2]), (2, 'xx'))
        self.assertAlmostEqual(fila.v1, 40.0)
        self.assertAlmostEqual(fila.v2, 50.0)
        self.assertEqual(fila.result, 'no_ok')
        # Un segundo llenado no arma otro plan.
        ppap.action_sgi_fill()
        self.assertEqual(self.env['sgi.control.plan'].search_count([('product_tmpl_ids', 'in', tmpl.ids)]), 1)

    def test_10_lote_de_otro_producto_y_fecha_del_libro(self):
        """1.0.6: el «# ROLLO» no toma el lote de otro producto, y la fecha del libro se conserva aunque cambie el
        dictamen (Odoo pone «ahora» como fecha de control al cambiar el estado)."""
        otro = self.env['product.product'].create({'name': 'Otro', 'default_code': 'PF999OTRO', 'type': 'consu',
                                                   'is_storable': True, 'tracking': 'lot'})
        self.env['stock.lot'].create({'name': 'NO-EXISTE-0001', 'product_id': otro.id})
        archivos = [self._archivo('a', 'WJ997 RAMA')]
        libro = self._leer(archivos, {'a': _captura('WJ997DRIVE')})
        f = libro.check_ids.filtered(lambda c: 'columna F' in c.qb_libro_ref)
        self.assertFalse(f.lot_ids, "El lote «NO-EXISTE-0001» es de otro producto")
        g = libro.check_ids.filtered(lambda c: 'columna G' in c.qb_libro_ref)
        esperada = drive.lector.fecha(46001)
        self.assertEqual(g.control_date.date(), esperada)
        self.assertEqual(g.quality_state, 'fail')
        self._leer([self._archivo('a', 'WJ997 RAMA', '2026-12-09T10:00:00Z')], {'a': _captura('WJ997DRIVE', '40')})
        self.assertEqual(g.quality_state, 'pass')
        self.assertEqual(g.control_date.date(), esperada, "Cambió el dictamen, no la fecha del rollo")

    def test_11_sin_notas_y_leer_un_libro_en_segundo_plano(self):
        """1.0.7: la lectura no deja notas en el chatter de cada inspección, y «Leer ahora» del libro no lee dentro
        de la petición: lo deja para la acción planificada."""
        libro = self._leer([self._archivo('a', 'WJ997 RAMA')], {'a': _captura('WJ997DRIVE')})
        self.assertTrue(libro.check_ids)
        self.assertFalse(self.env['mail.message'].search_count(
            [('model', '=', 'quality.check'), ('res_id', 'in', libro.check_ids.ids)]))
        with patch.object(type(self.env['qb.calidad.drive.carpeta']), '_qb_cliente',
                          lambda s: _Cliente([], {})):
            libro.action_leer()
        self.assertFalse(libro.modificado_leido, "Queda para la siguiente pasada en segundo plano")
        self.assertEqual(libro.estado, 'leido', "No se leyó en la petición")

    def test_12_orden_de_otro_producto_y_libro_con_error_no_detiene(self):
        """1.0.8: la «# ORDEN» del libro solo liga una orden del mismo artículo, y un libro que truena queda en
        «Error» sin detener a los demás."""
        otro = self.env['product.product'].create({'name': 'Otro OP', 'default_code': 'PF998OTRO', 'type': 'consu'})
        op = self.env['mrp.production'].create({'product_id': otro.id, 'product_qty': 1})
        op.name = 'ORD-PRUEBA-1'
        celdas = _captura('WJ997DRIVE')
        celdas[8][5] = 'ORD-PRUEBA-1'
        Libro = type(self.env['qb.calidad.drive.libro'])
        original = Libro._qb_volcar

        def volcar(libro, c):
            if libro.file_id == 'malo':
                raise ValueError("libro roto")
            return original(libro, c)

        with patch.object(Libro, '_qb_volcar', volcar):
            libros = self._leer([self._archivo('a', 'WJ997 RAMA'), self._archivo('malo', 'WJ996 RAMA')],
                                {'a': celdas, 'malo': _captura('WJ996DRIVE')})
        bueno = libros.filtered(lambda lib: lib.file_id == 'a')
        malo = libros.filtered(lambda lib: lib.file_id == 'malo')
        self.assertEqual(bueno.estado, 'leido')
        self.assertFalse(bueno.check_ids.mapped('production_id'), "La orden es de otro producto")
        self.assertEqual(malo.estado, 'error')
        self.assertIn('libro roto', malo.motivo)
