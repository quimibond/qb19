# -*- coding: utf-8 -*-
from odoo import Command
from odoo.exceptions import UserError, ValidationError
from odoo.tests import tagged
from odoo.tests.common import TransactionCase
from odoo.tools import mute_logger


@tagged('post_install', '-at_install', 'quimibond_hojas_calidad')
class TestHojasCalidad(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        kg = cls.env.ref('uom.product_uom_kgm')
        metro = cls.env.ref('uom.product_uom_meter')
        P = cls.env['product.product']
        vals = {'type': 'consu', 'is_storable': True, 'tracking': 'lot'}
        cls.prod_kg = P.create(dict(vals, name='IWJ038Q22JNT160', default_code='IWJ038Q22JNT160', uom_id=kg.id))
        cls.prod_m = P.create(dict(vals, name='WJ038Q22JNT160', default_code='WJ038Q22JNT160', uom_id=metro.id))
        cls.prod_otro = P.create(dict(vals, name='OTRO', default_code='IXX999', uom_id=kg.id))
        Doc = cls.env['documents.document']
        cls.blanco_rama = Doc.create({'name': 'Rama WJ038 blanco', 'handler': 'spreadsheet', 'type': 'binary'})
        cls.blanco_insp = Doc.create({'name': 'Inspeccion WJ038 blanco', 'handler': 'spreadsheet', 'type': 'binary'})
        Pl = cls.env['mrp.hoja.calidad.plantilla']
        cls.pl_rama = Pl.create({'articulo': 'wj038q22jnt160', 'tipo': 'rama', 'plantilla_id': cls.blanco_rama.id})
        cls.pl_insp = Pl.create({'articulo': 'WJ038Q22JNT160', 'tipo': 'inspeccion',
                                 'plantilla_id': cls.blanco_insp.id})
        centro = cls.env['mrp.workcenter'].create({'name': 'RAMA HC', 'code': 'RHC'})
        centro_e = cls.env['mrp.workcenter'].create({'name': 'EMPAQUE HC', 'code': 'EHC'})
        bom = cls.env['mrp.bom'].create({
            'product_tmpl_id': cls.prod_kg.product_tmpl_id.id, 'product_qty': 1, 'product_uom_id': kg.id})
        cls.orden_kg = cls.env['mrp.production'].create({'product_id': cls.prod_kg.id, 'product_qty': 10, 'bom_id': bom.id})
        bom_m = cls.env['mrp.bom'].create({
            'product_tmpl_id': cls.prod_m.product_tmpl_id.id, 'product_qty': 1, 'product_uom_id': metro.id,
            'bom_line_ids': [Command.create({'product_id': cls.prod_kg.id, 'product_qty': 0.0635})]})
        cls.orden_m = cls.env['mrp.production'].create({'product_id': cls.prod_m.id, 'product_qty': 10, 'bom_id': bom_m.id})
        cls.wo_rama = cls.env['mrp.workorder'].create({
            'name': 'RAMA', 'production_id': cls.orden_kg.id, 'workcenter_id': centro.id})
        cls.wo_clas = cls.env['mrp.workorder'].create({
            'name': 'CLASIFICACION', 'production_id': cls.orden_m.id, 'workcenter_id': centro_e.id})

    def _rama(self, orden=None, user=None):
        orden = orden or self.orden_kg
        Wiz = self.env['mrp.hoja.rama.wizard']
        if user:
            Wiz = Wiz.with_user(user)
        return Wiz.create({'production_id': orden.id}).action_abrir()

    def test_01_articulo_se_normaliza_y_es_unico(self):
        self.assertEqual(self.pl_rama.articulo, 'WJ038Q22JNT160')
        with self.assertRaises(ValidationError):
            self.env['mrp.hoja.calidad.plantilla'].create(
                {'articulo': 'WJ038Q22JNT160', 'tipo': 'rama', 'plantilla_id': self.blanco_rama.id})

    @mute_logger('odoo.addons.documents.models.documents_document')
    def test_02_registro_rama_crea_libro_desde_plantilla(self):
        self.wo_rama.state = 'progress'
        accion = self._rama()
        self.assertEqual(accion['tag'], 'action_open_spreadsheet')
        libro = self.env['mrp.hoja.calidad'].search([('articulo', '=', 'WJ038Q22JNT160'), ('tipo', '=', 'rama')])
        self.assertEqual(len(libro), 1)
        self.assertEqual(libro.numero, 1)
        self.assertEqual(accion['params']['spreadsheet_id'], libro.documento_id.id)
        self.assertNotEqual(libro.documento_id, self.blanco_rama)
        self.assertEqual(libro.documento_id.access_internal, 'edit')

    @mute_logger('odoo.addons.documents.models.documents_document')
    def test_03_segundo_clic_abre_el_mismo_libro(self):
        self.wo_rama.state = 'progress'
        a = self._rama()
        b = self._rama()
        self.assertEqual(a['params']['spreadsheet_id'], b['params']['spreadsheet_id'])
        self.assertEqual(self.env['mrp.hoja.calidad'].search_count([('tipo', '=', 'rama')]), 1)

    @mute_logger('odoo.addons.documents.models.documents_document')
    def test_04_revision_usa_el_libro_de_inspeccion(self):
        wiz = self.env['mrp.hoja.revision.wizard'].create({'production_id': self.orden_m.id})
        accion = wiz.action_abrir()
        libro = self.env['mrp.hoja.calidad'].search([('tipo', '=', 'inspeccion')])
        self.assertEqual(accion['params']['spreadsheet_id'], libro.documento_id.id)
        self.assertEqual(self.env['mrp.hoja.calidad'].search_count([('tipo', '=', 'rama')]), 0)

    def test_05_sin_plantilla_avisa(self):
        orden = self.env['mrp.production'].create({
            'product_id': self.prod_otro.id, 'product_qty': 1,
            'bom_id': self.env['mrp.bom'].create({
                'product_tmpl_id': self.prod_otro.product_tmpl_id.id, 'product_qty': 1,
                'product_uom_id': self.prod_otro.uom_id.id}).id})
        self.env['mrp.workorder'].create({'name': 'RAMA', 'production_id': orden.id, 'state': 'progress',
                                          'workcenter_id': self.wo_rama.workcenter_id.id})
        with self.assertRaisesRegex(UserError, 'No hay plantilla'):
            self._rama(orden)

    def test_06_rama_solo_con_la_operacion_en_proceso_o_terminada(self):
        # Rama sin iniciar: la orden ni se ofrece ni se puede abrir
        self.assertNotIn(self.wo_rama.state, ('progress', 'done'))
        wiz = self.env['mrp.hoja.rama.wizard'].create({'production_id': self.orden_kg.id})
        self.assertNotIn(self.orden_kg, wiz.production_domain_ids)
        with self.assertRaisesRegex(UserError, 'aún no inicia'):
            wiz.action_abrir()
        for estado in ('progress', 'done'):
            self.wo_rama.state = estado
            wiz = self.env['mrp.hoja.rama.wizard'].create({'production_id': self.orden_kg.id})
            self.assertIn(self.orden_kg, wiz.production_domain_ids)
        # una orden de metros no es de Rama
        self.assertNotIn(self.orden_m, wiz.production_domain_ids)
        # orden cerrada o cancelada: ya no
        self.orden_kg.state = 'cancel'
        wiz = self.env['mrp.hoja.rama.wizard'].create({'production_id': self.orden_kg.id})
        self.assertNotIn(self.orden_kg, wiz.production_domain_ids)

    @mute_logger('odoo.addons.documents.models.documents_document')
    def test_07_cerrar_y_abrir_nuevo(self):
        self.wo_rama.state = 'progress'
        self._rama()
        viejo = self.env['mrp.hoja.calidad'].search([('tipo', '=', 'rama')])
        accion = viejo.with_user(self.env.ref('base.user_admin')).action_cerrar_y_abrir_nuevo()
        self.assertFalse(viejo.active)
        self.assertTrue(viejo.fecha_cierre)
        nuevo = self.env['mrp.hoja.calidad'].search([('tipo', '=', 'rama')])
        self.assertEqual(nuevo.numero, 2)
        self.assertNotEqual(nuevo, viejo)
        self.assertEqual(accion['params']['spreadsheet_id'], nuevo.documento_id.id)
        # el siguiente registro de Rama abre el nuevo
        self.assertEqual(self._rama()['params']['spreadsheet_id'], nuevo.documento_id.id)
        with self.assertRaises(UserError):
            viejo.action_cerrar_y_abrir_nuevo()

    def test_08_usuario_de_calidad_abre_rama_y_revision(self):
        user = self.env['res.users'].create({
            'name': 'Laboratorista HC', 'login': 'lab_hc', 'group_ids': [Command.set([
                self.env.ref('base.group_user').id, self.env.ref('quality.group_quality_user').id])]})
        self.wo_rama.state = 'progress'
        self.assertEqual(self._rama(user=user)['tag'], 'action_open_spreadsheet')
        wiz = self.env['mrp.hoja.revision.wizard'].with_user(user).create({'production_id': self.orden_m.id})
        self.assertIn(self.orden_m, wiz.production_domain_ids)
        self.assertEqual(wiz.producto_id, self.prod_m)
        self.assertEqual(wiz.action_abrir()['tag'], 'action_open_spreadsheet')

    def test_09_articulo_desde_el_producto_del_catalogo(self):
        for prod in (self.prod_m, self.prod_kg):
            pl = self.env['mrp.hoja.calidad.plantilla'].new({'producto_id': prod.id, 'tipo': 'rama'})
            pl._compute_articulo()
            self.assertEqual(pl.articulo, 'WJ038Q22JNT160')
        nueva = self.env['mrp.hoja.calidad.plantilla'].create({
            'producto_id': self.prod_otro.id, 'tipo': 'rama', 'plantilla_id': self.blanco_rama.id})
        self.assertEqual(nueva.articulo, 'XX999')

    def test_10_revision_mientras_la_orden_en_metros_siga_abierta(self):
        wiz = self.env['mrp.hoja.revision.wizard'].create({'production_id': self.orden_m.id})
        self.assertIn(self.orden_m, wiz.production_domain_ids)
        self.assertNotIn(self.orden_kg, wiz.production_domain_ids)
        # 3.2.0: liberada (aun parcial) sigue en la lista mientras no se cierre la orden en metros
        self.orden_m.liberada_lab = True
        wiz = self.env['mrp.hoja.revision.wizard'].create({'production_id': self.orden_m.id})
        self.assertIn(self.orden_m, wiz.production_domain_ids)
        # cerrada: ya no
        self.orden_m.state = 'done'
        wiz = self.env['mrp.hoja.revision.wizard'].create({'production_id': self.orden_m.id})
        self.assertNotIn(self.orden_m, wiz.production_domain_ids)
        with self.assertRaisesRegex(UserError, 'ya no está abierta'):
            wiz.action_abrir()

    @mute_logger('odoo.addons.documents.models.documents_document')
    def test_12_listas_de_ordenes_abren_el_libro(self):
        """3.2.0: Registro Rama y Revisión muestran la lista de órdenes abiertas; el botón de la fila abre el libro."""
        self.wo_rama.state = 'progress'
        accion = self.env['mrp.production'].action_lista_registro_rama()
        self.assertEqual(accion['res_model'], 'mrp.production')
        self.assertIn(self.orden_kg.id, accion['domain'][0][2])
        accion = self.env['mrp.production'].action_lista_revision_tela()
        self.assertIn(self.orden_m.id, accion['domain'][0][2])
        self.assertNotIn(self.orden_kg.id, accion['domain'][0][2])
        self.assertEqual(self.orden_m.action_abrir_libro_revision()['tag'], 'action_open_spreadsheet')
        self.orden_m.state = 'done'
        with self.assertRaisesRegex(UserError, 'ya no está en la lista'):
            self.orden_m.action_abrir_libro_revision()

    def test_13_rama_se_oculta_al_cerrar_la_orden_en_metros(self):
        """3.2.0: la orden en kg sigue en Registro Rama aunque ya cerró, mientras su orden en metros esté abierta."""
        self.wo_rama.state = 'done'
        self.orden_kg.state = 'done'
        self.assertEqual(self.orden_kg.sudo()._hoja_orden_m_abierta(), False, 'Sin orden en metros ligada, cerrada = fuera')
        self.assertNotIn(self.orden_kg, self.env['mrp.production'].sudo()._ordenes_rama())

    def test_14_las_listas_de_calidad_no_sustituyen_la_lista_general_de_ordenes(self):
        """3.2.2: con prioridad por defecto, Odoo tomaba la lista de Calidad como lista general de Órdenes de fabricación
        (la fila abría el libro en vez de la orden). Deben tener prioridad alta y solo usarse por id."""
        vistas = self.env.ref('quimibond_hojas_calidad.mrp_production_hoja_rama_list') | \
            self.env.ref('quimibond_hojas_calidad.mrp_production_hoja_revision_list')
        self.assertTrue(all(v.priority > 16 for v in vistas))
        por_omision = self.env['mrp.production'].get_view(view_type='list')
        self.assertNotIn(por_omision['id'], vistas.ids)

    def test_11_menus_de_calidad(self):
        for xmlid in ('menu_registro_rama', 'menu_revision_tela_acabada', 'menu_ordenes_liberacion',
                      'menu_liberaciones_realizadas'):
            self.assertTrue(self.env.ref('quimibond_hojas_calidad.' + xmlid))
        # 3.2.5: «Liberar para Empaque» ya no es menú: se libera con el botón LIBERAR de «Órdenes en liberación».
        self.assertFalse(self.env['ir.model.data'].search_count([
            ('module', '=', 'quimibond_hojas_calidad'),
            ('name', '=', 'menu_liberar_empaque'),
        ]))
