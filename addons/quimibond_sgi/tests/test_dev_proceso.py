# -*- coding: utf-8 -*-
"""57.160.0: el acabado en kg («I» al frente, DAT P-D02-01) en C1: se genera con los demás artículos, sigue el
estado del desarrollo sin habilitarse para venta y su orden se valida contra la ficha de acabado."""
from odoo.tests import TransactionCase, tagged

from ..models.sgi_dev_product_base import build_code, parse_code
from ..models.sgi_dev_product_proceso import proceso_code


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestDevProceso(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.Project = cls.env['project.project']
        cls.Clave = cls.env['ficha.tecnica.clave.codigo']
        cls.kg = cls.env.ref('uom.product_uom_kgm')
        cls.m = cls.env.ref('uom.product_uom_meter')
        cls.partner = cls.env['res.partner'].create({'name': 'Cliente acabado en kg', 'is_company': True})

    def _clave(self, kind, code):
        return self.Clave.search([('kind', '=', kind), ('code', '=', code)], limit=1)

    def _dev(self, **vals):
        return self.Project.create(dict({
            'name': 'k', 'sgi_is_ft': True, 'partner_id': self.partner.id, 'sgi_dev_product_name': 'Jersey',
            'sgi_dev_code_composicion_id': self._clave('composicion', 'W').id,
            'sgi_dev_code_dibujo_id': self._clave('dibujo', 'J').id,
            'sgi_dev_code_hilo_id': self._clave('hilo', 'Q').id,
            'sgi_dev_code_color_id': self._clave('color', 'NG').id,
            'sgi_dev_code_peso': 53, 'sgi_dev_code_galga': 18, 'sgi_dev_code_ancho': 160,
            'sgi_dev_code_ancho_crudo': 185}, **vals))

    def test_01_codigo(self):
        self.assertEqual(proceso_code('WJ053Q22JNT160'), 'IWJ053Q22JNT160')
        self.assertEqual(proceso_code('WJ053Q22JNG160AF'), 'IWJ053Q22JNG160AF')
        self.assertEqual(proceso_code('WJ044Q22HNT235'), '', "Solo del acabado (J)")
        self.assertEqual(proceso_code('CORTO'), '')
        parts = parse_code('IWJ053Q22JNT160')
        self.assertEqual((parts['role'], parts['op'], parts['color']), ('proceso', 'J', 'NT'))
        self.assertEqual(build_code(dict(parts, color='NG')), 'IWJ053Q22JNG160')
        self.assertIsNone(parse_code('IWJ044Q22INT235'), "Con la I al frente solo el acabado")

    def test_02_generar_por_claves(self):
        dev = self._dev()
        self.assertEqual(dev.sgi_dev_code_proceso_code, 'IWJ053Q21JNG160')
        dev.action_sgi_dev_generate_products()
        proceso = dev.sgi_dev_product_proceso_id
        self.assertEqual(proceso.default_code, 'IWJ053Q21JNG160')
        self.assertEqual((proceso.uom_id, proceso.sgi_dev_role, proceso.sgi_dev_project_id, proceso.sgi_dev_state),
                         (self.kg, 'proceso', dev, 'desarrollo'))
        self.assertFalse(proceso.sale_ok)
        self.assertTrue(any('IWJ053Q21JNG160' in (m.body or '') for m in dev.message_ids), "Queda en el chatter")
        dev.action_sgi_dev_generate_products()
        self.assertEqual(self.env['product.product'].search_count([('default_code', '=', 'IWJ053Q21JNG160')]), 1,
                         "Volver a generar no lo duplica")
        self.assertIn(proceso.product_tmpl_id, dev._sgi_dev_products())
        dev._sgi_dev_products()._sgi_dev_set_state('pilotaje')
        self.assertEqual(proceso.sgi_dev_state, 'pilotaje')
        self.assertFalse(proceso.sale_ok, "La venta en kg la habilita Ventas")
        self.assertTrue(dev.sgi_dev_product_id.sale_ok)

    def test_03_existente_se_liga(self):
        existing = self.env['product.product'].create({'name': 'En kg que ya existía', 'default_code': 'IWJ053Q21JNG160',
                                                       'uom_id': self.kg.id})
        dev = self._dev()
        dev.action_sgi_dev_generate_products()
        self.assertEqual(dev.sgi_dev_product_proceso_id, existing)
        self.assertFalse(existing.sgi_dev_state, "Lo que no nació del proyecto no cambia de estado")

    def test_04_desde_base_con_acabado_en_proceso(self):
        P = self.env['product.product']
        crudo = P.create({'name': 'Crudo base kg', 'default_code': 'WJ044Q22HNT185', 'type': 'consu',
                          'uom_id': self.kg.id})
        tenido = P.create({'name': 'Teñido base kg', 'default_code': 'WJ044Q22INT185', 'type': 'consu',
                           'uom_id': self.kg.id})
        proceso = P.create({'name': 'Acabado en kg base', 'default_code': 'IWJ053Q22JNT160', 'type': 'consu',
                            'uom_id': self.kg.id})
        acabado = P.create({'name': 'Acabado base m', 'default_code': 'WJ053Q22JNT160', 'type': 'consu',
                            'uom_id': self.m.id})
        Bom = self.env['mrp.bom']
        Bom.create({'product_tmpl_id': tenido.product_tmpl_id.id, 'product_qty': 1,
                    'bom_line_ids': [(0, 0, {'product_id': crudo.id, 'product_qty': 1.0})]})
        Bom.create({'product_tmpl_id': proceso.product_tmpl_id.id, 'product_qty': 1,
                    'bom_line_ids': [(0, 0, {'product_id': tenido.id, 'product_qty': 1.05})]})
        Bom.create({'product_tmpl_id': acabado.product_tmpl_id.id, 'product_qty': 1,
                    'bom_line_ids': [(0, 0, {'product_id': proceso.id, 'product_qty': 0.1})]})
        dev = self._dev(sgi_dev_analysis_result='nuevo', sgi_dev_base_product_id=acabado.id)
        self.assertEqual([lv['role'] for lv in dev._sgi_dev_base_chain()], ['crudo', 'tenido', 'proceso', 'acabado'])
        dev.action_sgi_dev_generate_products()
        new_t, new_k, new_a = dev.sgi_dev_product_tenido_id, dev.sgi_dev_product_proceso_id, dev.sgi_dev_product_id
        self.assertEqual((new_t.default_code, new_k.default_code, new_a.default_code),
                         ('WJ044Q22ING185', 'IWJ053Q22JNG160', 'WJ053Q22JNG160'))
        self.assertEqual(new_k.uom_id, self.kg)
        bom_k = Bom._bom_find(new_k)[new_k]
        self.assertEqual(bom_k.bom_line_ids.product_id, new_t, "El acabado en proceso consume el teñido nuevo")
        bom_a = Bom._bom_find(new_a)[new_a]
        self.assertEqual(bom_a.bom_line_ids.product_id, new_k, "Inspección consume el acabado en proceso nuevo")

    def test_05_validar_corrida_con_la_ficha_de_acabado(self):
        dev = self._dev()
        dev.action_sgi_dev_generate_products()
        proceso, acabado = dev.sgi_dev_product_proceso_id, dev.sgi_dev_product_id
        tejido = self.env['ficha.tecnica.tejido'].create({'articulo': dev.sgi_dev_product_crudo_id.default_code,
                                                         'product_proceso_id': dev.sgi_dev_product_crudo_id.id})
        ficha = self.env['ficha.tecnica.acabado'].create({'articulo': acabado.default_code, 'tejido_id': tejido.id,
                                                         'product_acabado_id': acabado.id})
        self.assertEqual(ficha.product_proceso_id, proceso, "La ficha liga sola el acabado en proceso")
        self.assertEqual(dev._sgi_dev_find_sheet('acabado', proceso), ficha)
        mo = self.env['mrp.production'].new({'product_id': proceso.id, 'sgi_dev_project_id': dev.id})
        self.assertEqual(mo._sgi_dev_run_sheet(), ('acabado', ficha))
        self.assertIn('no está validada', mo._sgi_dev_run_sheet_problems()[0])

    def test_06_caracteristicas_a_la_ficha_al_liberar(self):
        """57.192.0: la tabla de características pasa a la ficha de acabado sin pisar lo que ya tiene."""
        dev = self._dev()
        dev.action_sgi_dev_generate_products()
        acabado = dev.sgi_dev_product_id
        Catalog = self.env['ficha.tecnica.caracteristica']
        masa, ancho = Catalog._by_code('masa'), Catalog._by_code('ancho')
        Line = self.env['sgi.dev.characteristic']
        for car, nominal in ((masa, 53.0), (ancho, 1.6)):
            line = dev.sgi_dev_line_ids.filtered(lambda l, c=car: l.caracteristica_id == c and l.direction == 'na'
                                                 and l.position == 'na')[:1]
            vals = {'spec_nominal': nominal, 'spec_tol_minus': 2.0, 'spec_tol_plus': 2.0, 'spec_tol_pct': True}
            if line:
                line.write(vals)
            else:
                Line.create(dict(vals, project_id=dev.id, caracteristica_id=car.id))
        with self.assertRaises(Exception, msg="Sin ficha de acabado, el botón lo dice"):
            dev.action_sgi_dev_specs_to_sheet()
        tejido = self.env['ficha.tecnica.tejido'].create({'articulo': dev.sgi_dev_product_crudo_id.default_code,
                                                         'product_proceso_id': dev.sgi_dev_product_crudo_id.id})
        ficha = self.env['ficha.tecnica.acabado'].create({'articulo': acabado.default_code, 'tejido_id': tejido.id,
                                                         'product_acabado_id': acabado.id})
        self.env['ficha.tecnica.spec'].create({'acabado_id': ficha.id, 'caracteristica_id': ancho.id,
                                               'spec_nominal': 1.55})
        # Las reglas de cotizar y de la aprobación del cliente se prueban aparte: el proyecto llega a
        # pilotaje por migración y se libera normal (la liberación es lo que se prueba aquí).
        dev.with_context(sgi_dev_migration=True).write(
            {'stage_id': self.env.ref('quimibond_sgi.sgi_dev_stage_pilotaje').id})
        dev.write({'stage_id': self.env.ref('quimibond_sgi.sgi_dev_stage_liberado').id})
        spec = ficha.spec_line_ids
        self.assertEqual(len(spec.filtered(lambda s: s.caracteristica_id == masa)), 1, "La masa pasó a la ficha")
        self.assertEqual(spec.filtered(lambda s: s.caracteristica_id == masa).spec_nominal, 53.0)
        self.assertEqual(spec.filtered(lambda s: s.caracteristica_id == ancho).spec_nominal, 1.55,
                         "Lo que la ficha ya tenía no se pisa")
        n = len(spec)
        dev.action_sgi_dev_specs_to_sheet()
        self.assertEqual(len(ficha.spec_line_ids), n, "Volver a pasar no duplica")
        self.assertIn('ya tenía todas', dev.message_ids[:1].body)
