# -*- coding: utf-8 -*-
"""57.204.0: el PPAP se llena desde Odoo, emite su PSW y arma su paquete (57.206.0: piloto TQ-1)."""
from odoo import fields
from odoo.exceptions import UserError
from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestPpapAuto(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        m = cls.env.ref('uom.product_uom_meter')
        cls.partner = cls.env['res.partner'].create({'name': 'CLIENTE PPAP AUTO', 'is_company': True})
        cls.tela = cls.env['product.product'].create({
            'name': 'tela ppap', 'default_code': 'WJ150Q28PPAP', 'type': 'consu', 'uom_id': m.id,
            'weight': 0.25})
        cls.tmpl = cls.tela.product_tmpl_id
        Car = cls.env['ficha.tecnica.caracteristica']
        cls.car_masa = Car.search([('code', '=', 'masa')], limit=1)
        cls.car_text = Car.create({'code': 'tacto_ppap', 'name': 'Tacto', 'kind': 'text'})

    def _ppap(self, **vals):
        return self.env['sgi.ppap'].create(dict({'partner_id': self.partner.id,
                                                 'product_tmpl_id': self.tmpl.id}, **vals))

    def _el(self, ppap, seq):
        return ppap.element_ids.filtered(lambda e: e.template_id.sequence == seq)

    def _dev(self):
        dev = self.env['project.project'].with_context(sgi_dev_no_autoload=True).create({
            'name': 'dev ppap', 'sgi_is_ft': True, 'partner_id': self.partner.id,
            'sgi_dev_product_name': 'Jersey ppap', 'sgi_dev_product_id': self.tela.id})
        Line = self.env['sgi.dev.characteristic']
        Line.create({'project_id': dev.id, 'caracteristica_id': self.car_masa.id, 'spec_nominal': 150.0,
                     'spec_tol_minus': 5.0, 'spec_tol_plus': 5.0, 'spec_tol_pct': True,
                     'run_1': 151.0, 'run_2': 149.0, 'run_3': 150.0})
        Line.create({'project_id': dev.id, 'caracteristica_id': self.car_text.id, 'spec_text': 'Suave',
                     'run_text': 'Suave'})
        return dev

    def test_01_sin_evidencia_queda_pendiente_con_nota(self):
        ppap = self._ppap()
        self.assertTrue(ppap.sgi_filled_at, "Se llena al crearse")
        self.assertEqual(self._el(ppap, 2).state, 'na', "Producto nuevo: sin cambios de ingeniería")
        for seq in (1, 5, 7, 9, 12, 18):
            el = self._el(ppap, seq)
            self.assertEqual(el.state, 'pendiente')
            self.assertTrue(el.source_note, "Cada elemento dice qué falta (%d)" % seq)
        self.assertAlmostEqual(ppap.part_weight, 0.25, msg="Peso del producto en Odoo")

    def test_02_ruta_de_la_lista_de_materiales(self):
        wc = self.env['mrp.workcenter'].create({'name': 'RAMA PPAP'})
        bom = self.env['mrp.bom'].create({'product_tmpl_id': self.tmpl.id, 'product_qty': 1.0,
                                          'operation_ids': [(0, 0, {'name': 'Termofijado', 'workcenter_id': wc.id})]})
        ppap = self._ppap()
        el = self._el(ppap, 5)
        self.assertEqual(el.state, 'listo')
        self.assertEqual(el.source_ref, bom)
        self.assertIn('1 operación', el.source_note)

    def test_02b_ruta_completa_del_crudo_al_terminado(self):
        """57.205.1: el diagrama de flujo ve la misma ruta que el AMEF, crudo incluido."""
        wc = self.env['mrp.workcenter'].create({'name': 'CIRCULAR PPAP'})
        crudo = self.env['product.product'].create({'name': 'crudo ppap', 'default_code': 'NN053PPAP',
                                                    'type': 'consu'})
        self.env['mrp.bom'].create({'product_tmpl_id': crudo.product_tmpl_id.id, 'product_qty': 1.0,
                                    'operation_ids': [(0, 0, {'name': 'Tejido', 'workcenter_id': wc.id})]})
        bom = self.env['mrp.bom'].create({'product_tmpl_id': self.tmpl.id, 'product_qty': 1.0,
                                          'bom_line_ids': [(0, 0, {'product_id': crudo.id, 'product_qty': 1.0})]})
        el = self._el(self._ppap(), 5)
        self.assertEqual(el.state, 'pendiente', "El terminado sin operaciones deja la ruta incompleta")
        self.assertIn('Ruta incompleta', el.source_note)
        self.assertIn('NN053PPAP', el.source_note)
        bom.write({'operation_ids': [(0, 0, {'name': 'Termofijado', 'workcenter_id': wc.id})]})
        el = self._el(self._ppap(), 5)
        self.assertEqual(el.state, 'listo')
        self.assertIn('2 operación', el.source_note)

    def test_03_resultados_del_desarrollo(self):
        dev = self._dev()
        ppap = self._ppap()
        self.assertEqual(ppap.project_id, dev, "Encuentra el desarrollo por el artículo")
        self.assertIn('rev.', ppap.design_revision)
        dim, mat = self._el(ppap, 9), self._el(ppap, 10)
        self.assertEqual(dim.state, 'listo', "Masa es dimensional y cumple")
        self.assertEqual(dim.source_ref, dev)
        self.assertEqual(mat.state, 'listo', "Tacto va a material y desempeño")
        data = ppap._sgi_package_data()
        self.assertEqual(len(data['dimensional']), 1)
        self.assertEqual(len(data['material']), 1)

    def test_04_no_rebaja_lo_que_se_puso_a_mano(self):
        ppap = self._ppap()
        el = self._el(ppap, 1)
        el.state = 'aprobado'
        ppap.action_sgi_fill()
        self.assertEqual(el.state, 'aprobado')

    def test_05_aprobacion_del_cliente(self):
        dev = self._dev()
        dev.write({'sgi_dev_customer_approval_date': fields.Date.today(),
                   'sgi_dev_customer_approval_medium': 'correo'})
        ppap = self._ppap()
        el = self._el(ppap, 3)
        self.assertEqual(el.state, 'listo')
        self.assertIn('Correo', el.source_note)

    def test_06_psw_exige_elementos_y_emite(self):
        ppap = self._ppap()
        with self.assertRaises(UserError):
            ppap.action_sgi_issue_psw()
        (ppap.element_ids - self._el(ppap, 18)).filtered(lambda e: e.state == 'pendiente').write({'state': 'listo'})
        ppap.action_sgi_issue_psw()
        self.assertTrue(ppap.psw_attachment_id)
        self.assertEqual(ppap.psw_signed_by_id, self.env.user)
        self.assertEqual(self._el(ppap, 18).state, 'listo')
        ppap.action_sgi_build_package()
        self.assertTrue(self.env['ir.attachment'].search_count([
            ('res_model', '=', 'sgi.ppap'), ('res_id', '=', ppap.id), ('name', 'like', 'Paquete PPAP')]))
        ppap.action_mark_enviado()
        self.assertEqual(ppap.state, 'enviado')

    def test_07_psw_con_resultado_pendiente_pide_explicacion(self):
        ppap = self._ppap(level='1')  # nivel 1: solo se presentan AAR (13) y PSW (18)
        self._el(ppap, 13).state = 'listo'
        self.assertFalse(ppap._sgi_psw_meets(), "Dimensionales retenidos y pendientes: no se declara que cumple")
        with self.assertRaises(UserError):
            ppap.action_sgi_issue_psw()
        ppap.psw_explanation = "Dimensionales en proceso con el cliente."
        ppap.action_sgi_issue_psw()
        self.assertTrue(ppap.psw_attachment_id)

    def test_08_al_liberar_crea_el_ppap_si_el_cliente_lo_exige(self):
        dev = self._dev()
        dev._sgi_create_release_ppap()
        self.assertFalse(dev.sgi_ppap_ids, "El cliente no exige PPAP")
        self.partner.sgi_requires_ppap = True
        self.partner.sgi_ppap_level = '2'
        dev._sgi_create_release_ppap()
        self.assertEqual(len(dev.sgi_ppap_ids), 1)
        self.assertEqual(dev.sgi_ppap_ids.level, '2')
        self.assertEqual(dev.sgi_ppap_ids.reason, 'nuevo_producto')
        dev._sgi_create_release_ppap()
        self.assertEqual(len(dev.sgi_ppap_ids), 1, "No se repite")

    # 57.206.0: piloto TQ-1 (revalidación anual) contra el PPAP real hecho a mano.
    def test_09_revalidacion_explica_2_y_3(self):
        ppap = self._ppap(reason='recertificacion')
        self.assertIn('Revalidación', self._el(ppap, 2).source_note)
        self.assertIn('Revalidación', self._el(ppap, 3).source_note)
        self.assertEqual(self._el(ppap, 3).state, 'pendiente', "No se marca N/A solo: lo decide Calidad")

    def test_10_anexos_del_17_y_lo_que_pide_el_cliente(self):
        self.partner.sgi_ppap_csr = "Hoja de empaque, MSDS y certificado ISO 9001"
        ppap = self._ppap()
        el = self._el(ppap, 17)
        self.assertEqual(el.state, 'pendiente')
        self.assertIn('MSDS', el.source_note)
        att = self.env['ir.attachment'].create({'name': 'MSDS.pdf', 'raw': b'%PDF-1.4 prueba',
                                                'mimetype': 'application/pdf'})
        el.attachment_ids = att
        ppap.action_sgi_fill()
        self.assertEqual(el.state, 'listo')
        self.assertIn('MSDS.pdf', el.source_note)

    def test_11_proveedor_del_cliente_al_psw(self):
        self.partner.sgi_supplier_code = '454'
        self.assertEqual(self._ppap().psw_supplier_code, '454')

    def test_12_preparaciones_no_son_ruta_faltante(self):
        wc = self.env['mrp.workcenter'].create({'name': 'CIRCULAR PPAP 2'})
        cocina = self.env['product.category'].create({'name': 'Cocina'})
        formula = self.env['product.product'].create({'name': 'formula ppap', 'type': 'consu', 'categ_id': cocina.id})
        quimico = self.env['product.product'].create({'name': 'quimico ppap', 'type': 'consu'})
        self.env['mrp.bom'].create({'product_tmpl_id': formula.product_tmpl_id.id, 'product_qty': 1.0,
                                    'bom_line_ids': [(0, 0, {'product_id': quimico.id, 'product_qty': 1.0})]})
        self.env['mrp.bom'].create({'product_tmpl_id': self.tmpl.id, 'product_qty': 1.0,
                                    'bom_line_ids': [(0, 0, {'product_id': formula.id, 'product_qty': 1.0})],
                                    'operation_ids': [(0, 0, {'name': 'Teñido', 'workcenter_id': wc.id})]})
        el = self._el(self._ppap(), 5)
        self.assertEqual(el.state, 'listo', el.source_note)

    def test_13_resultados_de_produccion_en_la_revalidacion(self):
        team = self.env['quality.alert.team'].create({'name': 'Calidad PPAP'})
        point = self.env['quality.point'].create({
            'title': 'Masa por unidad de área', 'sgi_characteristic': 'Masa', 'team_id': team.id,
            'test_type_id': self.env.ref('quality_control.test_type_measure').id,
            'product_ids': [(4, self.tela.id)], 'tolerance_min': 140.0, 'tolerance_max': 160.0,
            'picking_type_ids': [(4, self.env.ref('stock.picking_type_in').id)]})
        Check = self.env['quality.check']
        for i in range(30):
            Check.create({'point_id': point.id, 'team_id': team.id, 'product_id': self.tela.id,
                          'measure': 149.0 + (i % 3), 'quality_state': 'pass', 'control_date': fields.Datetime.now()})
        ppap = self._ppap(reason='recertificacion')
        el9 = self._el(ppap, 9)
        self.assertEqual(el9.state, 'listo', el9.source_note)
        self.assertIn('30 mediciones', el9.source_note)
        el11 = self._el(ppap, 11)
        self.assertIn('Cpk', el11.source_note)
        stats = ppap._sgi_production_stats()
        self.assertTrue(stats[0]['dimensional'])
        self.assertGreater(stats[0]['cpk'], 1.33)
        self.assertGreater(stats[0]['ppk'], 1.33)
        self.assertIn('Ppk', el11.source_note)
        ppap.action_sgi_build_package()

    def test_15_no_conforme_del_desarrollo_no_se_tapa_con_produccion(self):
        """57.213.0: la corrida del desarrollo salió fuera de especificación; las mediciones de producción
        dentro de tolerancia no dejan «Listo» el elemento 9 (sí en una revalidación)."""
        dev = self._dev()
        dev.sgi_dev_line_ids.filtered(lambda l: l.caracteristica_id == self.car_masa).write(
            {'run_1': 175.0, 'run_2': 176.0, 'run_3': 174.0})
        masa = dev.sgi_dev_line_ids.filtered(lambda l: l.caracteristica_id == self.car_masa)
        self.assertEqual(masa.run_result, 'no_conforme')
        team = self.env['quality.alert.team'].create({'name': 'Calidad PPAP 15'})
        point = self.env['quality.point'].create({
            'title': 'Masa por unidad de área', 'sgi_characteristic': 'Masa', 'team_id': team.id,
            'test_type_id': self.env.ref('quality_control.test_type_measure').id,
            'product_ids': [(4, self.tela.id)], 'tolerance_min': 140.0, 'tolerance_max': 160.0,
            'picking_type_ids': [(4, self.env.ref('stock.picking_type_in').id)]})
        for i in range(5):
            self.env['quality.check'].create({'point_id': point.id, 'team_id': team.id, 'product_id': self.tela.id,
                                              'measure': 149.0 + (i % 3), 'quality_state': 'pass', 'control_date': fields.Datetime.now()})
        nuevo = self._ppap()
        el9 = self._el(nuevo, 9)
        self.assertEqual(el9.state, 'pendiente', el9.source_note)
        self.assertIn('no conformes', el9.source_note)
        reval = self._ppap(reason='recertificacion')
        self.assertEqual(self._el(reval, 9).state, 'listo', "La revalidación se dictamina con producción")

    def test_14_precision_de_calidad_a_cuatro_decimales(self):
        self.env['sgi.ppap']._sgi_quality_precision()
        self.assertGreaterEqual(self.env.ref('quality.decimal_quality').digits, 4)
