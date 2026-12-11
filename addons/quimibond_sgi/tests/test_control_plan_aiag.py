# -*- coding: utf-8 -*-
"""57.213.0: plan de control con las columnas y el formato impreso del manual AIAG."""
from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestControlPlanAiag(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.partner = cls.env['res.partner'].create({
            'name': 'CLIENTE PLAN AIAG', 'is_company': True, 'sgi_supplier_code': '454'})
        cls.team = cls.env['quality.alert.team'].create({'name': 'Calidad plan AIAG'})
        cls.plan = cls.env['sgi.control.plan'].create({'name': 'Plan AIAG', 'partner_id': cls.partner.id})
        cls.measure = cls.env.ref('quality_control.test_type_measure')
        cls.picking_type = cls.env.ref('stock.picking_type_in')

    def _point(self, **vals):
        return self.env['quality.point'].create(dict({
            'title': 'Ancho', 'sgi_characteristic': 'Ancho relajado', 'team_id': self.team.id,
            'test_type_id': self.measure.id, 'sgi_control_plan_id': self.plan.id,
            'picking_type_ids': [(4, self.picking_type.id)]}, **vals))

    def test_01_codigo_de_proveedor_del_cliente(self):
        self.assertEqual(self.plan.supplier_code, '454')
        self.plan.supplier_code = '999'
        self.assertEqual(self.plan.supplier_code, '999')

    def test_02_lo_capturado_manda(self):
        point = self._point(sgi_cp_operation_no='30', sgi_cp_operation='Inspección final',
                            sgi_cp_machine='Mesa de revisión', sgi_cp_spec='1.71 +0.03/-0.025 m',
                            sgi_cp_technique='Flexómetro', sgi_cp_sample_size='1 m',
                            sgi_cp_frequency='Rollo 1 y luego cada 2', sgi_cp_control_method='Libro de Inspección',
                            sgi_reaction_plan='Separar y avisar a Calidad', sgi_cp_reaction_owner='Inspector',
                            sgi_cp_char_type='proceso', sgi_criticality='f')
        row = point._sgi_cp_row()
        self.assertEqual(row['spec'], '1.71 +0.03/-0.025 m')
        self.assertEqual(row['process'], 'Ancho relajado')
        self.assertFalse(row['product'])
        self.assertEqual(row['special'], 'F')
        self.assertFalse(self.plan._sgi_cp_missing())

    def test_03_sin_capturar_sale_del_punto_y_avisa_lo_vacio(self):
        point = self._point(norm=1.71, norm_unit='m', tolerance_min=1.685, tolerance_max=1.74,
                            measure_frequency_type='all')
        row = point._sgi_cp_row()
        self.assertIn('1.685', row['spec'])
        self.assertEqual(row['sample'], '100 %')
        self.assertTrue(row['frequency'])
        self.assertEqual(row['product'], 'Ancho relajado')
        missing = self.plan._sgi_cp_missing()[point]
        self.assertIn("método de control", missing)
        self.assertIn("plan de reacción", missing)
        self.assertNotIn("especificación", missing)

    def test_04_formato_impreso(self):
        self._point(sgi_cp_operation_no='20', sgi_cp_operation='Rama', sgi_cp_control_method='Libro de Rama')
        self._point(title='Peso', sgi_characteristic='Peso', sgi_cp_operation_no='10', sgi_cp_operation='Tejido')
        self.assertEqual(self.plan._sgi_cp_points().mapped('sgi_cp_operation_no'), ['10', '20'])
        html = self.env['ir.actions.report']._render_qweb_html(
            'quimibond_sgi.report_control_plan_document', self.plan.ids)[0].decode()
        for text in ('PLAN DE CONTROL', 'Lanzamiento seguro', '454', 'Libro de Rama', 'Tejido',
                     'Método de control', 'Responsable de la reacción'):
            self.assertIn(text, html)
        self.assertLess(html.index('Tejido'), html.index('Libro de Rama'))

    def test_05_minimo_sin_maximo(self):
        point = self._point(norm=80, tolerance_min=70, tolerance_max=0)
        self.assertEqual(point._sgi_cp_row()['spec'], 'mín. 70.0')
