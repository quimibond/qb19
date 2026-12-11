# -*- coding: utf-8 -*-
"""57.214.0: AMEF con columnas AIAG-VDA y Prioridad de Acción desde la tabla que llena Calidad."""
from odoo.exceptions import UserError, ValidationError
from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestFmeaAiagVda(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.Rule = cls.env['sgi.fmea.ap.rule']
        cls.Rule.search([]).unlink()
        cls.fmea = cls.env['sgi.fmea'].create({'name': 'AMEF AIAG-VDA prueba'})
        cls.line = cls.env['sgi.fmea.line'].create({
            'fmea_id': cls.fmea.id, 'step': 'Rama', 'work_element_type': 'maquina', 'work_element': 'Rama 2',
            'failure_mode': 'Ancho fuera', 'effect': 'Rechazo del cliente', 'cause': 'Ancho de rama mal puesto',
            'prevention_controls': 'Hoja de ajuste de la rama', 'detection_controls': 'Medición en Inspección',
            'severity': '9', 'occurrence': '2', 'detection': '3'})

    def test_01_sin_tabla_no_hay_prioridad(self):
        self.assertFalse(self.line.action_priority)
        self.assertEqual(self.fmea.ap_high_count, 0)

    def test_02_la_tabla_calcula_y_recalcula(self):
        rule = self.Rule.create({'severity_min': 9, 'severity_max': 10, 'action_priority': 'H',
                                 'source': 'prueba'})
        self.assertEqual(self.line.action_priority, 'H')
        self.assertEqual(self.fmea.ap_high_count, 1)
        rule.action_priority = 'M'
        self.assertEqual(self.line.action_priority, 'M')
        rule.unlink()
        self.assertFalse(self.line.action_priority)

    def test_03_gana_el_primer_renglon(self):
        self.Rule.create({'sequence': 1, 'severity_min': 9, 'severity_max': 10, 'detection_min': 1,
                          'detection_max': 3, 'action_priority': 'M'})
        self.Rule.create({'sequence': 2, 'severity_min': 9, 'severity_max': 10, 'action_priority': 'H'})
        self.assertEqual(self.line.action_priority, 'M')

    def test_04_rangos_validos(self):
        with self.assertRaises(ValidationError):
            self.Rule.create({'severity_min': 8, 'severity_max': 3, 'action_priority': 'L'})

    def test_05_ap_alta_pide_accion_o_justificacion(self):
        self.Rule.create({'severity_min': 9, 'severity_max': 10, 'action_priority': 'H'})
        with self.assertRaises(UserError):
            self.fmea.action_set_vigente()
        self.line.post_note = 'Los controles actuales bastan: Inspección mide el 100 % de los rollos.'
        self.fmea.action_set_vigente()
        self.assertEqual(self.fmea.state, 'vigente')

    def test_06_formato_impreso(self):
        self.line.current_controls = 'Control viejo'
        html = self.env['ir.actions.report']._render_qweb_html(
            'quimibond_sgi.report_fmea_document', self.fmea.ids)[0].decode()
        for text in ('AIAG-VDA', 'Controles de prevención (PC)', 'Hoja de ajuste de la rama',
                     'Medición en Inspección', 'Rama 2', 'Máquina'):
            self.assertIn(text, html)
        self.assertNotIn('Control viejo', html)
