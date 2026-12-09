# -*- coding: utf-8 -*-
"""57.205.0: el AMEF de proceso se arma desde la ruta, el plan de control y las NC del producto."""
from odoo.exceptions import UserError
from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestFmeaAuto(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        wc_tejido = cls.env['mrp.workcenter'].create({'name': 'TEJIDO AMEF'})
        cls.wc_rama = cls.env['mrp.workcenter'].create({'name': 'RAMA AMEF'})
        cls.crudo = cls.env['product.product'].create({'name': 'crudo amef', 'default_code': 'CRUDOAMEF',
                                                       'type': 'consu'})
        cls.acabado = cls.env['product.product'].create({'name': 'acabado amef', 'default_code': 'ACABAMEF',
                                                         'type': 'consu'})
        cls.tmpl = cls.acabado.product_tmpl_id
        cls.env['mrp.bom'].create({
            'product_tmpl_id': cls.crudo.product_tmpl_id.id, 'product_qty': 1.0,
            'operation_ids': [(0, 0, {'name': 'Tejer', 'workcenter_id': wc_tejido.id})]})
        bom = cls.env['mrp.bom'].create({
            'product_tmpl_id': cls.tmpl.id, 'product_qty': 1.0,
            'bom_line_ids': [(0, 0, {'product_id': cls.crudo.id, 'product_qty': 1.0})],
            'operation_ids': [(0, 0, {'name': 'Termofijar', 'workcenter_id': cls.wc_rama.id})]})
        cls.op_rama = bom.operation_ids
        cls.point = cls.env['quality.point'].create({
            'title': 'Medir ancho en rama', 'operation_id': cls.op_rama.id, 'sgi_characteristic': 'Ancho',
            'picking_type_ids': [(4, cls.env.ref('stock.picking_type_in').id)]})
        team = cls.env.ref('quimibond_sgi.sgi_quality_team_internal')
        cls.nc = cls.env['quality.alert'].create({
            'title': 'Devolución de cliente', 'team_id': team.id, 'product_tmpl_id': cls.tmpl.id,
            'sgi_deviation': 'Arrugas en el rollo\nDetalle'})

    def _fmea(self):
        return self.env['sgi.fmea'].create({'name': 'AMEF prueba', 'fmea_type': 'proceso',
                                            'product_tmpl_id': self.tmpl.id})

    def test_01_pasos_controles_y_nc(self):
        fmea = self._fmea()
        fmea.action_sgi_fmea_from_odoo()
        lines = fmea.line_ids
        steps = lines.mapped('step')
        self.assertTrue(steps[0].startswith('CRUDOAMEF · Tejer'), "La ruta va de la materia prima al terminado")
        tejer = lines.filtered(lambda l: 'Tejer' in l.step)
        self.assertFalse(tejer.failure_mode, "Sin punto de control: el equipo escribe el modo de falla")
        ancho = lines.filtered(lambda l: l.failure_mode == 'Ancho fuera de especificación')
        self.assertIn('Medir ancho en rama', ancho.current_controls)
        nc_line = lines.filtered(lambda l: l.nc_ids == self.nc)
        self.assertEqual(nc_line.failure_mode, 'Arrugas en el rollo')
        self.assertIn('1 NC', nc_line.occurrence_evidence)
        self.assertFalse(any(lines.mapped('severity') + lines.mapped('occurrence') + lines.mapped('detection')),
                         "Las calificaciones no se inventan")
        self.assertEqual(fmea.sgi_unrated_count, 2)

    def test_02_actualizar_no_duplica_ni_pisa(self):
        fmea = self._fmea()
        fmea.action_sgi_fmea_from_odoo()
        count = len(fmea.line_ids)
        ancho = fmea.line_ids.filtered(lambda l: l.failure_mode == 'Ancho fuera de especificación')
        ancho.write({'severity': '7', 'effect': 'Rechazo en corte'})
        fmea.action_sgi_fmea_from_odoo()
        self.assertEqual(len(fmea.line_ids), count)
        self.assertEqual(ancho.severity, '7')
        self.assertEqual(ancho.effect, 'Rechazo en corte')

    def test_03_nc_con_centro_va_a_su_operacion(self):
        self.nc.workcenter_id = self.wc_rama
        fmea = self._fmea()
        fmea.action_sgi_fmea_from_odoo()
        nc_line = fmea.line_ids.filtered(lambda l: l.nc_ids)
        self.assertIn('Termofijar', nc_line.step)

    def test_04_solo_borrador(self):
        fmea = self._fmea()
        fmea.state = 'vigente'
        with self.assertRaises(UserError):
            fmea.action_sgi_fmea_from_odoo()

    def test_05_el_ppap_arma_el_amef(self):
        partner = self.env['res.partner'].create({'name': 'CLIENTE AMEF', 'is_company': True})
        ppap = self.env['sgi.ppap'].create({'partner_id': partner.id, 'product_tmpl_id': self.tmpl.id})
        fmea = self.env['sgi.fmea'].search([('product_tmpl_id', '=', self.tmpl.id)])
        self.assertEqual(len(fmea), 1)
        self.assertEqual(fmea.state, 'borrador')
        el6 = ppap.element_ids.filtered(lambda e: e.template_id.sequence == 6)
        self.assertEqual(el6.fmea_id, fmea)
        self.assertEqual(el6.state, 'pendiente')
        self.assertIn('sin calificar', el6.source_note)
        ppap.action_sgi_fill()
        self.assertEqual(self.env['sgi.fmea'].search_count([('product_tmpl_id', '=', self.tmpl.id)]), 1,
                         "No se crea otro AMEF al actualizar")

    def test_06_devoluciones_sin_defecto_van_juntas(self):
        team = self.env.ref('quimibond_sgi.sgi_quality_team_internal')
        Alert = self.env['quality.alert']
        returns = Alert.create([{
            'title': 'Devolución de cliente: X', 'team_id': team.id, 'product_tmpl_id': self.tmpl.id,
            'sgi_deviation': 'Devolución de cliente validada (TL/IN-/%05d). Productos: x.' % i} for i in (1, 2)])
        fmea = self._fmea()
        fmea.action_sgi_fmea_from_odoo()
        line = fmea.line_ids.filtered(lambda l: l.nc_ids == returns)
        self.assertEqual(len(line), 1, "Un solo renglón para las devoluciones sin defecto")
        self.assertIn('sin defecto registrado', line.failure_mode)
