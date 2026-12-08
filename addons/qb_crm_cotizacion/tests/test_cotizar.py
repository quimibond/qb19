# -*- coding: utf-8 -*-
from odoo.exceptions import UserError
from odoo.tests import Form, TransactionCase, tagged


@tagged('post_install', '-at_install')
class TestCotizarDesdeCrm(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.cliente = cls.env['res.partner'].create({'name': 'Cliente CRM prueba', 'is_company': True})
        cls.producto = cls.env['product.product'].create({'name': 'Tela de línea prueba', 'sale_ok': True})
        cls.lead = cls.env['crm.lead'].create({
            'name': 'Entretela para asiento', 'type': 'opportunity', 'partner_id': cls.cliente.id,
        })

    def _wizard(self, lead=None, **vals):
        action = (lead or self.lead).action_sale_quotations_new()
        self.assertEqual(action['res_model'], 'qb.crm.cotizar.wizard')
        wiz = self.env['qb.crm.cotizar.wizard'].with_context(action['context']).create(vals)
        return wiz

    def test_boton_abre_asistente_y_no_pedido(self):
        action = self.lead.action_sale_quotations_new()
        self.assertEqual(action['res_model'], 'qb.crm.cotizar.wizard')
        self.assertEqual(action['target'], 'new')

    def test_linea_abre_cotizador(self):
        wiz = self._wizard(tipo='linea', product_id=self.producto.id)
        self.assertEqual(wiz.partner_id, self.cliente)
        action = wiz.action_confirmar()
        self.assertEqual(action['res_model'], 'qb.cotizador.cotizacion')
        Cot = self.env['qb.cotizador.cotizacion'].with_context(action['context'])
        cot = Form(Cot).save()
        self.assertEqual(cot.lead_id, self.lead)
        self.assertEqual(cot.partner_id, self.cliente)
        self.assertEqual(cot.product_id, self.producto)
        self.assertEqual(self.lead.qb_cotizacion_count, 1)
        self.assertEqual(self.lead.action_qb_cotizaciones()['res_id'], cot.id)

    def test_linea_sin_producto(self):
        wiz = self._wizard(tipo='linea')
        with self.assertRaises(UserError):
            wiz.action_confirmar()

    def test_nuevo_crea_proyecto(self):
        wiz = self._wizard(tipo='nuevo', template_id=False)
        self.assertEqual(wiz.producto_nombre, 'Entretela para asiento')
        action = wiz.action_confirmar()
        proyecto = self.env['project.project'].browse(action['res_id'])
        self.assertEqual(proyecto.qb_lead_id, self.lead)
        self.assertEqual(proyecto.partner_id, self.cliente)
        self.assertFalse(proyecto.is_template)
        self.assertEqual(self.lead.qb_project_count, 1)

    def test_nuevo_desde_plantilla(self):
        plantilla = self.env['project.project'].create({'name': 'PLANTILLA prueba', 'is_template': True})
        self.env['project.task'].create({'name': 'Tarea de la plantilla', 'project_id': plantilla.id})
        wiz = self._wizard(tipo='nuevo', template_id=plantilla.id, producto_nombre='Tela nueva X')
        proyecto = self.env['project.project'].browse(wiz.action_confirmar()['res_id'])
        self.assertNotEqual(proyecto, plantilla)
        self.assertFalse(proyecto.is_template)
        self.assertEqual(proyecto.partner_id, self.cliente)
        self.assertEqual(proyecto.qb_lead_id, self.lead)
        self.assertIn('Tarea de la plantilla', proyecto.task_ids.mapped('name'))

    def test_oportunidad_sin_cliente(self):
        lead = self.env['crm.lead'].create({'name': 'Sin cliente', 'type': 'opportunity'})
        wiz = self._wizard(lead=lead, tipo='linea', product_id=self.producto.id, partner_id=self.cliente.id)
        wiz.action_confirmar()
        self.assertEqual(lead.partner_id, self.cliente)

    def test_ganada_liga_pedido(self):
        cot = self.env['qb.cotizador.cotizacion'].create({
            'lead_id': self.lead.id, 'partner_id': self.cliente.id, 'product_id': self.producto.id})
        pedido = self.env['sale.order'].create({'partner_id': self.cliente.id})
        cot._vals_ganada(sale_order=pedido)
        self.assertEqual(pedido.opportunity_id, self.lead)
