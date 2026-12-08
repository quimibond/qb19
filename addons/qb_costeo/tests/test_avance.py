# -*- coding: utf-8 -*-
from odoo.tests import tagged

from .test_horas import TestHoras


@tagged('post_install', '-at_install')
class TestAvanceOperaciones(TestHoras):
    """1.21.0: lista de trabajo de Ingeniería, operaciones por producto."""

    def _fila(self, product):
        self.env['qb.producto.operaciones'].revisar(product)
        return self.env['qb.producto.operaciones'].search(
            [('product_id', '=', product.id)])

    def test_receta_sin_operaciones(self):
        self.env['mrp.bom'].create({
            'product_tmpl_id': self.crudo.product_tmpl_id.id, 'product_qty': 1,
            'product_uom_id': self.kg.id})
        fila = self._fila(self.crudo)
        self.assertEqual(fila.estado, 'sin_operaciones')
        self.assertEqual(fila.n_operaciones, 0)

    def test_receta_completa(self):
        fila = self._fila(self.tenido)
        self.assertEqual(fila.estado, 'completa', fila.falta)
        self.assertEqual(fila.centros_trabajo, self.wc_tin.name)
        self.assertEqual(fila.bom_id, self.bom_i)

    def test_operacion_sin_tiempo(self):
        self.bom_i.operation_ids.time_cycle_manual = 0
        fila = self._fila(self.tenido)
        self.assertEqual(fila.estado, 'incompleta')
        self.assertIn('sin tiempo', fila.falta)

    def test_centro_de_trabajo_sin_centro_de_costo(self):
        suelto = self.env['mrp.workcenter'].create({
            'name': 'ABRIDORA SUELTA',
            'resource_calendar_id': self.wc_tin.resource_calendar_id.id})
        self.bom_i.write({'operation_ids': [(0, 0, {
            'name': 'Abrir', 'workcenter_id': suelto.id,
            'time_cycle_manual': 5})]})
        fila = self._fila(self.tenido)
        self.assertEqual(fila.estado, 'incompleta')
        self.assertIn('ABRIDORA SUELTA no pertenece', fila.falta)

    def test_falta_operacion_del_centro_del_codigo(self):
        # El crudo (etapa H) con una operación que no es de Tejido.
        self.env['mrp.bom'].create({
            'product_tmpl_id': self.crudo.product_tmpl_id.id, 'product_qty': 1,
            'product_uom_id': self.kg.id,
            'operation_ids': [(0, 0, {'name': 'Teñir', 'workcenter_id': self.wc_tin.id,
                                      'time_cycle_manual': 30})]})
        fila = self._fila(self.crudo)
        self.assertEqual(fila.estado, 'incompleta')
        self.assertIn('sin operación en Tejido', fila.falta)

    def test_fila_se_borra_sin_receta(self):
        fila = self._fila(self.tenido)
        self.assertTrue(fila)
        self.bom_i.active = False
        self.assertFalse(self._fila(self.tenido))
