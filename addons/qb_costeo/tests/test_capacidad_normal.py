# -*- coding: utf-8 -*-
"""1.19.0: tarifa a capacidad normal, variaciones del mes y operación sobre
el costo (costeo con mejores prácticas, Jose 2026-12-08)."""
from datetime import date

from dateutil.relativedelta import relativedelta

from odoo import fields
from odoo.tests import tagged

from .common import CosteoCase


@tagged('post_install', '-at_install')
class TestCapacidadNormal(CosteoCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        wh = cls.env['stock.warehouse'].search(
            [('company_id', '=', cls.company.id)], limit=1)
        cls.tipo_aca = cls.env['stock.picking.type'].create({
            'name': 'Acabado capacidad', 'code': 'mrp_operation',
            'sequence_code': 'QBCAP', 'warehouse_id': wh.id})
        metro = cls.env.ref('uom.product_uom_meter')
        cls.tela = cls.env['product.product'].create({
            'name': 'Tela capacidad', 'type': 'consu', 'is_storable': True,
            'uom_id': metro.id})
        cls.bom_tela = cls.env['mrp.bom'].create({
            'product_tmpl_id': cls.tela.product_tmpl_id.id,
            'product_qty': 1, 'product_uom_id': metro.id,
            'picking_type_id': cls.tipo_aca.id})
        cls.c_aca.write({'absorcion': 'unidad',
                         'unidad_tipo_ids': [(6, 0, [cls.tipo_aca.id])]})

    def producir(self, qty, fecha):
        mo = self.env['mrp.production'].create({
            'product_id': self.tela.id, 'product_qty': qty,
            'product_uom_id': self.tela.uom_id.id, 'bom_id': self.bom_tela.id,
            'picking_type_id': self.tipo_aca.id})
        mo.action_confirm()
        mo.qty_producing = qty
        mo.button_mark_done()
        mo.write({'date_finished': fecha})
        self.env.flush_all()
        return mo

    def _tarifa(self, periodo, centro):
        return periodo.tarifa_ids.filtered(lambda t: t.centro_id == centro)

    def test_mes_bueno_no_baja_la_tarifa_y_variaciones(self):
        """Con capacidad normal por promedio, un mes arriba del promedio no
        cambia la tarifa: absorbe de más (variación de volumen negativa). El
        gasto real del mes contra el promedio es la variación de gasto, y las
        dos suman gasto real − absorbido."""
        self.env['qb.parametro'].set_float('absorcion_unidad_meses', 2)
        self.periodo.suavizado_fijo_meses = 2
        self.gasto(self.acc_renta, 100000, fecha=date(2026, 8, 10))  # 40k ACA
        self.gasto(self.acc_renta, 50000)                             # 20k ACA, sep
        self.producir(1000, '2026-08-12 10:00:00')
        self.producir(3000, '2026-09-12 10:00:00')
        self.periodo.action_calcular()
        aca = self._tarifa(self.periodo, self.c_aca)
        self.assertAlmostEqual(aca.horas_normales, 2000.0, 2)
        self.assertAlmostEqual(aca.horas_reales, 3000.0, 2)
        self.assertTrue(aca.capacidad_superada)
        self.assertAlmostEqual(aca.pool_fijo, 30000.0, 0)
        self.assertAlmostEqual(aca.tarifa_fija, 15.0, 4, 'La tarifa es la normal, no la del mes')
        self.assertAlmostEqual(aca.pool_fijo_mes, 20000.0, 0)
        self.assertAlmostEqual(aca.absorbido, 45000.0, 0)
        self.assertAlmostEqual(aca.variacion_volumen, -15000.0, 0)
        self.assertAlmostEqual(aca.variacion_gasto, -10000.0, 0)
        self.assertAlmostEqual(aca.variacion_volumen + aca.variacion_gasto,
                               aca.pool_fijo_mes - aca.absorbido, 2)
        self.assertEqual(aca.ociosidad, 0.0)
        self.assertEqual(self.periodo.ventana_hasta, date(2026, 9, 30))

    def test_mes_abierto_no_entra_a_su_tarifa(self):
        """Un mes que no ha terminado promedia los meses completos
        anteriores: unos días de gasto no se toman como el mes entero."""
        hoy = fields.Date.context_today(self.c_tin)
        mes = hoy.replace(day=1)
        anterior = mes - relativedelta(months=1)
        periodo = self.env['qb.periodo'].create({
            'period': mes, 'suavizado_fijo_meses': 1, 'op_base': 'precio'})
        self.gasto(self.acc_renta, 30000, fecha=anterior + relativedelta(days=14))
        self.gasto(self.acc_renta, 500, fecha=hoy)
        self.producir(1000, '%s 10:00:00' % (anterior + relativedelta(days=14)))
        self.producir(100, '%s 08:00:00' % hoy)
        self.env['qb.parametro'].set_float('absorcion_unidad_meses', 1)
        periodo.action_calcular()
        self.assertEqual(periodo.ventana_hasta, mes - relativedelta(days=1))
        aca = self._tarifa(periodo, self.c_aca)
        # 40 % de la renta del mes completo anterior, entre su producción.
        self.assertAlmostEqual(aca.pool_fijo, 12000.0, 0)
        self.assertAlmostEqual(aca.horas_normales, 1000.0, 2)
        self.assertAlmostEqual(aca.tarifa_fija, 12.0, 4)
        self.assertAlmostEqual(aca.pool_fijo_mes, 200.0, 0)
        self.assertAlmostEqual(aca.horas_reales, 100.0, 2)

    def test_operacion_sobre_el_costo(self):
        """Base «costo»: administración y ventas de la ventana ÷ costo
        vendible de lo vendido en esos meses; cada unidad paga ese % de su
        costo y el piso lleno es vendible × (1 + op)."""
        P = self.env['qb.parametro']
        P.set_float('suavizado_operacion_meses', 2)
        P.set_float('suavizado_operacion_anio', 0)
        agosto = self.env['qb.periodo'].create({
            'period': date(2026, 8, 1), 'op_base': 'precio'})
        otro = self.env['product.product'].create({'name': 'Vendido en agosto',
                                                   'type': 'consu'})
        self.env['qb.costo.unitario'].create({
            'periodo_id': agosto.id, 'product_id': otro.id,
            'company_id': self.company.id, 'precio_prom': 15.0,
            'costo_total_periodo': 11000.0, 'op_total': 1000.0})
        self.gasto(self.acc_admin, 2000, fecha=date(2026, 8, 20))
        self.gasto(self.acc_admin, 3000)
        self.periodo.op_base = 'costo'
        self.periodo._fijar_operacion_costo(20000.0)
        self.assertEqual(self.periodo.op_meses, 2)
        self.assertAlmostEqual(self.periodo.operacion_ventana, 5000.0, 2)
        self.assertAlmostEqual(self.periodo.costo_vendido_ventana, 30000.0, 2)
        self.assertAlmostEqual(self.periodo.op_pct, 5000.0 / 30000.0, 6)
        vals = self.env['qb.costo.unitario']._valores_operacion(
            10.0, 8.0, 15.0, 100.0, 1500.0, 0.2, 'costo')
        self.assertAlmostEqual(vals['op_unit'], 2.0, 6)
        self.assertAlmostEqual(vals['piso_lleno'], 12.0, 6)
        self.assertAlmostEqual(vals['costo_total'], 12.0, 6)
        self.assertAlmostEqual(vals['margen_neto_pct'], 20.0, 6)
        self.assertEqual(vals['semaforo'], 'verde')
        # Base precio, como antes: op sobre el precio.
        vals = self.env['qb.costo.unitario']._valores_operacion(
            10.0, 8.0, 15.0, 100.0, 1500.0, 0.2, 'precio')
        self.assertAlmostEqual(vals['op_unit'], 3.0, 6)
        self.assertAlmostEqual(vals['piso_lleno'], 12.5, 6)

    def test_operacion_sobre_el_costo_en_el_calculo(self):
        """El cálculo del período con base «costo» deja la tasa en el
        período y en cada fila."""
        self.periodo.op_base = 'costo'
        self.gasto(self.acc_renta, 1000)
        self.gasto(self.acc_admin, 500)
        self.workorder_done(self.wc_tin, 1)
        self.producir(100, '2026-09-12 10:00:00')
        self.periodo.action_calcular()
        self.periodo.action_calcular_costos()
        filas = self.periodo.costo_ids
        self.assertTrue(filas)
        for f in filas:
            self.assertEqual(f.op_base, 'costo')
            self.assertAlmostEqual(f.op_pct, self.periodo.op_pct, 6)
            self.assertAlmostEqual(f.op_unit, f.op_pct * f.costo_vendible, 4)

    def test_mes_excluido_no_entra_a_los_promedios(self):
        """1.22.0: un mes que Dirección saca de los promedios (cierre de año
        sucio) no entra al gasto fijo ni a la producción normal; el promedio
        se hace con los meses que quedan de la ventana y el período dice
        cuál quedó fuera y por qué."""
        self.env['qb.parametro'].set_float('absorcion_unidad_meses', 3)
        self.periodo.suavizado_fijo_meses = 3
        self.gasto(self.acc_renta, 50000, fecha=date(2026, 7, 10))   # 20k ACA
        self.gasto(self.acc_renta, 100000, fecha=date(2026, 8, 10))  # 40k ACA
        self.gasto(self.acc_renta, 50000)                             # 20k, sep
        self.producir(3000, '2026-07-12 10:00:00')
        self.producir(500, '2026-08-12 10:00:00')
        self.producir(3000, '2026-09-12 10:00:00')
        self.periodo.action_calcular()
        aca = self._tarifa(self.periodo, self.c_aca)
        self.assertAlmostEqual(aca.pool_fijo, 80000.0 / 3, 0)
        self.assertAlmostEqual(aca.horas_normales, 6500.0 / 3, 2)
        self.assertFalse(self.periodo.meses_excluidos)
        self.env['qb.mes.excluido'].create({
            'period': date(2026, 8, 15), 'motivo': 'Cierre de año sucio'})
        self.periodo.action_calcular()
        aca = self._tarifa(self.periodo, self.c_aca)
        self.assertAlmostEqual(aca.pool_fijo, 20000.0, 0)
        self.assertAlmostEqual(aca.horas_normales, 3000.0, 2)
        self.assertAlmostEqual(aca.tarifa_fija, 20000.0 / 3000.0, 4)
        self.assertEqual(self.periodo.meses_excluidos,
                         '2026-08: Cierre de año sucio')
