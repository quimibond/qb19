# -*- coding: utf-8 -*-
"""1.18.0: energía repartida por metros producidos (hoja «Resultados de
Mantenimiento»: luz ÷ metros totales, gas ÷ metros de Acabado)."""
from odoo.exceptions import ValidationError
from odoo.tests import tagged

from .common import CosteoCase


@tagged('post_install', '-at_install')
class TestEnergiaPorMetros(CosteoCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        wh = cls.env['stock.warehouse'].search(
            [('company_id', '=', cls.company.id)], limit=1)
        Tipo = cls.env['stock.picking.type']
        cls.tipo_aca = Tipo.create({
            'name': 'Acabado energía', 'code': 'mrp_operation',
            'sequence_code': 'QBEAC', 'warehouse_id': wh.id})
        cls.tipo_ent = Tipo.create({
            'name': 'Entretela energía', 'code': 'mrp_operation',
            'sequence_code': 'QBEEN', 'warehouse_id': wh.id})
        metro = cls.env.ref('uom.product_uom_meter')
        Prod = cls.env['product.product']
        cls.tela = Prod.create({'name': 'Tela energía', 'type': 'consu',
                                'is_storable': True, 'uom_id': metro.id})
        cls.entretela = Prod.create({'name': 'Entretela energía',
                                     'type': 'consu', 'is_storable': True,
                                     'uom_id': metro.id})
        Bom = cls.env['mrp.bom']
        cls.boms = {}
        for prod, tipo in ((cls.tela, cls.tipo_aca),
                           (cls.entretela, cls.tipo_ent)):
            cls.boms[prod.id] = Bom.create({
                'product_tmpl_id': prod.product_tmpl_id.id,
                'product_qty': 1, 'product_uom_id': metro.id,
                'picking_type_id': tipo.id})
        cls.c_aca.write({'absorcion': 'unidad',
                         'unidad_tipo_ids': [(6, 0, [cls.tipo_aca.id])]})
        cls.c_ent = cls.env['qb.centro'].create({
            'code': 'ENT', 'name': 'Entretelas', 'nature': 'directo',
            'driver': 'operacion', 'absorcion': 'unidad',
            'unidad_tipo_ids': [(6, 0, [cls.tipo_ent.id])]})
        cls.acc_gas = cls.env['account.account'].create({
            'code': 'QB504G', 'name': 'Gas prueba',
            'account_type': 'expense_direct_cost'})
        Clase = cls.env['qb.cuenta.clase']
        Clase.search([('account_id', '=', cls.acc_luz.id)]).unlink()
        for centro in (cls.c_aca, cls.c_ent):
            Clase.create({'account_id': cls.acc_luz.id, 'bucket': 'energia',
                          'centro_id': centro.id, 'reparto': 'metros'})
        Clase.create({'account_id': cls.acc_gas.id, 'bucket': 'energia',
                      'centro_id': cls.c_aca.id, 'reparto': 'metros'})
        P = cls.env['qb.parametro']
        P.set_float('absorcion_unidad_meses', 1)
        P.set_float('energia_metros_meses', 2)

    def producir(self, product, tipo, qty, fecha):
        mo = self.env['mrp.production'].create({
            'product_id': product.id, 'product_qty': qty,
            'product_uom_id': product.uom_id.id, 'picking_type_id': tipo.id,
            'bom_id': self.boms[product.id].id})
        mo.action_confirm()
        mo.qty_producing = qty
        mo.button_mark_done()
        mo.write({'date_finished': fecha})
        self.env.flush_all()
        return mo

    def _tarifa(self, centro):
        return self.periodo.tarifa_ids.filtered(
            lambda t: t.centro_id == centro)

    def test_luz_y_gas_por_metro(self):
        """Agosto y septiembre: luz 6,000 ÷ 3,000 m = 2 $/m para todos; gas
        12,000 ÷ 2,000 m de Acabado = 6 $/m. Cada centro carga su $/m ×
        sus metros de septiembre; Tintorería ya no recibe la luz."""
        for fecha in ('2026-08-14 10:00:00', '2026-09-12 10:00:00'):
            self.producir(self.tela, self.tipo_aca, 1000, fecha)
            self.producir(self.entretela, self.tipo_ent, 500, fecha)
        self.gasto(self.acc_luz, 3000, fecha='2026-08-20')
        self.gasto(self.acc_luz, 3000)
        self.gasto(self.acc_gas, 3000, fecha='2026-08-20')
        self.gasto(self.acc_gas, 9000)

        self.periodo.action_calcular()
        aca, ent, tin = (self._tarifa(c) for c in
                         (self.c_aca, self.c_ent, self.c_tin))
        self.assertAlmostEqual(aca.pool_variable, 2 * 1000 + 6 * 1000, 2)
        self.assertAlmostEqual(aca.tarifa_variable, 8.0, 4)
        self.assertAlmostEqual(ent.pool_variable, 2 * 500, 2)
        self.assertAlmostEqual(ent.tarifa_variable, 2.0, 4)
        self.assertAlmostEqual(tin.pool_variable, 0.0, 2)

        lineas = self.periodo.energia_ids
        self.assertEqual(len(lineas), 3)
        luz = lineas.filtered(lambda e: e.account_id == self.acc_luz)
        self.assertEqual(set(luz.mapped('factor')), {2.0})
        self.assertEqual(set(luz.mapped('metros_ventana')), {3000.0})
        self.assertEqual(set(luz.mapped('gasto_ventana')), {6000.0})
        gas = lineas.filtered(lambda e: e.account_id == self.acc_gas)
        self.assertAlmostEqual(gas.factor, 6.0, 4)
        self.assertAlmostEqual(gas.gasto_mes, 9000.0, 2)
        self.assertAlmostEqual(gas.cargado, 6000.0, 2)
        # Fuente rastreable: apuntes de la cuenta y órdenes de la ventana.
        dom = gas.action_ver_apuntes()['domain']
        self.assertEqual(len(self.env['account.move.line'].search(dom)), 2)
        dom = gas.action_ver_produccion()['domain']
        self.assertEqual(len(self.env['mrp.production'].search(dom)), 2)
        # Las cuentas por metros no cuentan como mal repartidas.
        self.assertFalse(self.env['qb.cuenta.clase'].cuentas_mal_repartidas()
                         & (self.acc_luz | self.acc_gas))

    def test_sin_metros_bloquea(self):
        self.gasto(self.acc_gas, 9000)
        self.periodo.action_calcular()
        self.assertIn('QB504G', self.periodo.bloqueos or '')

    def test_reglas_de_la_clasificacion(self):
        Clase = self.env['qb.cuenta.clase']
        with self.assertRaises(ValidationError):
            # Tintorería absorbe por horas: no tiene metros.
            Clase.create({'account_id': self.acc_gas.id, 'bucket': 'energia',
                          'centro_id': self.c_tin.id, 'reparto': 'metros'})
        with self.assertRaises(ValidationError):
            # Una cuenta no mezcla porcentaje y metros.
            Clase.create({'account_id': self.acc_gas.id, 'bucket': 'energia',
                          'centro_id': self.c_ent.id, 'pct': 50})
        with self.assertRaises(ValidationError):
            Clase.create({'account_id': self.acc_admin.id,
                          'bucket': 'operacion', 'reparto': 'metros'})


@tagged('post_install', '-at_install')
class TestEnergiaPorKilos(TestEnergiaPorMetros):
    """1.23.0 (Jose, 2026-12-09: «¿no le estamos cargando demasiado a las
    ligeras?»): gas y agua por kilos de tela, no por metros."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        metro = cls.env.ref('uom.product_uom_meter')
        cls.pesada = cls.env['product.product'].create({
            'name': 'Tela pesada energía', 'type': 'consu',
            'is_storable': True, 'uom_id': metro.id})
        cls.boms[cls.pesada.id] = cls.env['mrp.bom'].create({
            'product_tmpl_id': cls.pesada.product_tmpl_id.id,
            'product_qty': 1, 'product_uom_id': metro.id,
            'picking_type_id': cls.tipo_aca.id})
        Peso = cls.env['qb.producto.kg']
        for prod, kg in ((cls.tela, 0.05), (cls.pesada, 0.15)):
            Peso.create({'product_id': prod.id, 'kg_por_unidad': kg,
                         'kg_manual': kg, 'manual_motivo': 'prueba',
                         'fuente': 'manual'})
        cls.env['qb.cuenta.clase'].search(
            [('account_id', '=', cls.acc_gas.id)]).write({'reparto': 'kg'})
        cls.env['qb.parametro'].set_float('energia_metros_meses', 1)

    def test_gas_por_kilo(self):
        """1,000 m de la ligera (50 kg) y 1,000 m de la pesada (150 kg):
        gas 4,000 ÷ 200 kg = 20 $/kg. La ligera paga 1.00 $/m y la pesada
        3.00; el gas no entra a la tarifa por metro de Acabado."""
        self.producir(self.tela, self.tipo_aca, 1000, '2026-09-12 10:00:00')
        self.producir(self.pesada, self.tipo_aca, 1000, '2026-09-13 10:00:00')
        self.gasto(self.acc_gas, 4000)
        self.gasto(self.acc_luz, 1000)
        self.periodo.action_calcular()
        aca = self._tarifa(self.c_aca)
        self.assertAlmostEqual(aca.pool_variable, 1000.0, 2, 'Solo la luz')
        self.assertAlmostEqual(aca.tarifa_variable, 0.5, 4)
        gas = self.periodo.energia_ids.filtered(
            lambda e: e.account_id == self.acc_gas)
        self.assertEqual(gas.base, 'kg')
        self.assertAlmostEqual(gas.metros_ventana, 200.0, 2)
        self.assertAlmostEqual(gas.factor, 20.0, 4)
        self.assertAlmostEqual(gas.cargado, 4000.0, 2)
        self.assertEqual(self.periodo.factores_kg(), {self.c_aca.id: 20.0})

        prods = self.tela | self.pesada
        self.env['qb.producto.horas'].recalcular(prods)
        Costo = self.env['qb.costo.unitario']
        Costo.calcular_periodo(self.periodo, prods)
        costos = {c.product_id: c for c in Costo.search(
            [('periodo_id', '=', self.periodo.id),
             ('product_id', 'in', prods.ids)])}
        lig, pes = costos[self.tela], costos[self.pesada]
        self.assertAlmostEqual(lig.linea_ids.energia_kg_unit, 1.0, 4)
        self.assertAlmostEqual(pes.linea_ids.energia_kg_unit, 3.0, 4)
        self.assertAlmostEqual(lig.energia_unit, 0.5 + 1.0, 4)
        self.assertAlmostEqual(pes.energia_unit, 0.5 + 3.0, 4)
        self.assertAlmostEqual(pes.fabricacion_unit - lig.fabricacion_unit,
                               2.0, 4, 'Solo cambia el gas')
        # Lo cargado cierra con el gasto: 1,000 m × 1 + 1,000 m × 3.
        self.assertAlmostEqual(
            1000 * lig.linea_ids.energia_kg_unit
            + 1000 * pes.linea_ids.energia_kg_unit, 4000.0, 2)

    def test_centro_por_horas_estandar_admite_metros_y_kilos(self):
        """Acabado por tiempo de rama (horas estándar de lo producido)
        conserva la luz por metro y el gas por kilo."""
        self.c_aca.absorcion = 'estandar'
        filas = self.env['qb.cuenta.clase'].search(
            [('centro_id', '=', self.c_aca.id), ('bucket', '=', 'energia')])
        filas._check_pct()
        self.c_tin.absorcion = 'horas'
        with self.assertRaises(ValidationError):
            self.env['qb.cuenta.clase'].create({
                'account_id': self.env['account.account'].create({
                    'code': 'QB504A', 'name': 'Agua prueba',
                    'account_type': 'expense_direct_cost'}).id,
                'bucket': 'energia', 'centro_id': self.c_tin.id,
                'reparto': 'kg'})
