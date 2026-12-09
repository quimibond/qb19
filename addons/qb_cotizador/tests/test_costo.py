# -*- coding: utf-8 -*-
from datetime import date

from odoo.exceptions import UserError
from odoo.tests import tagged

from .common import CotizadorCase


@tagged('post_install', '-at_install')
class TestCosto(CotizadorCase):

    def test_01_hermano_y_manual(self):
        cot = self._cot(product_id=False, spec_descripcion='Jersey 150 nuevo', spec_gramaje=150,
                        spec_ancho=1.7, spec_galga='28', costo_fuente='hermano',
                        hermano_product_id=self.hermana.id)
        cot.action_calcular()
        self.assertEqual(cot.costo_id.product_id, self.hermana)
        self.assertAlmostEqual(cot.piso_ocioso, 8.0, places=4)
        self.assertIn('Hermano', cot.supuestos)
        manual = self._cot(product_id=False, spec_descripcion='Sin receta', costo_fuente='manual',
                           mp_unit=5.0, energia_unit=0.5, fabricacion_unit=2.0, rendimiento=1.0)
        manual.action_calcular()
        self.assertAlmostEqual(manual.costo_variable, 5.5)
        self.assertAlmostEqual(manual.costo_produccion, 7.0)
        self.assertEqual(manual.op_pct, 0.10, 'Sin operación capturada toma la del período')
        self.assertEqual(manual.calidad, 'baja')

    def test_02_sin_costo_o_sin_periodo(self):
        sin = self.env['product.product'].create({'name': 'Sin costo', 'type': 'consu'})
        cot = self._cot(product_id=sin.id)
        with self.assertRaises(UserError):
            cot.action_calcular()
        # 1.9.0: un período en borrador nunca se usa para cotizar, aunque tenga costos (antes, 1.3.0,
        # se tomaba como provisional y un mes recién abierto salía casi sin fabricación).
        self.periodo.write({'state': 'borrador'})
        with self.assertRaises(UserError, msg='Sin período cerrado no se cotiza con el del período'):
            self._cot().action_calcular()
        manual = self._cot(product_id=False, spec_descripcion='Sin receta', costo_fuente='manual',
                           mp_unit=5.0, fabricacion_unit=2.0, op_pct=0.1)
        manual.action_calcular()
        self.assertFalse(manual.periodo_id, 'El costo a mano no se liga a un período abierto')

    def test_02b_sin_costo_no_hay_semaforo(self):
        # 1.3.0: antes de calcular el costo el piso es 0 y el semáforo salía verde («cubre todo»).
        cot = self._cot(precio_objetivo=14.0)
        self.assertTrue(cot.sin_costo)
        self.assertFalse(cot.semaforo)
        self.assertEqual(cot.margen_neto_pct, 0.0)
        with self.assertRaises(UserError, msg='Sin costo no se pide aprobación'):
            cot.action_enviar_aprobacion()
        cot.action_calcular()
        self.assertFalse(cot.sin_costo)
        self.assertEqual(cot.semaforo, 'verde')

    def test_03_divisa(self):
        # En el CI la compañía está en USD; en producción en MXN. La divisa
        # de la prueba es la que NO sea la de la compañía.
        usd, eur = self.env.ref('base.USD'), self.env.ref('base.EUR')
        divisa = eur if self.company.currency_id == usd else usd
        divisa.write({'active': True})
        self.env['res.currency.rate'].create({'currency_id': divisa.id, 'name': date(2026, 1, 1),
                                              'company_rate': 1 / 18.0, 'company_id': self.company.id})
        cot = self._cot(currency_id=divisa.id, precio_objetivo=1.0)
        # 1.3.0: nace con el TC de Odoo, no con 1.0.
        self.assertTrue(cot.es_divisa)
        self.assertAlmostEqual(cot.fx_rate, 18.0, places=2)
        self.assertEqual(cot.fx_fuente, 'odoo')
        self.assertEqual(cot.fx_fecha, date(2026, 1, 1))
        self.assertFalse(cot.moneda_alerta)
        cot.action_calcular()
        self.assertAlmostEqual(cot.fx_rate, 18.0, places=2)
        self.assertAlmostEqual(cot.precio_mxn, 18.0, places=2)
        self.assertEqual(cot.semaforo, 'verde')
        self.assertAlmostEqual(cot.piso_lleno_divisa, cot.piso_lleno / 18.0, places=4)
        # TC capturado a mano: el cálculo lo respeta; «TC de hoy» vuelve al de Odoo.
        cot.write({'fx_rate': 17.5, 'fx_fuente': 'manual'})
        cot.action_calcular()
        self.assertAlmostEqual(cot.fx_rate, 17.5, places=4)
        self.assertAlmostEqual(cot.precio_mxn, 17.5, places=2)
        self.assertIn('Capturado a mano', cot.supuestos)
        cot.action_tc_hoy()
        self.assertAlmostEqual(cot.fx_rate, 18.0, places=2)
        self.assertEqual(cot.fx_fuente, 'odoo')
        # Divisa con TC 1.0 (capturado así): alerta y no se manda a aprobar.
        mal = self._cot(currency_id=divisa.id, precio_objetivo=1.0, fx_rate=1.0, fx_fuente='manual')
        self.assertAlmostEqual(mal.fx_rate, 1.0)
        self.assertIn('tipo de cambio es 1.0000', mal.moneda_alerta)
        mal.action_calcular()
        with self.assertRaises(UserError, msg='Divisa con TC 1 no se aprueba'):
            mal.action_enviar_aprobacion()
        # El onchange de la moneda trae el TC de Odoo y el de la compañía lo regresa a 1.
        form = self.env['qb.cotizador.cotizacion'].new({'partner_id': self.partner.id, 'currency_id': divisa.id})
        form._onchange_currency_id()
        self.assertAlmostEqual(form.fx_rate, 18.0, places=2)
        form.currency_id = self.company.currency_id
        form._onchange_currency_id()
        self.assertAlmostEqual(form.fx_rate, 1.0)
        form.currency_id = divisa
        form.fx_rate = 17.0
        form._onchange_fx_rate()
        self.assertEqual(form.fx_fuente, 'manual')

    def test_04_unidad_del_costo(self):
        """1.6.0: un costo por m con la cotización en kg se convierte con los kg por metro."""
        costo_h = self.env['qb.costo.unitario'].search([('product_id', '=', self.hermana.id)])
        costo_h.write({'uom_name': 'm', 'kg_por_unidad': 0.25})
        cot = self._cot(product_id=False, spec_descripcion='Piqué prueba', costo_fuente='hermano',
                        hermano_product_id=self.hermana.id, volumen_uom='kg', precio_objetivo=60.0)
        cot.action_calcular()
        self.assertEqual((cot.costo_uom, cot.costo_uom_origen, cot.costo_kg_fuente), ('kg', 'm', 'costo'))
        self.assertAlmostEqual(cot.mp_unit, 7.0 / 0.25, places=4)
        self.assertAlmostEqual(cot.costo_produccion, 10.0 / 0.25, places=4)
        self.assertAlmostEqual(cot.piso_ocioso, 8.0 / 0.25, places=4, msg='Piso por kg, no por m')
        self.assertIn('convertido a kg', cot.supuestos)
        self.assertFalse(cot.unidad_alerta)
        # Cambiar la unidad del volumen después avisa y no deja pedir aprobación.
        cot.volumen_uom = 'm'
        self.assertTrue(cot.unidad_alerta)
        with self.assertRaises(UserError):
            cot.action_enviar_aprobacion()
        cot.action_calcular()
        self.assertFalse(cot.unidad_alerta)
        self.assertAlmostEqual(cot.mp_unit, 7.0, places=4, msg='En m, sin conversión')

    def test_05_kg_por_metro_de_la_especificacion(self):
        """1.6.0: sin peso en el costo se usa gramaje × ancho; sin ninguno, no se calcula."""
        sin_peso = self._cot(product_id=False, spec_descripcion='Jersey 200', costo_fuente='hermano',
                             hermano_product_id=self.hermana.id, volumen_uom='kg')
        with self.assertRaises(UserError):
            sin_peso.action_calcular()
        sin_peso.write({'spec_gramaje': 200, 'spec_ancho': 1.5})
        sin_peso.action_calcular()
        self.assertEqual(sin_peso.costo_kg_fuente, 'especificacion')
        self.assertAlmostEqual(sin_peso.costo_kg_por_m, 0.3, places=6)
        self.assertAlmostEqual(sin_peso.mp_unit, 7.0 / 0.3, places=4)

    def test_06_unidades_del_pdf(self):
        """1.6.0: el precio se imprime en m, yd y kg sin tocar el precio aprobado."""
        cot = self._cot(product_id=False, spec_descripcion='Jersey 150', spec_gramaje=150, spec_ancho=2.0,
                        costo_fuente='hermano', hermano_product_id=self.hermana.id, precio_objetivo=3.0)
        self.assertEqual((cot.imprimir_m, cot.imprimir_yd, cot.imprimir_kg), (True, False, False),
                         'Sin default del cliente: la unidad de la cotización')
        cot.write({'imprimir_yd': True, 'imprimir_kg': True})
        precios = dict(cot._pdf_precios(cot.precio_objetivo))
        self.assertAlmostEqual(precios['m'], 3.0)
        self.assertAlmostEqual(precios['yd'], 3.0 * 0.9144)
        self.assertAlmostEqual(precios['kg'], 3.0 / 0.3, msg='150 g/m² × 2 m = 0.3 kg/m')
        volumenes = dict(cot._pdf_volumenes(1000))
        self.assertAlmostEqual(volumenes['yd'], 1000 / 0.9144)
        self.assertAlmostEqual(volumenes['kg'], 300)
        self.assertEqual(cot.precio_objetivo, 3.0)
        # Sin kg por metro no se imprime por kg.
        cot.write({'spec_gramaje': 0})
        self.assertNotIn('kg', dict(cot._pdf_precios(cot.precio_objetivo)))
        with self.assertRaises(UserError):
            cot._pdf_validar_unidades()
        # El default sale del cliente.
        self.partner.write({'qb_cot_pdf_m': True, 'qb_cot_pdf_yd': True})
        otra = self._cot()
        self.assertEqual((otra.imprimir_m, otra.imprimir_yd, otra.imprimir_kg), (True, True, False))

    def test_07_metro_cuadrado_pieza_y_peso(self):
        """1.6.1: costo por m² con ancho; pieza no se convierte; el peso del costo contra el código."""
        m2 = self.env['product.product'].create({'name': 'Tela m2 prueba', 'default_code': 'WJ060Q21JNT160M2',
                                                'type': 'consu'})
        self._costo(m2, mp=3.0, energia=0.5, fab=1.0, rend=1.0, precio=0.0).write(
            {'uom_name': 'm2', 'kg_por_unidad': 0.06})
        por_m = self._cot(product_id=False, spec_descripcion='Desde m2', costo_fuente='hermano',
                          hermano_product_id=m2.id, spec_ancho=1.6)
        por_m.action_calcular()
        self.assertEqual(por_m.costo_uom_origen, 'm2')
        self.assertAlmostEqual(por_m.mp_unit, 3.0 * 1.6, places=4, msg='Por m = por m² × ancho')
        self.assertFalse(por_m.peso_alerta, 'Mismo tipo de unidad: no se usó el peso')
        por_kg = self._cot(product_id=False, spec_descripcion='Desde m2 en kg', costo_fuente='hermano',
                           hermano_product_id=m2.id, volumen_uom='kg')
        por_kg.action_calcular()
        self.assertAlmostEqual(por_kg.mp_unit, 3.0 / 0.06, places=4, msg='Por kg = por m² ÷ kg/m²')
        self.assertFalse(por_kg.peso_alerta, '0.06 kg/m² cuadra con 60 g del código')
        # El peso que no cuadra con el código avisa y no deja pedir aprobación hasta revisarlo.
        costo_h = self.env['qb.costo.unitario'].search([('product_id', '=', self.hermana.id)])
        costo_h.write({'uom_name': 'm', 'kg_por_unidad': 0.40})  # el código WJ090…165 da 0.1485 kg/m
        malo = self._cot(product_id=False, spec_descripcion='Peso malo', costo_fuente='hermano',
                         hermano_product_id=self.hermana.id, volumen_uom='kg', precio_objetivo=80.0)
        malo.action_calcular()
        self.assertTrue(malo.peso_alerta)
        with self.assertRaises(UserError):
            malo.action_enviar_aprobacion()
        malo.peso_confirmado = True
        malo.action_enviar_aprobacion()
        self.assertEqual(malo.state, 'por_aprobar')
        # Sin código legible, un peso fuera de lo creíble (1 kg/m del legado) también avisa.
        raro = self.env['product.product'].create({'name': 'Legado raro', 'default_code': 'WA15Q01JBL06281',
                                                  'uom_id': self.env.ref('uom.product_uom_meter').id,
                                                  'type': 'consu'})
        self._costo(raro, mp=10.0, energia=1.0, fab=5.0, rend=1.0, precio=0.0).write(
            {'uom_name': 'm', 'kg_por_unidad': 1.0})
        uno = self._cot(product_id=False, spec_descripcion='Legado', costo_fuente='hermano',
                        hermano_product_id=raro.id, volumen_uom='kg')
        uno.action_calcular()
        self.assertIn('fuera de lo creíble', uno.peso_alerta or '')
        # Una unidad que no es m, kg ni m² no se cotiza.
        pieza = self.env['product.product'].create({'name': 'Playera prueba', 'type': 'consu'})
        self._costo(pieza, mp=10.0, energia=1.0, fab=5.0, rend=1.0, precio=0.0).write({'uom_name': 'Pieza'})
        cot = self._cot(product_id=False, spec_descripcion='Playera', costo_fuente='hermano',
                        hermano_product_id=pieza.id)
        with self.assertRaises(UserError):
            cot.action_calcular()

    def test_09_operacion_sobre_el_costo(self):
        """1.9.0: con el costo de un período con operación sobre el costo, el piso lleno es vendible × (1 + op)
        y el margen neto descuenta op × vendible, no op × precio."""
        self.costo.write({'op_base': 'costo', 'op_pct': 0.20})
        cot = self._cot(precio_objetivo=14.0)
        cot.action_calcular()
        self.assertEqual(cot.op_base, 'costo')
        vendible = 9.0 / 0.9
        self.assertAlmostEqual(cot.piso_lleno, vendible * 1.2, places=4)
        self.assertAlmostEqual(cot.margen_neto_pct, 100.0 * (14.0 - vendible * 1.2) / 14.0, places=2)
        self.assertIn('sobre el costo', cot.supuestos)
