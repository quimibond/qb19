# -*- coding: utf-8 -*-
"""19.0.3.41.2 — el VE-03 lee el pronóstico vigente. Sus términos en producción seguían en
``coverage_state`` de sgi.sales.budget.line (campo que la 3.0.0 quitó) y el indicador daba error."""
from datetime import date

from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install')
class TestVe03Pronostico(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        env = cls.env
        line_model = env['ir.model']._get('sgi.sales.budget.line')
        cls.indicator = env['sgi.indicator'].create({
            'code': 'ZVE-03', 'name': 'Cobertura de prueba', 'uom': '%', 'calc_mode': 'configurable',
            'frequency': 'weekly'})
        for role, states in (('numerator', ['cubierto', 'excedido']),
                             ('denominator', ['cubierto', 'excedido', 'parcial', 'sin_pedido'])):
            term = env['sgi.indicator.term'].create({
                'indicator_id': cls.indicator.id, 'role': role, 'model_id': line_model.id,
                'domain': "[('kind', '=', 'pronostico')]", 'date_field': 'create_date',
                'window': 'to_date'})
            # El campo ya no existe: el filtro roto solo se puede dejar por SQL, como quedó en producción.
            env.cr.execute("UPDATE sgi_indicator_term SET domain = %s WHERE id = %s", (
                "[('kind', '=', 'pronostico'), ('coverage_state', 'in', %r)]" % (states,), term.id))
        env['sgi.indicator.term'].invalidate_model(['domain'])
        uom_m = env.ref('uom.product_uom_meter')
        product = env['product.product'].create({
            'name': 'Tela VE03', 'default_code': 'WVE03160', 'type': 'consu', 'uom_id': uom_m.id,
            'sale_ok': True, 'list_price': 10.0})
        client = env['res.partner'].create({'name': 'Cliente VE03', 'is_company': True})
        cls.company = cls.indicator._sgi_kpi_company()
        Forecast = env['qb.forecast.line']
        Forecast.search([('company_id', '=', cls.company.id)]).write({'zona': 'pasado'})
        cls.lines = Forecast.browse()
        for week, neta in ((date(2073, 3, 6), 0.0), (date(2073, 3, 13), 400.0),
                           (date(2073, 3, 20), 0.0), (date(2073, 3, 27), 1000.0)):
            line = Forecast.create({'partner_id': client.id, 'product_id': product.id, 'week': week,
                                    'qty_origen': 1000.0, 'company_id': cls.company.id})
            line.write({'zona': 'firme', 'qty_neta': neta})
            cls.lines |= line

    def test_01_el_filtro_roto_se_pasa_al_pronostico_vigente(self):
        with self.assertRaises(Exception):
            self.indicator._detail_configurable(date(2073, 2, 27), date(2073, 3, 5))
        fixed = self.indicator._qb_ve03_fix()
        self.assertEqual(fixed, self.indicator)
        self.assertEqual(set(self.indicator.term_ids.mapped('model_name')), {'qb.forecast.line'})
        self.assertTrue(self.indicator.snapshot, "Es una foto de las semanas firmes de hoy.")
        detail = self.indicator._detail_configurable(date(2073, 2, 27), date(2073, 3, 5))
        self.assertEqual((detail['numerator'], detail['denominator'], detail['value']), (2.0, 4.0, 50.0))
        self.assertFalse(self.indicator._qb_ve03_fix(), "Idempotente: ya no hay nada que corregir.")

    def test_02_un_indicador_sano_no_se_toca(self):
        other = self.env['sgi.indicator'].create({
            'code': 'ZVE-OK', 'name': 'Sano', 'calc_mode': 'configurable'})
        term = self.env['sgi.indicator.term'].create({
            'indicator_id': other.id, 'role': 'numerator',
            'model_id': self.env['ir.model']._get('sgi.sales.budget.line').id,
            'domain': "[('kind', '=', 'presupuesto')]", 'date_field': 'create_date'})
        self.assertFalse(other._qb_ve03_fix())
        self.assertEqual(term.model_name, 'sgi.sales.budget.line')
