# -*- coding: utf-8 -*-
"""19.0.3.14.0 — presupuesto del mes (diseño v3, 2.5): foto del pronóstico con el precio del
presupuesto anual o de la lista, ajuste, envío congelado y Confección de los vendedores. Mes
2071-05 para aislar."""
from datetime import date

from odoo.exceptions import AccessError, UserError
from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install')
class TestSalesMonthPlan(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        Param = cls.env['ir.config_parameter'].sudo()
        Param.set_param('quimibond_sgi.budget_planning_rate', '0')
        Param.set_param('quimibond_sgi.price_min_plausible', '0')
        cls.team_ind = cls.env['crm.team'].create({'name': 'Industrial mes'})
        Param.set_param('quimibond_ventas_presupuesto.team_industrial', cls.team_ind.id)
        cls.uom_m = cls.env.ref('uom.product_uom_meter')
        cls.client = cls.env['res.partner'].create({'name': 'Cliente mes', 'is_company': True})
        cls.product = cls.env['product.product'].create({
            'name': 'Tela mes', 'default_code': 'WMES160', 'type': 'consu', 'uom_id': cls.uom_m.id})
        cls.product.write({'qb_m_por_kg': 5.0, 'qb_conv_origen': 'codigo'})
        cls.month = date(2071, 5, 1)
        Forecast = cls.env['qb.forecast.line']
        for week, qty in ((date(2071, 5, 4), 100.0), (date(2071, 5, 11), 150.0), (date(2071, 6, 1), 999.0)):
            Forecast.create({'partner_id': cls.client.id, 'product_id': cls.product.id, 'week': week,
                             'qty_origen': qty, 'mercado': 'industrial'})
        cls.budget = cls.env['sgi.sales.budget'].create({'year': 2071})
        cls.env['sgi.sales.budget.line'].create({
            'budget_id': cls.budget.id, 'product_id': cls.product.id, 'partner_id': cls.client.id,
            'mercado': 'industrial', 'date': cls.month, 'uom_id': cls.uom_m.id, 'qty_budget': 1.0,
            'price_input': 3.0, 'price_currency_id': cls.env.company.currency_id.id})
        cls.budget.state = 'aprobado'

    def _build(self):
        action = self.env['qb.sales.month.plan.build'].create({'month': date(2071, 5, 20), 'rate': 18.0}).action_build()
        return self.env['qb.sales.month.plan'].browse(action['res_id'])

    def test_01_foto_del_pronostico_con_precio_del_presupuesto(self):
        plan = self._build()
        self.assertEqual(plan.name, "Presupuesto de mayo 2071")
        self.assertEqual(plan.budget_id, self.budget)
        self.assertEqual(plan.rate, 18.0)
        line = plan.line_ids
        self.assertEqual(len(line), 1, "Las semanas del mes se suman; junio no entra")
        self.assertAlmostEqual(line.qty_forecast, 250.0, places=2)
        self.assertAlmostEqual(line.qty_kg, 50.0, places=2)
        self.assertEqual((line.price_input, line.price_origen), (3.0, 'presupuesto'))
        self.assertAlmostEqual(plan.amount_total, 750.0, places=2)
        self.assertAlmostEqual(plan.amount_linea, 750.0, places=2)
        # Ajuste antes de enviar: no toca el pronóstico.
        line.qty = 200.0
        self.assertAlmostEqual(plan.amount_total, 600.0, places=2)
        self.assertAlmostEqual(sum(self.env['qb.forecast.line'].search(
            [('partner_id', '=', self.client.id), ('month', '=', self.month)]).mapped('qty_venta')), 250.0)

    def test_02_proyecto_vigente_va_a_proyectos(self):
        self.env['qb.sales.project'].create({'partner_id': self.client.id, 'product_id': self.product.id,
                                             'date_from': date(2071, 1, 1)})
        plan = self._build()
        self.assertEqual(plan.line_ids.mercado, 'proyectos_industrial')
        self.assertAlmostEqual(plan.amount_proyectos, 750.0, places=2)
        self.assertAlmostEqual(plan.amount_linea, 0.0, places=2)

    def test_03_enviar_congela_y_volver_a_armar_conserva_lo_manual(self):
        plan = self._build()
        manual = self.env['qb.sales.month.plan.line'].create({
            'plan_id': plan.id, 'product_id': self.product.id, 'mercado': 'confeccion', 'qty': 10.0,
            'price_input': 2.0})
        plan.action_qb_build()
        self.assertIn(manual, plan.line_ids, "Lo capturado a mano se conserva al volver a armar")
        self.assertEqual(len(plan.line_ids), 2)
        action = plan.action_qb_send()
        self.assertEqual(plan.state, 'enviado')
        self.assertEqual(action['res_model'], 'mail.compose.message')
        salesman = self.env['res.users'].create({
            'name': 'Vendedor mes', 'login': 'vendedor_mes',
            'group_ids': [(6, 0, [self.env.ref('sales_team.group_sale_salesman').id,
                                  self.env.ref('quimibond_sgi.group_sgi_user').id])]})
        with self.assertRaises(UserError):
            manual.with_user(salesman).qty = 20.0

    def test_04_vendedor_solo_confeccion(self):
        plan = self._build()
        salesman = self.env['res.users'].create({
            'name': 'Vendedor conf', 'login': 'vendedor_conf',
            'group_ids': [(6, 0, [self.env.ref('sales_team.group_sale_salesman').id,
                                  self.env.ref('quimibond_sgi.group_sgi_user').id])]})
        Line = self.env['qb.sales.month.plan.line'].with_user(salesman)
        conf = Line.create({'plan_id': plan.id, 'product_id': self.product.id, 'mercado': 'confeccion',
                            'qty': 5.0})
        self.assertEqual(conf.mercado, 'confeccion')
        with self.assertRaises(AccessError):
            plan.line_ids.filtered(lambda l: l.mercado == 'industrial').with_user(salesman).qty = 1.0
        with self.assertRaises(UserError):
            plan.with_user(salesman).rate = 20.0

    def test_05_botones_de_encabezado_con_ids(self):
        """3.14.2: los botones del encabezado de una lista reciben los ids de la lista."""
        Demand = self.env['qb.demand.line']
        Demand.action_qb_rebuild()
        rows = Demand.search([], limit=3)
        self.assertEqual(rows.action_qb_rebuild_button()['tag'], 'reload')
        checks = self.env['qb.price.check'].search([], limit=2)
        self.assertEqual(checks.action_open_wizard()['res_model'], 'qb.price.check.wizard')

    def _activity(self, plan):
        return self.env['mail.activity'].search([('summary', '=', "Precios que faltan en la lista (%s)" % plan.name)])

    def test_06_precio_de_otro_mes_y_lo_que_falta_se_pide_a_ventas(self):
        """3.16.2: sin renglón del presupuesto en el mes, el precio del mes más cercano del
        presupuesto. 3.16.5: sin presupuesto ni lista, el renglón queda sin precio y se le pide a
        Ventas que lo dé de alta en la lista (el último facturado va solo de referencia)."""
        otro = self.env['product.product'].create({
            'name': 'Tela otro mes', 'default_code': 'WMES170', 'type': 'consu', 'uom_id': self.uom_m.id})
        facturado = self.env['product.product'].create({
            'name': 'Tela facturada', 'default_code': 'WMES180', 'type': 'consu', 'uom_id': self.uom_m.id})
        self.env['sgi.sales.budget.line'].sudo().with_context(sgi_bypass_lock=True).create({
            'budget_id': self.budget.id, 'product_id': otro.id, 'partner_id': self.client.id,
            'mercado': 'industrial', 'date': date(2071, 2, 1), 'uom_id': self.uom_m.id, 'qty_budget': 1.0,
            'price_input': 7.0, 'price_currency_id': self.env.company.currency_id.id})
        income = self.env['account.account'].search([('account_type', '=', 'income')], limit=1)
        move = self.env['account.move'].create({
            'move_type': 'out_invoice', 'partner_id': self.client.id, 'invoice_date': date(2071, 1, 15),
            'invoice_line_ids': [(0, 0, {'product_id': facturado.id, 'quantity': 10.0, 'price_unit': 4.5,
                                         'account_id': income.id, 'tax_ids': [(6, 0, [])]})]})
        move.action_post()
        Forecast = self.env['qb.forecast.line']
        for product in (otro, facturado):
            Forecast.create({'partner_id': self.client.id, 'product_id': product.id, 'week': date(2071, 5, 18),
                             'qty_origen': 10.0, 'mercado': 'industrial'})
        plan = self._build()
        line_otro = plan.line_ids.filtered(lambda l: l.product_id == otro)
        line_fact = plan.line_ids.filtered(lambda l: l.product_id == facturado)
        self.assertEqual((line_otro.price_input, line_otro.price_origen), (7.0, 'presupuesto'))
        self.assertEqual(line_fact.price_input, 0.0, "No se toma de la factura")
        activity = self._activity(plan)
        self.assertEqual(len(activity), 1, "Una actividad por cliente")
        self.assertIn('WMES180', activity.note)
        self.assertIn('4.50', activity.note, "El último facturado va de referencia")
        # Volver a completar no duplica la actividad; un precio que vino de factura se vuelve a evaluar.
        line_fact.write({'price_input': 4.5, 'price_origen': 'factura'})
        plan.action_qb_fill_prices()
        self.assertEqual(line_fact.price_input, 0.0)
        self.assertEqual(line_otro.price_input, 7.0)
        self.assertEqual(len(self._activity(plan)), 1)

    def test_07_referencia_de_la_misma_tela_facturada_en_kilos(self):
        """3.16.4/3.16.5: sin factura del mismo código, la referencia para Ventas es la última
        factura al cliente de la misma tela en otro código (en kilos)."""
        metros = self.env['product.product'].create({
            'name': 'Tela metros', 'default_code': 'WMES190', 'type': 'consu', 'uom_id': self.uom_m.id})
        metros.write({'qb_m_por_kg': 5.0, 'qb_conv_origen': 'codigo'})
        kilos = self.env['product.product'].create({
            'name': 'Tela kilos', 'default_code': 'IWMES190', 'type': 'consu',
            'uom_id': self.env.ref('uom.product_uom_kgm').id})
        kilos.qb_articulo_id = metros
        income = self.env['account.account'].search([('account_type', '=', 'income')], limit=1)
        move = self.env['account.move'].create({
            'move_type': 'out_invoice', 'partner_id': self.client.id, 'invoice_date': date(2071, 3, 10),
            'invoice_line_ids': [(0, 0, {'product_id': kilos.id, 'quantity': 50.0, 'price_unit': 20.0,
                                         'account_id': income.id, 'tax_ids': [(6, 0, [])]})]})
        move.action_post()
        self.env['qb.forecast.line'].create({'partner_id': self.client.id, 'product_id': metros.id,
                                             'week': date(2071, 5, 18), 'qty_origen': 100.0,
                                             'mercado': 'industrial'})
        plan = self._build()
        line = plan.line_ids.filtered(lambda l: l.product_id == metros)
        self.assertEqual(line.price_input, 0.0)
        note = self._activity(plan).note
        self.assertIn('IWMES190', note)
        self.assertIn('por kg', note)

    def test_08_contra_el_presupuesto_anual_por_mercado(self):
        """3.35.0 (Jose, 24-nov): el mes junto a lo que el anual aprobado traía para el mes, por
        mercado, con su diferencia (ficha, PDF y correo a Dirección)."""
        plan = self._build()
        self.assertAlmostEqual(plan.amount_annual, 3.0, places=2)
        self.assertAlmostEqual(plan.amount_annual_diff, 747.0, places=2)
        self.env.flush_all()
        plan.invalidate_recordset(['compare_ids'])
        row = plan.compare_ids
        self.assertEqual(len(row), 1)
        self.assertEqual(row.mercado, 'industrial')
        self.assertAlmostEqual(row.amount_annual, 3.0, places=2)
        self.assertAlmostEqual(row.amount_plan, 750.0, places=2)
        self.assertAlmostEqual(row.amount_diff, 747.0, places=2)
        self.assertAlmostEqual(row.diff_pct, 24900.0, places=1)
        pdf, _fmt = self.env['ir.actions.report']._render_qweb_html(
            'quimibond_ventas_presupuesto.action_report_sales_month_plan', plan.ids)
        self.assertIn(b"Contra el presupuesto anual", pdf)
        rows, total, has_annual = plan._qb_compare_report()
        self.assertTrue(has_annual)
        self.assertEqual([r['label'] for r in rows], ["Industrial"])
        self.assertEqual((rows[0]['annual'], rows[0]['plan'], rows[0]['diff'], rows[0]['pct']),
                         ("3", "750", "747", "24900.0 %"))
        self.assertEqual(total['pct'], "24900.0 %")
        self.assertIn(b"24900.0 %", pdf)
        action = plan.action_qb_send()
        self.assertIn("Presupuesto anual del mes: 3", str(action['context']['default_body']))

    def test_09_mercado_que_el_anual_no_trae_no_se_compara(self):
        """3.36.0 (Jose, 25-nov): la REV2 de 2026 no trae Industrial en noviembre. Un mercado sin
        renglones en el anual del mes sale «El anual no trae este mes» y no entra a la diferencia."""
        plan = self._build()
        conf_line = self.env['qb.sales.month.plan.line'].create({
            'plan_id': plan.id, 'product_id': self.product.id, 'mercado': 'confeccion', 'qty': 10.0,
            'price_input': 2.0, 'price_currency_id': self.env.company.currency_id.id})
        self.assertTrue(conf_line.amount)
        self.assertAlmostEqual(plan.amount_annual, 3.0, places=2)
        self.assertAlmostEqual(plan.amount_annual_diff, 747.0, places=2, msg="Solo Industrial, que el anual trae")
        self.assertAlmostEqual(plan.amount_no_annual, conf_line.amount, places=2)
        self.env.flush_all()
        plan.invalidate_recordset(['compare_ids'])
        conf = plan.compare_ids.filtered(lambda r: r.mercado == 'confeccion')
        self.assertEqual(conf.annual_note, "El anual no trae este mes")
        self.assertFalse(conf.amount_diff)
        rows, total, _has = plan._qb_compare_report()
        by_label = {r['label']: r for r in rows}
        self.assertEqual(by_label["Confección"]['annual'], "El anual no trae este mes")
        self.assertEqual(by_label["Confección"]['diff'], '')
        self.assertEqual((total['plan'], total['diff']), ("750", "747"))
        action = plan.action_qb_send()
        self.assertIn("mercados por %s del mes" % '{:,.0f}'.format(conf_line.amount),
                      str(action['context']['default_body']))

    def test_10_mes_por_fecha_de_entrega(self):
        """3.37.0: una entrega de los primeros días del mes cuya semana empieza el mes anterior es del mes de
        su fecha de entrega (ContiTech: 2-dic en la semana del lunes 30-nov). Sin fecha, cuenta el lunes."""
        Forecast = self.env['qb.forecast.line']
        product = self.env['product.product'].create({
            'name': 'Tela entrega', 'default_code': 'WENT160', 'type': 'consu', 'uom_id': self.uom_m.id})
        con_fecha = Forecast.create({'partner_id': self.client.id, 'product_id': product.id,
                                     'week': date(2071, 4, 27), 'delivery_date': date(2071, 5, 1),
                                     'qty_origen': 40.0, 'mercado': 'industrial'})
        # Otra planta: una sola semana por cliente, planta, producto y semana (qb_forecast_line_line_uniq).
        sin_fecha = Forecast.create({'partner_id': self.client.id, 'product_id': product.id, 'plant': 'Planta 2',
                                     'week': date(2071, 4, 27), 'qty_origen': 7.0, 'mercado': 'industrial'})
        self.assertEqual(con_fecha.month, date(2071, 5, 1))
        self.assertEqual(sin_fecha.month, date(2071, 4, 1))
        plan = self._build()
        line = plan.line_ids.filtered(lambda l: l.product_id == product)
        self.assertAlmostEqual(line.qty_forecast, 40.0, places=2,
                               msg="Entra la entrega del 1-may; la de la semana del 27-abr sin fecha no")
        con_fecha.delivery_date = date(2071, 4, 30)
        self.assertEqual(con_fecha.month, date(2071, 4, 1), "Cambiar la fecha de entrega cambia el mes")
