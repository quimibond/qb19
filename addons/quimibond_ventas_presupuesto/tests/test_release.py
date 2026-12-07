# -*- coding: utf-8 -*-
"""Releases de clientes: leer, confirmar la parte y aplicar al pronóstico vigente
(qb.forecast.line, 3.0.0). El release ya no escribe en el Programa Maestro.

Release inventado con el layout de Lear (sin datos reales)."""
import base64
from datetime import date, timedelta

from odoo.exceptions import UserError
from odoo.tests import TransactionCase, tagged
from odoo.tools import mute_logger

LEAR_TEXT = "\n".join([
    "                     SUPPLIER SCHEDULE / MATERIAL RELEASE",
    "   Supplier: 9ZZZ0001 Ship-To: 9900",
    "    Release ID: 000901 Release Date: 12/17/40",
    "Purchase Order: 7000001 Buyer: ZZ01",
    "   Item Number: LX00000001AA UM: MT In Transit Qty: 0",
    "               BACK SCRIM PES/100        Receipt Date: 12/10/40 10:00",
    "               IH LAMINATED 62\"          Receipt Qty: 100",
    "                                               Cum Received: 1,000",
    "                                       Packing Slip/Shipper: INV/2040/12/0001",
    "Interval Date Time Reference Q Req Qty Cum Req Qty Net Req Qty",
    "         Prior 0 1,000",
    "Weekly 12/17/40 P 100 1,100 100",
    "         12/24/40 P 200 1,300 200",
    "         12/31/40 P 300 1,600 300",
    "         01/07/41 P 400 2,000 400",
    "Fab Authorization Cum Qty: 1,300 Thru: 12/24/40",
    "Raw Authorization Cum Qty: 2,000 Thru: 01/07/41",
])


@tagged('post_install', '-at_install')
class TestRelease(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.uom_m = cls.env.ref('uom.product_uom_meter')
        cls.team = cls.env['crm.team'].create({'name': 'Industrial release test'})
        cls.customer = cls.env['res.partner'].create(
            {'name': 'Cliente Release E1a', 'is_company': True})
        cls.product = cls.env['product.product'].create({
            'name': 'Tela release', 'default_code': 'ZZR045Q22JNT160',
            'type': 'consu', 'uom_id': cls.uom_m.id, 'sale_ok': True})
        cls.profile = cls.env['qb.release.profile'].create({
            'partner_id': cls.customer.id, 'team_id': cls.team.id,
            'reader': 'lear_aiag', 'firm_rule': 'fab_auth',
        })

    def _release(self, text=LEAR_TEXT):
        return self.env['qb.release'].create({
            'profile_id': self.profile.id,
            'file': base64.b64encode(text.encode()),
            'filename': 'QUIMIBOND.txt',
        })

    def _confirm_part(self):
        part = self.env['qb.customer.part'].search([
            ('partner_id', '=', self.customer.id),
            ('customer_part', '=', 'LX00000001AA')])
        part.write({'product_id': self.product.id})
        part.action_confirm()
        return part

    def test_01_read_creates_parts_lines_and_catalog(self):
        release = self._release()
        release.action_read()
        self.assertEqual(release.state, 'leido')
        self.assertEqual(release.release_ref, '000901')
        self.assertEqual(release.release_date, date(2040, 12, 17))
        self.assertEqual(release.version, 1)
        self.assertEqual(len(release.part_ids), 1)
        self.assertEqual(len(release.line_ids), 4)
        part = release.part_ids
        self.assertEqual(part.cum_received, 1000)
        self.assertEqual(part.fab_auth_date, date(2040, 12, 24))
        # La parte nueva entra al catálogo sin confirmar; detiene la aplicación.
        self.assertEqual(release.unmapped_count, 1)
        zones = release.line_ids.sorted('date_customer').mapped('zone')
        self.assertEqual(zones, ['firme', 'firme', 'materia_prima', 'materia_prima'])

    def test_02_unreadable_goes_to_review(self):
        release = self._release("esto no es un release")
        release.action_read()
        self.assertEqual(release.state, 'por_revisar')
        self.assertTrue(release.error_reason)
        self.assertFalse(release.part_ids)

    def test_03_apply_needs_review_and_confirmed_part(self):
        release = self._release()
        release.action_read()
        with self.assertRaises(UserError):
            release.action_apply()  # no revisado
        release.action_mark_reviewed()
        with self.assertRaises(UserError):
            release.action_apply()  # parte sin confirmar
        self._confirm_part()
        release.action_apply()
        self.assertEqual(release.state, 'aplicado')


    def _forecast(self, **domain):
        dom = [('partner_id', '=', self.customer.id)] + [(k, '=', v) for k, v in domain.items()]
        return self.env['qb.forecast.line'].search(dom)

    def test_04_apply_writes_forecast_lines_and_replaces_previous(self):
        first = self._release()
        first.action_read()
        self._confirm_part()
        first.action_mark_reviewed()
        first.action_apply()
        lines = self._forecast()
        self.assertEqual({ln.week: ln.qty_venta for ln in lines},
                         {date(2040, 12, 17): 100, date(2040, 12, 24): 200,
                          date(2040, 12, 31): 300, date(2041, 1, 7): 400},
                         "Una línea por semana, sin partir por año.")
        self.assertEqual(set(lines.mapped('origen')), {'release'})
        self.assertEqual(lines.release_id, first)
        self.assertEqual(set(lines.mapped('customer_part')), {'LX00000001AA'})
        self.assertFalse(self.env['sgi.sales.budget'].search([
            ('kind', '=', 'pronostico'), ('partner_id', '=', self.customer.id)]),
            "Ya no crea documentos de pronóstico por año.")
        self.assertEqual(len(self.env['qb.forecast.change'].search([
            ('release_id', '=', first.id)])), 4, "Cada semana nueva queda en la bitácora.")

        # Segundo release: ya no trae la semana del 31-dic y cambia otra.
        second_text = LEAR_TEXT.replace("Release ID: 000901", "Release ID: 000902") \
            .replace("12/31/40 P 300 1,600 300", "") \
            .replace("12/24/40 P 200 1,300 200", "12/24/40 P 250 1,350 250")
        second = self._release(second_text)
        second.action_read()
        self.assertEqual(second.version, 2)
        self.assertEqual(second.previous_id, first)
        second.action_mark_reviewed()
        second.action_apply()
        self.assertEqual(first.state, 'reemplazado')
        lines = self._forecast()
        self.assertEqual({ln.week: ln.qty_venta for ln in lines},
                         {date(2040, 12, 17): 100, date(2040, 12, 24): 250,
                          date(2041, 1, 7): 400}, "La semana que ya no viene se quita.")
        self.assertEqual(lines.release_id, second)
        removed = self.env['qb.forecast.change'].search([
            ('partner_id', '=', self.customer.id), ('week', '=', date(2040, 12, 31)),
            ('qty_after', '=', 0)])
        self.assertTrue(removed, "La semana quitada queda en la bitácora.")

    def test_08_apply_reemplaza_la_misma_tela_en_otro_codigo(self):
        """3.15.1: el Excel traía la tela en metros (W…) y el release en kilos (IW…): misma tela,
        la semana se reemplaza y no se suma (producción, Shawmut W45, 9-nov)."""
        en_metros = self.env['product.product'].create({
            'name': 'Tela release en metros', 'default_code': 'ZZRW045Q22JNT160', 'type': 'consu',
            'uom_id': self.uom_m.id})
        self.product.qb_articulo_id = en_metros
        Line = self.env['qb.forecast.line']
        excel = Line.create({'partner_id': self.customer.id, 'product_id': en_metros.id,
                             'week': date(2040, 12, 17), 'qty_origen': 999.0, 'origen': 'excel'})
        stale = Line.create({'partner_id': self.customer.id, 'product_id': en_metros.id,
                             'week': date(2040, 12, 31) + timedelta(weeks=2), 'qty_origen': 5.0,
                             'origen': 'excel'})
        release = self._release()
        release.action_read()
        self._confirm_part()
        release.action_mark_reviewed()
        release.action_apply()
        lines = self._forecast()
        self.assertEqual(len(lines.filtered(lambda l: l.week == date(2040, 12, 17))), 1,
                         "Una sola semana: la del release reemplaza a la del Excel")
        self.assertEqual(excel.product_id, self.product)
        self.assertEqual(excel.qty_venta, 100)
        self.assertEqual(excel.origen, 'release')
        self.assertFalse(stale.exists(), "La semana de esa tela que el release ya no trae se quita")

    def test_06_apply_keeps_weeks_before_the_release_and_other_plants(self):
        Line = self.env['qb.forecast.line']
        old = Line.create({'company_id': self.env.company.id, 'partner_id': self.customer.id,
                           'product_id': self.product.id, 'week': date(2040, 12, 10),
                           'qty_origen': 50, 'origen': 'captura'})
        other_plant = Line.create({'company_id': self.env.company.id, 'partner_id': self.customer.id,
                                   'plant': 'Otra planta', 'product_id': self.product.id,
                                   'week': date(2040, 12, 31), 'qty_origen': 70, 'origen': 'excel'})
        release = self._release()
        release.action_read()
        self._confirm_part()
        release.action_mark_reviewed()
        release.action_apply()
        self.assertTrue(old.exists(), "Las semanas anteriores al release no se tocan.")
        self.assertEqual(other_plant.qty_venta, 70, "Otra planta del cliente no se toca.")
        self.assertEqual(len(self._forecast(plant=False)), 5)

    def test_07_profile_per_plant(self):
        self.profile.plant = 'Silao'
        other = self.env['qb.release.profile'].create({
            'partner_id': self.customer.id, 'plant': 'Tennessee', 'team_id': self.team.id,
            'reader': 'lear_aiag', 'firm_rule': 'fab_auth'})
        self.assertIn('Tennessee', other.name)
        with self.assertRaises(Exception), mute_logger('odoo.sql_db'):
            with self.env.cr.savepoint():
                self.env['qb.release.profile'].create({
                    'partner_id': self.customer.id, 'plant': 'Tennessee', 'team_id': self.team.id,
                    'reader': 'lear_aiag', 'firm_rule': 'fab_auth'})
        release = self._release()
        release.action_read()
        self._confirm_part()
        release.action_mark_reviewed()
        release.action_apply()
        self.assertEqual(set(self._forecast().mapped('plant')), {'Silao'})

    def test_07b_planta_y_parte_del_catalogo_con_direccion(self):
        """3.38.0 (Jose, 30-nov): con dirección de entrega y planta en el perfil, la línea recibe las dos
        (FXI Juárez quedaba sin planta) y se liga a la parte del catálogo; las líneas viejas sin planta se
        reemplazan, no se duplican."""
        ship = self.env['res.partner'].create({'name': 'Planta Juárez E1a', 'parent_id': self.customer.id,
                                               'type': 'delivery'})
        self.profile.write({'ship_to_id': ship.id, 'plant': 'CLIENTE CD JUAREZ'})
        Line = self.env['qb.forecast.line']
        old = Line.create({'company_id': self.env.company.id, 'partner_id': self.customer.id,
                           'ship_to_id': ship.id, 'product_id': self.product.id, 'week': date(2040, 12, 24),
                           'qty_origen': 5, 'origen': 'release'})
        release = self._release()
        release.action_read()
        part = self._confirm_part()
        release.action_mark_reviewed()
        release.action_apply()
        lines = self._forecast(ship_to_id=ship.id)
        self.assertEqual(len(lines), 4, "Una línea por semana, sin duplicar la vieja sin planta")
        self.assertEqual(set(lines.mapped('plant')), {'CLIENTE CD JUAREZ'})
        self.assertEqual(lines.customer_part_id, part)
        self.assertTrue(old.exists(), "La línea vieja se reutiliza")
        self.assertEqual(old.plant, 'CLIENTE CD JUAREZ')
        self.assertEqual(old.qty_venta, 200)

    def test_07c_captura_liga_la_parte_del_catalogo(self):
        """3.38.0: la captura y el Excel ligan la parte por cliente + parte o, sin parte, por cliente + producto
        si una sola parte del cliente es ese producto."""
        Catalog = self.env['qb.customer.part']
        part = Catalog.create({'partner_id': self.customer.id, 'customer_part': '4010670',
                               'product_id': self.product.id, 'customer_uom': 'MT'})
        part.action_confirm()
        Line = self.env['qb.forecast.line']
        base = {'company_id': self.env.company.id, 'partner_id': self.customer.id,
                'product_id': self.product.id, 'qty_origen': 10, 'origen': 'captura'}
        by_text = Line.create(dict(base, week=date(2040, 12, 17), customer_part=' 4010670 '))
        self.assertEqual(by_text.customer_part_id, part)
        self.assertEqual(by_text.customer_part, '4010670', "El texto sale del catálogo")
        by_product = Line.create(dict(base, week=date(2040, 12, 24)))
        self.assertEqual((by_product.customer_part_id, by_product.customer_part), (part, '4010670'))
        unknown = Line.create(dict(base, week=date(2040, 12, 31), customer_part='OTRA'))
        self.assertFalse(unknown.customer_part_id, "Una parte que no está en el catálogo no se liga")
        unknown.customer_part = '4010670'
        self.assertEqual(unknown.customer_part_id, part, "Corregir la parte la liga")
        other = Catalog.create({'partner_id': self.customer.id, 'customer_part': '4010670L',
                                'product_id': self.product.id, 'customer_uom': 'MT'})
        other.action_confirm()
        ambiguous = Line.create(dict(base, week=date(2041, 1, 7)))
        self.assertFalse(ambiguous.customer_part_id, "Dos partes del mismo producto: no se adivina")
        ambiguous.customer_part_id = other
        self.assertEqual(ambiguous.customer_part, '4010670L', "Elegir la parte del catálogo llena el texto")

    def test_05_delivery_basis_moves_week(self):
        self.profile.write({'date_basis': 'entrega', 'transit_days': 3})
        release = self._release()
        release.action_read()
        line = release.line_ids.filtered(lambda ln: ln.date_customer == date(2040, 12, 17))
        self.assertEqual(line.date_ship, date(2040, 12, 14))
        self.assertEqual(line.week, date(2040, 12, 10))

    def test_15_queda_en_la_unidad_del_cliente(self):
        """3.31.0: el release en metros (Lear, UM: MT) de una tela que se vende en kilos queda en metros;
        los kilos van en su columna. Cambiar solo la unidad convierte el número, no lo reinterpreta
        (producción, Lear, 20-nov: 37 semanas en kilos pasaron a «metros» con el mismo número)."""
        en_kilos = self.env['product.product'].create({
            # Código válido de la nomenclatura (dos letras): de él sale el rendimiento.
            'name': 'Tela release en kilos', 'default_code': 'IZR045Q22JNT160', 'type': 'consu',
            'uom_id': self.env.ref('uom.product_uom_kgm').id, 'sale_ok': True})
        en_kilos.action_qb_actualizar_articulo()
        m_por_kg = en_kilos.qb_m_por_kg
        self.assertTrue(m_por_kg, "El rendimiento sale del código (45 g/m², 160 cm)")
        release = self._release()
        release.action_read()
        part = self.env['qb.customer.part'].search([
            ('partner_id', '=', self.customer.id), ('customer_part', '=', 'LX00000001AA')])
        part.write({'product_id': en_kilos.id})
        part.action_confirm()
        release.action_mark_reviewed()
        release.action_apply()
        week = self._forecast().filtered(lambda l: l.week == date(2040, 12, 17))
        self.assertEqual(week.uom_origen, 'm')
        self.assertAlmostEqual(week.qty_origen, 100.0, places=3)
        self.assertAlmostEqual(week.qty_m, 100.0, places=2)
        self.assertAlmostEqual(week.qty_kg, 100.0 / m_por_kg, places=2)
        self.assertAlmostEqual(week.qty_release, week.qty_venta, places=2)
        self.assertFalse(week.ajustado)

        kilos = week.qty_venta
        week.write({'uom_origen': 'yd'})
        self.assertAlmostEqual(week.qty_origen, 100.0 / 0.9144, places=2)
        self.assertAlmostEqual(week.qty_venta, kilos, places=2, msg="La cantidad no cambia, solo cómo se ve")
        self.assertFalse(week.ajustado)
        week.write({'uom_origen': False})
        self.assertAlmostEqual(week.qty_origen, kilos, places=2)

        week.write({'qty_origen': 200.0, 'uom_origen': 'm'})
        self.assertTrue(week.ajustado, "Cantidad y unidad juntas sí es un ajuste")
        week.action_qb_volver_release()
        self.assertEqual(week.uom_origen, 'm')
        self.assertAlmostEqual(week.qty_origen, 100.0, places=2)
        self.assertFalse(week.ajustado)

    def test_16_manda_la_unidad_del_catalogo(self):
        """3.31.1: si Ventas corrige la unidad del catálogo (Saltillo imprime MTR en el WJ060 y pide en
        yardas, 23-nov), el pronóstico queda en esa unidad, no en la que trae impresa el release."""
        release = self._release()
        release.action_read()
        self._confirm_part()
        catalog = release.part_ids.catalog_part_id
        catalog.write({'customer_uom': 'yd'})
        catalog.action_confirm()  # cambiar la unidad quita la confirmación
        release.action_mark_reviewed()
        release.action_apply()
        week = self._forecast().filtered(lambda l: l.week == date(2040, 12, 17))
        self.assertEqual(week.uom_origen, 'yd')
        self.assertAlmostEqual(week.qty_origen, 100.0, places=2)
        self.assertAlmostEqual(week.qty_m, 91.44, places=2)

    # --- 3.17.0: ajustes de Ventas sobre el release (Jose, 18-nov) -----------------
    def _apply(self, text=LEAR_TEXT):
        release = self._release(text)
        release.action_read()
        if not self.env['qb.customer.part'].search([
                ('partner_id', '=', self.customer.id), ('customer_part', '=', 'LX00000001AA'),
                ('state', '=', 'confirmado')]):
            self._confirm_part()
        release.action_mark_reviewed()
        release.action_apply()
        return release

    def _week(self, day):
        return self._forecast().filtered(lambda l: l.week == day)

    def test_09_el_siguiente_release_conserva_el_ajuste_de_ventas(self):
        self._apply()
        week = self._week(date(2040, 12, 24))
        self.assertEqual((week.qty_release, week.ajustado), (200, False))
        week.write({'qty_origen': 180.0})
        self.assertTrue(week.ajustado)
        self.assertEqual(week.qty_diferencia, -20)
        change = self.env['qb.forecast.change'].search([('line_id', '=', week.id)], limit=1)
        self.assertIn("Ajuste de Ventas", change.note)

        # Mismo número del cliente: el ajuste se queda y no hay aviso.
        self._apply(LEAR_TEXT.replace("Release ID: 000901", "Release ID: 000902"))
        self.assertEqual((week.qty_venta, week.qty_release, week.release_cambio), (180, 200, False))

        # El cliente cambia: el ajuste se queda, «Pide el cliente» se actualiza y la semana se marca.
        third = self._apply(LEAR_TEXT.replace("Release ID: 000901", "Release ID: 000903")
                            .replace("12/24/40 P 200 1,300 200", "12/24/40 P 260 1,360 260"))
        self.assertEqual((week.qty_venta, week.qty_release, week.release_cambio), (180, 260, True))
        self.assertEqual(week.release_id, third)
        self.assertEqual(self._week(date(2040, 12, 17)).qty_venta, 100, "Lo no ajustado sigue al release")

        week.action_qb_conservar_ajuste()
        self.assertFalse(week.release_cambio)
        week.action_qb_volver_release()
        self.assertEqual((week.qty_venta, week.ajustado), (260, False))

    def test_10_ajuste_en_cero_y_semana_que_el_release_ya_no_trae(self):
        self._apply()
        Line = self.env['qb.forecast.line']
        week = self._week(date(2040, 12, 31))
        cell = [('partner_id', '=', self.customer.id), ('plant', '=', False),
                ('product_id', '=', self.product.id), ('uom_origen', '=', 'm'),
                ('week_id', '=', week.week_id.id)]
        Line.grid_update_cell(cell, 'qty_origen', -300.0)
        self.assertTrue(week.exists(), "En la matriz, una semana del release en cero no se quita")
        self.assertEqual((week.qty_venta, week.ajustado), (0, True))

        self._apply(LEAR_TEXT.replace("Release ID: 000901", "Release ID: 000902")
                    .replace("12/31/40 P 300 1,600 300", ""))
        self.assertTrue(week.exists(), "La semana ajustada que el release ya no trae se queda")
        self.assertEqual((week.qty_release, week.release_cambio), (0, True))
        week.action_qb_volver_release()
        self.assertFalse(week.exists(), "Volver al release quita lo que el cliente ya no pide")

    # --- 3.18.0: reglas del perfil al aplicar (Jose, 19-nov) -----------------------
    @staticmethod
    def _lear_text(weeks, ref='000950'):
        """Release con el layout de Lear para las semanas dadas [(lunes, cantidad)]."""
        fmt = lambda d: d.strftime('%m/%d/%y')  # noqa: E731
        rows, cum = [], 1000
        for index, (day, qty) in enumerate(weeks):
            cum += qty
            rows.append("%s %s P %d %d %d" % ("Weekly" if index == 0 else "        ", fmt(day), qty, cum, qty))
        return "\n".join(LEAR_TEXT.split("\n")[:10]).replace("000901", ref).replace(
            "12/17/40", fmt(weeks[0][0])) + "\n         Prior 0 1,000\n" + "\n".join(rows) + "\n" + \
            "Fab Authorization Cum Qty: %d Thru: %s\n" % (cum, fmt(weeks[-1][0])) + \
            "Raw Authorization Cum Qty: %d Thru: %s" % (cum, fmt(weeks[-1][0]))

    def _terms(self, vals):
        return self.env['qb.delivery.terms'].create(dict(vals, partner_id=self.customer.id))

    def test_11_semanas_congeladas_y_redondeo_a_rollos(self):
        from odoo import fields as odoo_fields
        today = odoo_fields.Date.context_today(self.env.user)
        w0 = today - timedelta(days=today.weekday())
        weeks = [w0 + timedelta(weeks=i) for i in range(5)]
        Line = self.env['qb.forecast.line']
        for day, qty in zip(weeks[:3], (100, 200, 300)):
            Line.create({'partner_id': self.customer.id, 'product_id': self.product.id, 'week': day,
                         'qty_origen': qty, 'origen': 'excel'})
        self._terms({'frozen_weeks': 3, 'roll_qty': 200, 'roll_uom': 'm'})
        release = self._release(self._lear_text(list(zip(weeks, (100, 250, 300, 400, 500)))))
        release.action_read()
        self._confirm_part()
        release.action_mark_reviewed()
        release.action_apply()
        by_week = {ln.week: ln for ln in self._forecast()}
        self.assertEqual([by_week[d].qty_venta for d in weeks], [100, 200, 300, 600, 600],
                         "Las congeladas se quedan; +50 a la semana 4 (450) y todo a rollos de 200")
        self.assertEqual(by_week[weeks[1]].qty_release, 250, "Pide el cliente se guarda tal cual")
        self.assertIn("Congelada", by_week[weeks[1]].regla_nota)
        self.assertIn("Recibe +50", by_week[weeks[3]].regla_nota)
        self.assertFalse(by_week[weeks[3]].ajustado, "Lo que hace una regla no es un ajuste de Ventas")

    def _order(self, day, qty):
        from datetime import datetime, time
        order = self.env['sale.order'].create({
            'partner_id': self.customer.id, 'client_order_ref': 'OC-CONGELADA',
            'commitment_date': datetime.combine(day + timedelta(days=2), time(18, 0)),
            'order_line': [(0, 0, {'product_id': self.product.id, 'product_uom_qty': qty})]})
        order.action_confirm()
        return order

    def test_11b_en_las_congeladas_manda_el_pedido(self):
        """3.28.0 (Jose, 19-nov): en una semana congelada con pedido confirmado se queda lo pedido; la
        diferencia con lo que pide el cliente pasa a la semana 4."""
        from odoo import fields as odoo_fields
        today = odoo_fields.Date.context_today(self.env.user)
        w0 = today - timedelta(days=today.weekday())
        weeks = [w0 + timedelta(weeks=i) for i in range(5)]
        Line = self.env['qb.forecast.line']
        for day, qty in zip(weeks[:3], (100, 200, 300)):
            Line.create({'partner_id': self.customer.id, 'product_id': self.product.id, 'week': day,
                         'qty_origen': qty, 'origen': 'excel'})
        self._order(weeks[1], 400)
        self._terms({'frozen_weeks': 3})
        release = self._release(self._lear_text(list(zip(weeks, (100, 250, 300, 400, 500)))))
        release.action_read()
        self._confirm_part()
        release.action_mark_reviewed()
        release.action_apply()
        by_week = {ln.week: ln for ln in self._forecast()}
        self.assertEqual([by_week[d].qty_venta for d in weeks], [100, 400, 300, 250, 500],
                         "La semana 2 se queda con lo pedido (400); -150 se descuentan de la semana 4")
        self.assertIn("Congelada con pedido", by_week[weeks[1]].regla_nota)
        self.assertIn("Descuenta 150", by_week[weeks[3]].regla_nota)

    def test_12_embarques_cada_n_semanas(self):
        from odoo import fields as odoo_fields
        today = odoo_fields.Date.context_today(self.env.user)
        w0 = today - timedelta(days=today.weekday())
        weeks = [w0 + timedelta(weeks=i) for i in range(4, 8)]
        self._terms({'frozen_weeks': 0, 'group_weeks': 2, 'group_start': weeks[0]})
        release = self._release(self._lear_text(list(zip(weeks, (10, 20, 30, 40)))))
        release.action_read()
        self._confirm_part()
        release.action_mark_reviewed()
        release.action_apply()
        by_week = {ln.week: ln.qty_venta for ln in self._forecast()}
        self.assertEqual(by_week, {weeks[0]: 30, weeks[2]: 70}, "Un embarque cada 2 semanas")

    def _apply_mes(self, weeks, ref='000950'):
        release = self._release(self._lear_text(weeks, ref=ref))
        release.action_read()
        if not self.env['qb.customer.part'].search([
                ('partner_id', '=', self.customer.id), ('customer_part', '=', 'LX00000001AA'),
                ('state', '=', 'confirmado')]):
            self._confirm_part()
        release.action_mark_reviewed()
        release.action_apply()
        return release

    def test_12b_embarques_por_mes_calendario(self):
        """3.39.0 (Jose, 1-dic) y 3.40.0 (7-dic, FXI Juárez): las semanas cuya fecha del cliente cae en un mes se
        entregan el último lunes del mes anterior y se embarcan con los 5 días hábiles de adelanto."""
        self.profile.date_basis = 'entrega'
        self._terms({'frozen_weeks': 0, 'group_mode': 'mes', 'month_lead_weeks': 1, 'lead_days': 5})
        may = [date(2040, 5, 7), date(2040, 5, 14), date(2040, 5, 21), date(2040, 5, 28)]
        self._apply_mes(list(zip(may + [date(2040, 6, 4)], (10, 20, 30, 40, 5))))
        lines = {ln.week: ln for ln in self._forecast()}
        self.assertEqual({w: ln.qty_venta for w, ln in lines.items()},
                         {date(2040, 4, 23): 100, date(2040, 5, 21): 5},
                         "Mayo se entrega el 30-abr y sale el 23-abr; junio se entrega el 28-may y sale el 21-may")
        may_line = lines[date(2040, 4, 23)]
        self.assertEqual((may_line.delivery_date, may_line.mes_cubre), (date(2040, 4, 30), date(2040, 5, 1)))
        self.assertEqual(may_line.qty_propuesta, 100)
        self.assertIn("Junta la entrega del 28-05", may_line.regla_nota)

    def test_12d_por_mes_no_duplica_y_propone(self):
        """3.40.0 (Jose, 7-dic): si Ventas ajustó y movió la línea del mes, el siguiente release no crea otra para
        el mismo mes; deja la cantidad nueva como propuesta y «Usar la propuesta del release» la acepta."""
        self.profile.date_basis = 'entrega'
        self._terms({'frozen_weeks': 0, 'group_mode': 'mes', 'month_lead_weeks': 1, 'lead_days': 5})
        may = [date(2040, 5, 7), date(2040, 5, 14), date(2040, 5, 21), date(2040, 5, 28)]
        self._apply_mes(list(zip(may, (10, 20, 30, 40))))
        line = self._forecast()
        self.assertEqual(len(line), 1)
        line.write({'week': date(2040, 4, 30), 'qty_origen': 120.0})
        self.assertTrue(line.ajustado)
        self.assertEqual(line.delivery_date, date(2040, 5, 7), "Mover la semana recorre la entrega")

        self._apply_mes(list(zip(may, (50, 20, 30, 40))), ref='000951')
        self.assertEqual(self._forecast(), line, "No se crea otra línea para mayo")
        self.assertEqual((line.week, line.qty_venta, line.delivery_date), (date(2040, 4, 30), 120, date(2040, 5, 7)))
        self.assertEqual(line.qty_propuesta, 140)
        self.assertTrue(line.propuesta_distinta)
        self.assertTrue(line.release_cambio)
        line.action_qb_volver_release()
        self.assertEqual((line.qty_venta, line.ajustado, line.propuesta_distinta), (140, False, False))

    def test_12e_por_mes_reusa_ajustadas_de_antes(self):
        """3.40.1 (prueba en main, 7-dic): una línea ajustada de antes de 3.40.0 (sin «Mes que cubre», con la fecha
        del cliente) se reutiliza para el embarque de su mes, y no se toma la línea de otro embarque del mes."""
        self.profile.date_basis = 'entrega'
        Line = self.env['qb.forecast.line']
        old_may = Line.create({'partner_id': self.customer.id, 'product_id': self.product.id,
                               'week': date(2040, 5, 14), 'delivery_date': date(2040, 5, 21), 'qty_origen': 70.0})
        old_jun = Line.create({'partner_id': self.customer.id, 'product_id': self.product.id,
                               'week': date(2040, 5, 21), 'delivery_date': date(2040, 6, 4), 'qty_origen': 9.0})
        (old_may | old_jun).with_context(qb_release_apply=True).write({'ajustado': True, 'origen': 'release'})
        self._terms({'frozen_weeks': 0, 'group_mode': 'mes', 'month_lead_weeks': 1, 'lead_days': 5})
        may = [date(2040, 5, 7), date(2040, 5, 14), date(2040, 5, 21), date(2040, 5, 28)]
        self._apply_mes(list(zip(may + [date(2040, 6, 4)], (10, 20, 30, 40, 5))))
        lines = self._forecast()
        self.assertEqual(lines, old_may | old_jun, "No se crean líneas nuevas para mayo ni junio")
        self.assertEqual((old_may.qty_venta, old_may.qty_propuesta, old_may.mes_cubre),
                         (70, 100, date(2040, 5, 1)))
        self.assertEqual((old_jun.week, old_jun.qty_propuesta), (date(2040, 5, 21), 5))

    def test_12c_mover_la_semana_mueve_la_entrega(self):
        """3.39.0: mover a mano la semana recorre la fecha de entrega; no puede quedar antes del embarque."""
        line = self.env['qb.forecast.line'].create({
            'partner_id': self.customer.id, 'product_id': self.product.id, 'week': date(2040, 4, 23),
            'delivery_date': date(2040, 5, 7), 'qty_origen': 100.0})
        line.week = date(2040, 4, 30)
        self.assertEqual(line.delivery_date, date(2040, 5, 14))
        line.write({'week': date(2040, 5, 7), 'delivery_date': date(2040, 5, 10)})
        self.assertEqual(line.delivery_date, date(2040, 5, 10), "Si se capturan las dos, mandan las capturadas")
        with self.assertRaises(UserError):
            line.delivery_date = date(2040, 5, 1)

    def test_13_capacidad_semanal(self):
        from odoo import fields as odoo_fields
        today = odoo_fields.Date.context_today(self.env.user)
        monday = today - timedelta(days=today.weekday()) + timedelta(weeks=30)
        line = self.env['qb.forecast.line'].create({
            'partner_id': self.customer.id, 'product_id': self.product.id, 'week': monday,
            'qty_origen': 1000.0})
        week = line.week_id
        week.capacidad_m = 800
        self.assertGreaterEqual(week.qty_m, 1000)
        self.assertTrue(week.excedida)
        week.capacidad_m = 10 ** 9
        self.assertFalse(week.excedida)

    # --- 3.19.0: condiciones de entrega -----------------------------------------------
    def test_14_condiciones_de_entrega(self):
        terms = self._terms({'roll_qty': 500, 'roll_uom': 'yd', 'buffer_days': 1,
                             'line_ids': [(0, 0, {'product_id': self.product.id, 'roll_qty': 1000,
                                                  'roll_uom': 'm', 'max_splices': 2, 'core': '3" cartón'})]})
        Terms = self.env['qb.delivery.terms']
        self.assertEqual(Terms._qb_for(self.customer, plant='Cualquier planta'), terms,
                         "Sin ficha de la planta, la del cliente")
        self.assertEqual(terms._qb_roll_for(self.product), (1000, 'm'), "El renglón del producto gana")
        otro = self.env['product.product'].create({'name': 'Otra tela', 'type': 'consu', 'uom_id': self.uom_m.id})
        self.assertEqual(terms._qb_roll_for(otro), (500, 'yd'), "Sin renglón, el rollo del cliente")
        terms.closed_qty = True
        self.assertEqual(terms._qb_roll_for(self.product), (0.0, False), "Cantidades cerradas: no redondea")
        monday = date(2040, 12, 17)
        self.assertEqual(terms._qb_delivery_date(date(2040, 12, 20), monday), date(2040, 12, 19),
                         "Sin día de recolección: la del cliente menos el colchón")
        terms.write({'pickup_mode': 'uno',
                     'pickup_day_ids': [(6, 0, self.env.ref('quimibond_ventas_presupuesto.qb_weekday_4').ids)]})
        self.assertEqual(terms._qb_delivery_date(date(2040, 12, 20), monday), date(2040, 12, 21),
                         "Con día de recolección: ese día de la semana de embarque")

    def test_14c_condiciones_de_la_planta_escrita_distinto(self):
        """3.30.0 (Jose, 19-nov): Shawmut Silao, FXI Juárez y Lear tenían condiciones con dirección de entrega
        y el perfil solo con planta; el release no las tomaba."""
        Terms = self.env['qb.delivery.terms']
        ship = self.env['res.partner'].create({'name': 'NAPS-GUANAJUATO', 'parent_id': self.customer.id,
                                               'type': 'delivery'})
        silao = self._terms({'ship_to_id': ship.id, 'plant': 'Silao', 'frozen_weeks': 2})
        self.assertEqual(Terms._qb_for(self.customer, plant='SILAO'), silao)
        self.assertEqual(Terms._qb_for(self.customer), silao, "Una sola condición: esa, aunque no diga planta")
        otra = self._terms({'plant': 'CIUDAD JUAREZ'})
        self.assertEqual(Terms._qb_for(self.customer, plant='CLIENTE CD JUAREZ'), otra)
        self.assertFalse(Terms._qb_for(self.customer), "Dos plantas y el perfil sin planta: ninguna")
        rule = self.env['qb.order.rule'].create({'partner_id': self.customer.id, 'plant': 'LEÓN',
                                                 'company_id': self.env.company.id, 'po_mode': 'manual'})
        self.assertEqual(self.env['qb.order.rule']._qb_rule_for(self.env.company, self.customer, 'Planta Leon'),
                         rule)

    def test_14b_presentacion_de_la_ficha(self):
        """3.26.0: la presentación estándar sale de la ficha de acabado; el cliente solo captura lo distinto."""
        tela = self.env['product.product'].create({'name': 'Tela ficha pres', 'default_code': 'WPRES160',
                                                   'type': 'consu', 'uom_id': self.uom_m.id})
        tejido = self.env['ficha.tecnica.tejido'].create({'articulo': 'CPRES160', 'product_proceso_id': self.env[
            'product.product'].create({'name': 'Crudo pres', 'type': 'consu'}).id})
        self.env['ficha.tecnica.acabado'].create({
            'articulo': 'WPRES160', 'tejido_id': tejido.id, 'product_acabado_id': tela.id,
            'ancho_acabado': 160, 'ancho_acabado_tol': 2, 'ancho_acabado_tol_minus': 2,
            'qb_pres_roll_qty': 800, 'qb_pres_roll_uom': 'm', 'qb_pres_core': '3" cartón',
            'qb_pres_max_splices': 3})
        terms = self._terms({'line_ids': [(0, 0, {'product_id': tela.id})]})
        self.assertEqual(terms._qb_roll_for(tela), (800, 'm'), "Sin rollo del cliente, el de la ficha")
        line = terms.line_ids
        self.assertIn("Ancho 160 ±2", line.spec_text)
        self.assertIn("Rollo 800 m", line.ficha_pres_text)
        self.assertIn("3 empalmes", line.ficha_pres_text)
        terms.roll_qty, terms.roll_uom = 500, 'yd'
        self.assertEqual(terms._qb_roll_for(tela), (500, 'yd'), "El rollo del cliente gana sobre la ficha")
        line.write({'roll_qty': 1000, 'roll_uom': 'yd'})
        self.assertEqual(terms._qb_roll_for(tela), (1000, 'yd'), "El renglón del producto gana sobre todo")


@tagged('post_install', '-at_install')
class TestReleaseGeneric(TransactionCase):
    """3.3.0: lector genérico (Excel/CSV parte × fecha) y «Confirmar sugerencias»."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.uom_m = cls.env.ref('uom.product_uom_meter')
        cls.team = cls.env['crm.team'].create({'name': 'Industrial genérico test'})
        cls.customer = cls.env['res.partner'].create({'name': 'Cliente CSV E1', 'is_company': True})
        cls.product = cls.env['product.product'].create({
            'name': 'Tela genérica', 'default_code': 'ZZG045Q22JNT160', 'type': 'consu',
            'uom_id': cls.uom_m.id, 'sale_ok': True})
        cls.profile = cls.env['qb.release.profile'].create({
            'partner_id': cls.customer.id, 'team_id': cls.team.id, 'plant': 'Silao',
            'reader': 'generic_table', 'generic_uom': 'MT', 'generic_desc_header': 'Description',
            'firm_rule': 'semanas'})

    def _release(self, text, filename='silao.csv'):
        return self.env['qb.release'].create({
            'profile_id': self.profile.id, 'file': base64.b64encode(text.encode()), 'filename': filename})

    def test_01_csv_ancho_lee_confirma_y_aplica(self):
        text = ("Part Number;Description;09/01/2040;16/01/2040\r\n"
                "SIL-1;SCRIM ZZG045Q22JNT160;1,000;500\r\n")
        release = self._release(text)
        release.action_read()
        self.assertEqual(release.state, 'leido', release.error_reason)
        self.assertEqual(release.release_ref, 'silao')
        self.assertEqual(len(release.line_ids), 2)
        part = release.part_ids
        self.assertEqual((part.customer_part, part.customer_uom), ('SIL-1', 'MT'))
        catalog = part.catalog_part_id
        if catalog.product_id != self.product:  # la sugerencia depende de lo que haya en la base
            catalog.write({'product_id': self.product.id})
        self.assertEqual(catalog.state, 'sugerido')
        release.action_confirm_suggestions()
        self.assertEqual(catalog.state, 'confirmado')
        self.assertEqual(release.unmapped_count, 0)
        release.action_mark_reviewed()
        release.action_apply()
        lines = self.env['qb.forecast.line'].search([('release_id', '=', release.id)])
        self.assertEqual({(l.week, l.qty_venta, l.plant) for l in lines},
                         {(date(2040, 1, 9), 1000.0, 'Silao'), (date(2040, 1, 16), 500.0, 'Silao')})

    def test_02_sin_unidad_queda_por_revisar(self):
        self.profile.generic_uom = False
        release = self._release("Part;09/01/2040;16/01/2040\nP-1;1;2\n")
        release.action_read()
        self.assertEqual(release.state, 'por_revisar')
        self.assertIn('unidad', release.error_reason)

    def test_03_archivo_sin_tabla_queda_por_revisar(self):
        release = self._release("hola\nmundo\n")
        release.action_read()
        self.assertEqual(release.state, 'por_revisar')
        self.assertTrue(release.error_reason)

    def test_04_confirmar_sugerencias_sin_nada_que_confirmar(self):
        release = self._release("Part;09/01/2040;16/01/2040\nSIN-PRODUCTO-XYZ;1;2\n")
        release.action_read()
        catalog = release.part_ids.catalog_part_id
        catalog.write({'product_id': False})
        catalog.state = 'sin_producto'
        release.action_confirm_suggestions()
        self.assertEqual(catalog.state, 'sin_producto', "Sin producto no se confirma.")
        self.assertIn('SIN-PRODUCTO-XYZ', release.message_ids[0].body)


WOODBRIDGE_TEXT = """SUPPLIER RELEASE PLANNING SCHEDULE Blanket P/O #: 9100 Release#: 2040306C Date: 12/10/40
Vendor: 999001 Ship To:
Part #: WB000001 Vendor Part #: WB000001 Model Year
Tela prueba Standard Package: 1.00000 MTR
Cum YTD Received: 100.00000
Requirements Unit: MTR
12/17/40 Week Firm 500.00 600.00000 .00 .00
12/24/40 Week Forecast 250.00 850.00000 .00 .00
Fabrication Cum: 850.00000 Material Cum: 850.00000
"""


@tagged('post_install', '-at_install')
class TestReleaseWoodbridge(TransactionCase):
    """3.16.0: lector del PDF de Woodbridge (Saltillo Lamination) y bandeja de releases."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.team = cls.env['crm.team'].create({'name': 'Industrial woodbridge'})
        cls.customer = cls.env['res.partner'].create({'name': 'Cliente Woodbridge', 'is_company': True})
        cls.profile = cls.env['qb.release.profile'].create({
            'partner_id': cls.customer.id, 'team_id': cls.team.id, 'reader': 'woodbridge_pdf',
            'supplier_code': '999001', 'sales_user_id': cls.env.user.id})

    def _release(self, text=WOODBRIDGE_TEXT, profile=None):
        return self.env['qb.release'].create({
            'profile_id': (profile or self.profile).id, 'file': base64.b64encode(text.encode()),
            'filename': 'release.txt'})

    def test_01_lee_oc_unidad_y_semanas(self):
        release = self._release()
        release.action_read()
        self.assertEqual(release.state, 'leido')
        self.assertEqual(release.release_ref, '2040306C')
        part = release.part_ids
        self.assertEqual((part.customer_part, part.customer_po, part.customer_uom), ('WB000001', '9100', 'MTR'))
        self.assertEqual(sorted(part.line_ids.mapped('qty_customer')), [250.0, 500.0])

    def test_02_otra_planta_no_se_lee(self):
        leon = self.env['qb.release.profile'].create({
            'partner_id': self.customer.id, 'plant': 'LEON', 'team_id': self.team.id,
            'reader': 'woodbridge_pdf', 'supplier_code': '999001L'})
        release = self._release(profile=leon)
        release.action_read()
        self.assertEqual(release.state, 'por_revisar', "Un release de Saltillo no se lee en el perfil de León")
        self.assertIn('999001', release.error_reason)

    def test_03_aviso_de_release_sin_revisar(self):
        release = self._release()
        self.env.cr.execute("UPDATE qb_release SET create_date = now() - interval '3 days' WHERE id = %s",
                            (release.id,))
        release.invalidate_recordset(['create_date'])
        Release = self.env['qb.release']
        Release.cron_qb_release_reminders()
        self.assertEqual(len(release.activity_ids), 1)
        Release.cron_qb_release_reminders()
        self.assertEqual(len(release.activity_ids), 1, "La segunda corrida no duplica")
