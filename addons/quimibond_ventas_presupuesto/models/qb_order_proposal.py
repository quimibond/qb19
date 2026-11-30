# -*- coding: utf-8 -*-
"""Pedidos desde el pronóstico (19.0.3.15.0, E3; decisiones de Jose del 9-nov).

**Regla única:** una semana del pronóstico se vuelve pedido cuando está en la **zona a pedido**
(las «Semanas a pedido» de la regla del cliente, desde la semana en curso) **y tiene OC**. Lo
demás sigue como pronóstico (la visión de los periodos siguientes).

**Un pedido por OC y semana de embarque** (cotización), con la OC en «Referencia del cliente» y
la semana como fecha compromiso: así cada entrega tiene su fecha, que es lo que mide el OTIF, y
la Demanda y el consumo del pronóstico ya leen los pedidos por esa fecha.

**De dónde sale la OC** (`qb.order.rule.po_mode`, una regla por cliente y, si hace falta, planta):

- ``release``: la OC de cada semana del pronóstico (TQ-1, Contitech, FXI…); sin OC, no se pide.
- ``abierta``: la OC abierta de la regla, mientras esté vigente (Lear, Shawmut, Saltillo…); si el
  producto tiene su OC abierta en Condiciones de entrega (3.24.0, Zwisstex), esa.
- ``release_sin_oc``: el release es la autorización; la referencia es ``REL-<release>``.
- ``manual``: no se propone; los pedidos se capturan a mano.

La OC del pronóstico se limpia con ``release/oc.py`` (viene del Excel como «6700/PV17173»,
«PO/14792» o con el encabezado «PO»).

**Qué propone por OC, semana y producto:** la cantidad del pronóstico contra la de las
cotizaciones y pedidos abiertos de esa OC y semana: **nuevo**, **aumenta**, **baja** o **sin
cambio**. Un pedido confirmado (producción lo bloquea al confirmar) lo ajusta el **administrador
de ventas** como se hace a mano: se desbloquea, se cambia la cantidad, se vuelve a bloquear y queda
nota en el chatter (3.15.2). Los aumentos vienen marcados; las bajas en confirmados, desmarcadas.
Para otro usuario quedan **por autorizar**. Nunca baja de lo entregado. No se propone: sin precio en la lista del cliente, artículo en desarrollo
o archivado, ni lo que no tiene OC (cada caso queda en la lista con su motivo).

**Facturar sin OC:** con «Exige OC para facturar» en la regla, un pedido cuya referencia es un
release (``REL-…``) no se factura hasta capturar la OC.
"""
from collections import OrderedDict
from datetime import datetime, time, timedelta

from markupsafe import Markup

from odoo import api, fields, models
from odoo.exceptions import UserError

from ..release import plantas
from ..release.oc import separa_oc
from .qb_delivery_terms import WEEKDAYS
from .qb_forecast import DEV_NO_SALE, monday_of

PO_MODES = [
    ('release', "OC en el release"),
    ('abierta', "OC abierta + release"),
    ('release_sin_oc', "Release sin OC"),
    ('manual', "Sin release (OC manual)"),
]
RELEASE_REF_PREFIX = 'REL-'
PROPOSAL_ACTIONS = [
    ('nuevo', "Pedido nuevo"), ('aumenta', "Aumenta"), ('baja', "Baja"),
    ('por_autorizar', "Baja por autorizar"), ('sin_cambio', "Sin cambio"), ('no_entra', "No entra"),
]


class QbOrderRule(models.Model):
    _name = 'qb.order.rule'
    _description = "Cómo pide el cliente (pedidos desde el pronóstico)"
    _inherit = ['mail.thread']
    _order = 'partner_id, plant'

    name = fields.Char(string="Regla", compute='_compute_name', store=True)
    company_id = fields.Many2one('res.company', string="Compañía", required=True, index=True,
                                 default=lambda self: self.env.company)
    partner_id = fields.Many2one('res.partner', string="Cliente", required=True, index=True, tracking=True,
                                 domain="[('is_company', '=', True)]")
    plant = fields.Char(string="Planta", tracking=True,
                        help="Vacío: vale para todas las plantas del cliente. Con planta (como la escribe el "
                             "pronóstico), solo para esa; gana sobre la regla sin planta.")
    po_mode = fields.Selection(PO_MODES, string="Cómo se pide", required=True, default='release', tracking=True)
    open_po = fields.Char(string="OC abierta", tracking=True,
                          help="Solo en «OC abierta + release»: la OC que cubre las entregas del release. Si el cliente "
                               "tiene una OC por producto, va en la presentación de Condiciones de entrega "
                               "(gana sobre esta); vacía = solo esas.")
    open_po_valid_to = fields.Date(string="Vigencia de la OC abierta", tracking=True,
                                   help="Vacío: sin fecha de fin. Vencida, las semanas ya no se proponen.")
    so_weeks = fields.Integer(string="Semanas a pedido", default=4, tracking=True,
                              help="Semanas del pronóstico, desde la semana en curso, que se proponen como pedido.")
    po_required_invoice = fields.Boolean(
        string="Exige OC para facturar", tracking=True,
        help="Un pedido cuya referencia es un release (REL-…) no se factura hasta capturar la OC.")
    note = fields.Text(string="Nota")
    active = fields.Boolean(default=True)

    _partner_plant_uniq = models.Constraint(
        'unique nulls not distinct (company_id, partner_id, plant)',
        "Ya hay una regla de pedido para ese cliente y planta.")

    @api.depends('partner_id', 'plant')
    def _compute_name(self):
        for rule in self:
            rule.name = "%s — %s" % (rule.partner_id.name, rule.plant) if rule.plant else rule.partner_id.name

    @api.model
    def _qb_rule_for(self, company, partner, plant):
        """La regla de la planta si existe; si no, la del cliente sin planta."""
        commercial = partner.commercial_partner_id
        rules = self.search([('company_id', '=', company.id), ('partner_id', '=', commercial.id)])
        # 3.30.0: «SALTILLO LAMINATION LEON» del perfil es «LEÓN» aquí; se compara por palabras.
        index = plantas.elegir(plant, [r.plant or '' for r in rules], commercial.name) if plant else None
        if index is not None:
            return rules[index]
        return rules.filtered(lambda r: not r.plant)[:1]


class SaleOrderForecast(models.Model):
    _inherit = 'sale.order'

    qb_from_forecast = fields.Boolean(string="Desde el pronóstico", readonly=True, copy=False)
    qb_pickup_weekday = fields.Selection(
        WEEKDAYS, string="Día de recolección (pronóstico)", readonly=True, copy=False,
        help="Con varios días de recolección (Lear: martes y viernes), el día de la semana que cubre este "
             "pedido.")
    qb_forecast_week = fields.Date(string="Semana de embarque (pronóstico)", readonly=True, copy=False)

    def _create_invoices(self, *args, **kwargs):
        """Un pedido cuya referencia es un release (sin OC) no se factura si la regla del cliente
        exige la OC para facturar."""
        Rule = self.env['qb.order.rule'].sudo()
        for order in self:
            ref = (order.client_order_ref or '').strip()
            if not ref.upper().startswith(RELEASE_REF_PREFIX):
                continue
            shipping = order.partner_shipping_id
            plant = shipping.name if shipping and shipping != order.partner_id.commercial_partner_id else False
            rule = Rule._qb_rule_for(order.company_id, order.partner_id, plant)
            if rule.po_required_invoice:
                raise UserError(
                    "El pedido %s se creó con el release %s y %s exige la OC para facturar: capture la OC "
                    "en «Referencia del cliente» antes de facturar." % (order.name, ref, order.partner_id.name))
        return super()._create_invoices(*args, **kwargs)


class SaleOrderLineForecast(models.Model):
    _inherit = 'sale.order.line'

    qb_forecast_week = fields.Date(string="Semana del pronóstico", readonly=True, copy=False)
    qb_release_id = fields.Many2one('qb.release', string="Release", readonly=True, copy=False, index=True)
    qb_customer_part = fields.Char(string="Parte del cliente", readonly=True, copy=False)


class QbOrderProposal(models.TransientModel):
    _name = 'qb.order.proposal'
    _description = "Proponer pedidos desde el pronóstico"

    partner_ids = fields.Many2many('res.partner', string="Clientes", domain="[('is_company', '=', True)]",
                                   help="Vacío: todos los clientes con regla de pedido.")
    date_from = fields.Date(string="Desde la semana", required=True,
                            default=lambda self: monday_of(fields.Date.context_today(self)))
    line_ids = fields.One2many('qb.order.proposal.line', 'proposal_id', string="Propuesta")
    count_apply = fields.Integer(string="A aplicar", compute='_compute_counts')
    count_skip = fields.Integer(string="No entran", compute='_compute_counts')

    @api.depends('line_ids.apply', 'line_ids.action')
    def _compute_counts(self):
        for proposal in self:
            proposal.count_apply = len(proposal.line_ids.filtered('apply'))
            proposal.count_skip = len(proposal.line_ids.filtered(lambda l: l.action == 'no_entra'))

    # --- Armado ---------------------------------------------------------------
    def _qb_reference(self, rule, fl, terms=None):
        """(referencia, motivo si no hay) de la semana ``fl`` según el modo de la regla.

        3.24.0: la OC abierta del producto en Condiciones de entrega (un cliente con varias OC
        abiertas, una por producto: Zwisstex) gana sobre la OC abierta de la regla; en «OC en el
        release» y «Release sin OC» se usa cuando la semana no trae OC."""
        oc, _pv = separa_oc(fl.customer_po)
        product_po, expired = (terms or self.env['qb.delivery.terms'])._qb_open_po_for(fl.product_id, fl.week)
        if rule.po_mode == 'manual':
            return '', "El cliente pide a mano (sin release)"
        if expired and not (oc and rule.po_mode != 'abierta'):
            return '', expired
        if rule.po_mode == 'abierta':
            if product_po:
                return product_po, ''
            if not (rule.open_po or '').strip():
                return '', "Sin OC abierta para el producto en Condiciones de entrega"
            if rule.open_po_valid_to and fl.week > rule.open_po_valid_to:
                return '', "La OC abierta %s venció el %s" % (rule.open_po, rule.open_po_valid_to)
            return rule.open_po.strip(), ''
        if oc:
            return oc, ''
        if product_po:
            return product_po, ''
        if rule.po_mode == 'release':
            return '', "La semana no trae OC"
        release = fl.release_id.release_ref or fl.release_id.name
        if release:
            return "%s%s" % (RELEASE_REF_PREFIX, release), ''
        return "%s%s" % (RELEASE_REF_PREFIX, fl.week.isoformat()), ''

    @api.model
    def _qb_week_bounds(self, week):
        start = datetime.combine(week, time.min)
        return start, start + timedelta(days=7)

    def _qb_order_domain(self, company, partner, ref, week, ship_to, prefix=''):
        """Pedidos del cliente con esa OC y semana de embarque (3.16.1):

        - la semana es la del pronóstico (``qb_forecast_week``); solo un pedido sin ella (capturado a
          mano) se reconoce por la fecha compromiso dentro de la semana. La fecha compromiso puede ser
          la de entrega del cliente, días después del embarque;
        - un release sin OC se reconoce por el prefijo ``REL-``, no por el número del release, que
          cambia cada semana;
        - con dirección de entrega (planta), solo los pedidos de esa dirección."""
        start, end = self._qb_week_bounds(week)
        p = prefix
        domain = [(p + 'company_id', '=', company.id),
                  (p + 'partner_id', 'child_of', partner.commercial_partner_id.id)]
        if (ref or '').upper().startswith(RELEASE_REF_PREFIX):
            domain.append((p + 'client_order_ref', '=ilike', RELEASE_REF_PREFIX + '%'))
        else:
            domain.append((p + 'client_order_ref', '=', ref))
        domain += ['|', (p + 'qb_forecast_week', '=', week),
                   '&', '&', (p + 'qb_forecast_week', '=', False),
                   (p + 'commitment_date', '>=', start), (p + 'commitment_date', '<', end)]
        if ship_to:
            domain.append((p + 'partner_shipping_id', '=', ship_to.id))
        return domain

    def _qb_existing(self, company, partner, ref, week, product, ship_to=None, day=None, days=()):
        """Líneas de cotizaciones y pedidos abiertos del cliente con esa OC y semana, y del producto.
        Con varios días de recolección (3.25.0), solo las de los pedidos de ``day``."""
        sols = self.env['sale.order.line'].sudo().search(
            self._qb_order_domain(company, partner, ref, week, ship_to, prefix='order_id.')
            + [('order_id.state', 'in', ('draft', 'sent', 'sale')),
               ('product_id', '=', product.id), ('display_type', '=', False)])
        return self._qb_in_slot(sols, 'order_id', day, days)

    @api.model
    def _qb_order_slot(self, order, days):
        """El día de recolección (de ``days``) que cubre ``order``: el que se le puso al crearlo o, si se
        capturó a mano, el más cercano a su fecha compromiso (en la hora local)."""
        if order.qb_pickup_weekday and int(order.qb_pickup_weekday) in days:
            return int(order.qb_pickup_weekday)
        when = order.commitment_date
        weekday = fields.Datetime.context_timestamp(order, when).weekday() if when else days[0]
        return min(days, key=lambda d: (abs(d - weekday), d))

    def _qb_in_slot(self, records, order_field, day, days):
        """De ``records`` (pedidos o líneas), los del día ``day``; sin varios días, todos."""
        if day is None or len(days) < 2:
            return records
        return records.filtered(
            lambda r: self._qb_order_slot(r[order_field] if order_field else r, days) == day)

    def _qb_same_fabric(self, company, partner, ref, week, product, ship_to=None):
        """Líneas de esa OC y semana con la misma tela en otro código (metros contra kilos): no se
        suman (otra unidad), pero tampoco se pide la tela otra vez."""
        articulo = product.qb_articulo_id or product
        return self.env['sale.order.line'].sudo().search(
            self._qb_order_domain(company, partner, ref, week, ship_to, prefix='order_id.')
            + [('order_id.state', 'in', ('draft', 'sent', 'sale')), ('display_type', '=', False),
               ('product_id', '!=', product.id),
               '|', ('product_id.qb_articulo_id', '=', articulo.id), ('product_id', '=', articulo.id)])

    @api.model
    def _qb_delivery(self, delivery, week):
        """Fecha de entrega del pedido: la del release; si no trae, el lunes de la semana de embarque.
        Nunca en el pasado (3.16.6): una semana atrasada se pide para hoy."""
        return max(delivery or week, fields.Date.context_today(self))

    @staticmethod
    def _qb_ref_key(ref):
        """La OC como la reconoce ``_qb_order_domain``: todo release sin OC es «REL-»."""
        return RELEASE_REF_PREFIX if (ref or '').upper().startswith(RELEASE_REF_PREFIX) else ref

    @staticmethod
    def _qb_floor(sols):
        """Lo que ya no se puede quitar de las líneas: lo entregado o lo facturado, lo que sea mayor."""
        return sum(max(sol.qty_delivered, sol.qty_invoiced) for sol in sols)

    def _qb_price(self, partner, product, qty):
        """(precio de la lista del cliente en la moneda de la lista, hay precio)."""
        probe = self.env['sgi.sales.budget.line'].new({
            'partner_id': partner.id, 'product_id': product.id, 'uom_id': product.uom_id.id,
            'qty_budget': qty or 1.0})
        _company_price, _src, _ccy, raw, has_price = probe._sgi_pricelist_price()
        return raw, bool(has_price and raw > 0)

    def action_build(self):
        """Arma la propuesta: por cliente, planta, OC, semana y producto, del pronóstico vigente de las
        semanas a pedido de cada regla."""
        self.ensure_one()
        Rule = self.env['qb.order.rule']
        Forecast = self.env['qb.forecast.line'].sudo()
        Terms = self.env['qb.delivery.terms'].sudo()
        company = self.env.company
        rules = Rule.search([('company_id', '=', company.id)]
                            + ([('partner_id', 'in', self.partner_ids.commercial_partner_id.ids)]
                               if self.partner_ids else []))
        self.line_ids.unlink()
        start = monday_of(self.date_from)
        groups = OrderedDict()
        for partner in rules.partner_id:
            horizon = max(rules.filtered(lambda r: r.partner_id == partner).mapped('so_weeks') or [4])
            lines = Forecast.search([
                ('company_id', '=', company.id), ('partner_id.commercial_partner_id', '=', partner.id),
                ('week', '>=', start), ('week', '<', start + timedelta(weeks=horizon)),
                # 3.21.0: una semana que vino de un pedido ya tiene su pedido.
                ('origen', '!=', 'pedido')],
                order='week, product_id')
            for fl in lines:
                plant = fl.plant or fl.ship_to_id.name or False
                rule = Rule._qb_rule_for(company, partner, plant)
                if rule and fl.week >= start + timedelta(weeks=rule.so_weeks or 0):
                    continue
                if rule:
                    ref, why = self._qb_reference(
                        rule, fl, Terms._qb_for(partner, fl.ship_to_id, plant, company))
                else:
                    ref, why = '', "Sin regla de pedido para la planta %s" % (plant or "(sin planta)")
                key = (partner.id, plant, ref or why, fl.week, fl.product_id.id)
                group = groups.setdefault(key, {
                    'rule': rule, 'partner': partner, 'plant': plant, 'ref': ref, 'why': why,
                    'week': fl.week, 'product': fl.product_id, 'qty': 0.0, 'ship_to': fl.ship_to_id,
                    'release': fl.release_id, 'part': fl.customer_part, 'delivery': fl.delivery_date,
                    'dev_state': fl.dev_state})
                group['qty'] += fl.qty_venta
                group['release'] = group['release'] or fl.release_id
                group['part'] = group['part'] or fl.customer_part
                if fl.delivery_date and (not group['delivery'] or fl.delivery_date < group['delivery']):
                    group['delivery'] = fl.delivery_date
        self._qb_add_dropped(groups, rules, start)
        vals_list = []
        is_manager = self.env.user.has_group('sales_team.group_sale_manager')
        for group in self._qb_by_pickup_day(groups.values(), company):
            product, partner = group['product'], group['partner']
            ship_to = group['ship_to']
            existing = self._qb_existing(company, partner, group['ref'], group['week'], product, ship_to,
                                         group['day'], group['days']) \
                if group['ref'] else self.env['sale.order.line']
            qty_existing = sum(existing.mapped('product_uom_qty'))
            delivered = self._qb_floor(existing)
            twin = self._qb_same_fabric(company, partner, group['ref'], group['week'], product, ship_to) \
                if group['ref'] and not existing else self.env['sale.order.line']
            target = round(group['qty'], 2)
            if target <= 0 and not existing:
                continue  # 3.17.0: semana ajustada a cero por Ventas y sin pedido: no hay nada que pedir
            price, has_price = self._qb_price(partner, product, target)
            vals = {'proposal_id': self.id, 'rule_id': group['rule'].id or False, 'partner_id': partner.id,
                    'plant': group['plant'], 'ship_to_id': group['ship_to'].id or False,
                    'customer_po': group['ref'], 'week': group['week'], 'product_id': product.id,
                    'qty_forecast': target, 'qty_existing': qty_existing, 'qty_delivered': delivered,
                    'price_unit': price, 'release_id': group['release'].id or False,
                    'customer_part': group['part'] or False,
                    'customer_date': group['delivery'] or group['week'],
                    'pickup_weekday': str(group['day']) if group['day'] is not None else False,
                    'sale_line_ids': [(6, 0, existing.ids)]}
            # 3.16.7: la fecha de entrega que propone es la que ya tiene el pedido (la que comprometió
            # Ventas, aunque la haya cambiado a mano); si no hay pedido, la que pide el cliente. Jessica la
            # cambia en la propuesta. Nunca en el pasado.
            promised = existing.order_id.filtered('commitment_date')[:1].commitment_date
            # 3.19.0: sin pedido, la fecha sale de las condiciones de entrega del cliente (día de
            # recolección de la semana de embarque, o la del cliente menos el colchón).
            terms = Terms._qb_for(partner, ship_to, group['plant'], company)
            if promised:
                proposed = promised.date()
            elif group['day'] is not None:
                proposed = group['week'] + timedelta(days=group['day'])
            else:
                proposed = terms._qb_delivery_date(group['delivery'], group['week'])
            vals['delivery_date'] = vals['delivery_date_proposed'] = self._qb_delivery(proposed, group['week'])
            reason = group['why']
            if not reason and group['dev_state'] in DEV_NO_SALE:
                reason = "Artículo en desarrollo o archivado: el pedido no se confirmaría"
            if not reason and twin:
                reason = "Ya hay pedido de la misma tela con otro código (%s): ajústelo a mano" % (
                    ", ".join(twin.product_id.mapped('default_code')))
            if not reason and not has_price and not existing:
                reason = "Sin precio en la lista del cliente"
            if reason:
                vals.update(action='no_entra', reason=reason, apply=False)
            elif not existing:
                vals.update(action='nuevo', apply=target > 0)
            elif abs(target - qty_existing) < 1e-6:
                vals.update(action='sin_cambio', apply=False)
            else:
                # 3.15.2 (opción B de Jose, 9-nov): un pedido confirmado se ajusta como lo hace Ventas a
                # mano (desbloquear, cambiar, volver a bloquear), solo el administrador de ventas. Los
                # aumentos vienen marcados y las bajas desmarcadas (puede quedar material sin pedido).
                confirmed = existing.filtered(lambda s: s.order_id.state == 'sale')
                up = target > qty_existing
                if confirmed and not is_manager:
                    vals.update(action='por_autorizar', apply=False, adjust_confirmed=True,
                                reason="Pedido confirmado: lo ajusta el administrador de ventas")
                elif confirmed:
                    vals.update(action='aumenta' if up else 'baja', apply=up, adjust_confirmed=True,
                                reason=False if up else "Baja en un pedido confirmado: márquela si procede")
                else:
                    vals.update(action='aumenta' if up else 'baja', apply=True)
            vals_list.append(vals)
        self.env['qb.order.proposal.line'].create(vals_list)
        return self._qb_reopen()

    def _qb_by_pickup_day(self, groups, company):
        """3.25.0 (Jose, 19-nov): con varios días de recolección (Lear: martes y viernes), cada semana se
        reparte por partes iguales entre los días y sale un renglón (y un pedido) por día. Un día sin
        cantidad ni pedido no aparece."""
        Terms = self.env['qb.delivery.terms'].sudo()
        for group in groups:
            terms = Terms._qb_for(group['partner'], group['ship_to'], group['plant'], company)
            days = terms._qb_pickup_days()
            if len(days) < 2 or not group['ref']:
                yield dict(group, day=None, days=days)
                continue
            for day, qty in zip(days, terms._qb_split(group['product'], group['qty'], len(days))):
                yield dict(group, qty=qty, day=day, days=days)

    def _qb_add_dropped(self, groups, rules, start):
        """3.16.6: agrega a ``groups`` (con cantidad 0) los productos que tienen pedido desde el pronóstico
        en las semanas a pedido pero que el pronóstico ya no trae (el release los bajó a cero y la semana
        se quitó). Sin esto la propuesta no los veía y el pedido se quedaba con la cantidad vieja. Solo
        pedidos que nacieron del pronóstico: los capturados a mano no se tocan."""
        Rule = self.env['qb.order.rule']
        seen = {(g['partner'].id, self._qb_ref_key(g['ref']), g['week'], g['product'].id)
                for g in groups.values() if g['ref']}
        # 3.37.1: la misma tela en otro código (metros contra kilos) sigue en el pronóstico: su pedido
        # no se baja a cero (la propuesta de esa semana dice «no entra» por el pedido que ya existe).
        fabrics = {(g['partner'].id, self._qb_ref_key(g['ref']), g['week'],
                    (g['product'].qb_articulo_id or g['product']).id)
                   for g in groups.values() if g['ref']}
        company = self.env.company
        for partner in rules.partner_id:
            partner_rules = rules.filtered(lambda r: r.partner_id == partner)
            horizon = max(partner_rules.mapped('so_weeks') or [4])
            sols = self.env['sale.order.line'].sudo().search([
                ('order_id.company_id', '=', company.id),
                ('order_id.partner_id', 'child_of', partner.id),
                ('order_id.state', 'in', ('draft', 'sent', 'sale')),
                ('order_id.qb_from_forecast', '=', True),
                ('order_id.qb_forecast_week', '>=', start),
                ('order_id.qb_forecast_week', '<', start + timedelta(weeks=horizon)),
                ('display_type', '=', False), ('product_id', '!=', False)])
            for sol in sols:
                order = sol.order_id
                ref = order.client_order_ref
                key = (partner.id, self._qb_ref_key(ref), order.qb_forecast_week, sol.product_id.id)
                fabric = key[:3] + ((sol.product_id.qb_articulo_id or sol.product_id).id,)
                if not ref or key in seen or fabric in fabrics:
                    continue
                seen.add(key)
                shipping = order.partner_shipping_id
                plant = shipping.name if shipping and shipping != partner else False
                groups[('baja',) + key] = {
                    'rule': Rule._qb_rule_for(company, partner, plant) or partner_rules[:1],
                    'partner': partner, 'plant': plant, 'ref': ref, 'why': '',
                    'week': order.qb_forecast_week, 'product': sol.product_id, 'qty': 0.0,
                    'ship_to': shipping, 'release': sol.qb_release_id, 'part': sol.qb_customer_part,
                    'delivery': order.commitment_date and order.commitment_date.date(),
                    'dev_state': False}

    def _qb_reopen(self):
        return {'type': 'ir.actions.act_window', 'res_model': self._name, 'res_id': self.id,
                'view_mode': 'form', 'target': 'new', 'name': "Proponer pedidos"}

    # --- Aplicar ----------------------------------------------------------------
    def action_apply(self):
        """Crea o actualiza los pedidos de los renglones marcados (uno por OC y semana): una cotización
        se cambia directo; un pedido confirmado lo ajusta el administrador de ventas (se desbloquea,
        se cambia y se vuelve a bloquear, con nota en el chatter)."""
        self.ensure_one()
        # 3.29.0: lo que hace la propuesta ya sale del pronóstico: no se devuelve a él.
        self = self.with_context(qb_no_forecast_sync=True)  # noqa: PLW0642
        lines = self.line_ids.filtered(
            lambda l: l.apply and not l.applied and l.action in ('nuevo', 'aumenta', 'baja', 'sin_cambio'))
        if not lines:
            raise UserError("No hay renglones marcados para aplicar (o ya se aplicaron).")
        if lines.filtered('adjust_confirmed') and not self.env.user.has_group('sales_team.group_sale_manager'):
            raise UserError("Solo el administrador de ventas ajusta pedidos confirmados.")
        if not self.env.user.has_group('sales_team.group_sale_manager') and lines.filtered(
                lambda l: l.action == 'sin_cambio' and 'sale' in l.sale_line_ids.order_id.mapped('state')):
            raise UserError("Solo el administrador de ventas cambia la fecha de entrega de un pedido confirmado.")
        today = fields.Date.context_today(self)
        late = lines.filtered(lambda l: l.delivery_date and l.delivery_date < today)
        if late:
            raise UserError("La fecha de entrega no puede quedar en el pasado: %s." % ", ".join(
                "%s %s" % (l.customer_po or '', l.product_id.display_name) for l in late[:5]))
        touched = self.env['sale.order']
        dates = {}
        for line in lines:
            if line.action == 'sin_cambio':
                # Solo cambia la fecha de entrega (3.16.7): no se toca la cantidad.
                orders = self._qb_existing(self.env.company, line.partner_id, line.customer_po, line.week,
                                           line.product_id, line.ship_to_id, *line._qb_slot()).order_id
            else:
                orders = line._qb_apply()
            touched |= orders
            line.write({'applied': True, 'apply': False})
            when = line.delivery_date or self._qb_delivery(line.customer_date, line.week)
            for order in orders.exists().filtered(lambda o: o.state in ('draft', 'sent', 'sale')):
                dates[order] = min(dates.get(order, when), when)
        # 3.16.7: el pedido lleva la fecha de entrega de la propuesta: la que Jessica dejó (editada o la
        # que ya tenía el pedido). En un pedido confirmado y bloqueado se desbloquea, se cambia y se vuelve
        # a bloquear, con nota, como la cantidad.
        for order, when in dates.items():
            commitment = datetime.combine(when, time(18, 0))
            if not order.exists() or order.commitment_date == commitment:
                continue
            before = order.commitment_date
            was_locked = bool(order._fields.get('locked') and order.locked)
            if was_locked:
                order.action_unlock()
            order.commitment_date = commitment
            if was_locked:
                order.action_lock()
            if order.state == 'sale':
                order.message_post(body=Markup("Fecha de entrega: %s → %s.") % (
                    before.date() if before else "—", when))
        # Una cotización del pronóstico que se quedó sin productos (el release bajó todo a cero) se cancela.
        empty = touched.exists().filtered(
            lambda o: o.state in ('draft', 'sent') and o.qb_from_forecast
            and not o.order_line.filtered(lambda s: not s.display_type))
        if empty:
            empty._action_cancel()
        for order in touched.exists():
            order.message_post(body=Markup("Actualizado desde el pronóstico por %s.") % self.env.user.name)
        return {'type': 'ir.actions.act_window', 'name': "Pedidos desde el pronóstico",
                'res_model': 'sale.order', 'view_mode': 'list,form', 'domain': [('id', 'in', touched.ids)]}

    def _qb_find_order(self, line):
        """Una cotización abierta del cliente con esa OC, semana, dirección y día de recolección (aunque no
        tenga el producto)."""
        orders = self.env['sale.order'].search(
            self._qb_order_domain(self.env.company, line.partner_id, line.customer_po, line.week,
                                  line.ship_to_id) + [('state', 'in', ('draft', 'sent'))])
        return self._qb_in_slot(orders, None, *line._qb_slot())[:1]

    def _qb_order_vals(self, line):
        partner = line.partner_id.commercial_partner_id
        when = line.delivery_date or self._qb_delivery(line.customer_date, line.week)
        vals = {'partner_id': partner.id, 'client_order_ref': line.customer_po,
                'commitment_date': datetime.combine(when, time(18, 0)),
                'origin': "Pronóstico %s" % (line.release_id.name or line.week.isoformat()),
                'qb_from_forecast': True, 'qb_forecast_week': line.week,
                'qb_pickup_weekday': line.pickup_weekday or False}
        if line.ship_to_id:
            vals['partner_shipping_id'] = line.ship_to_id.id
        if partner.property_product_pricelist:
            vals['pricelist_id'] = partner.property_product_pricelist.id
        return vals


class QbOrderProposalLine(models.TransientModel):
    _name = 'qb.order.proposal.line'
    _description = "Renglón de la propuesta de pedidos"
    _order = 'partner_id, week, customer_po, product_id'

    proposal_id = fields.Many2one('qb.order.proposal', required=True, ondelete='cascade')
    rule_id = fields.Many2one('qb.order.rule', string="Regla", readonly=True)
    po_mode = fields.Selection(related='rule_id.po_mode', string="Cómo se pide")
    partner_id = fields.Many2one('res.partner', string="Cliente", readonly=True)
    plant = fields.Char(string="Planta", readonly=True)
    ship_to_id = fields.Many2one('res.partner', string="Dirección de entrega", readonly=True)
    customer_po = fields.Char(string="OC / referencia", readonly=True)
    week = fields.Date(string="Semana", readonly=True)
    pickup_weekday = fields.Selection(WEEKDAYS, string="Día de recolección", readonly=True,
                                      help="Con varios días de recolección, la parte de la semana de ese día.")
    customer_date = fields.Date(string="Pide el cliente", readonly=True,
                                help="La entrega que pide el cliente en el release o, si no trae, el lunes de la "
                                     "semana de embarque.")
    delivery_date = fields.Date(string="Fecha de entrega",
                                help="La que comprometemos con el cliente y lleva el pedido. Viene la que ya tiene "
                                     "el pedido o, si no hay, la que pide el cliente (nunca en el pasado). Se puede "
                                     "cambiar: el renglón se marca y al aplicar se escribe en el pedido.")
    delivery_date_proposed = fields.Date(readonly=True)
    product_id = fields.Many2one('product.product', string="Producto", readonly=True)
    customer_part = fields.Char(string="Parte del cliente", readonly=True)
    release_id = fields.Many2one('qb.release', string="Release", readonly=True)
    qty_forecast = fields.Float(string="Pronóstico", digits='Product Unit', readonly=True)
    qty_existing = fields.Float(string="Ya pedido", digits='Product Unit', readonly=True)
    qty_delivered = fields.Float(string="Entregado o facturado", digits='Product Unit', readonly=True,
                                 help="Lo que ya no se puede quitar del pedido: lo entregado o lo facturado.")
    price_unit = fields.Float(string="Precio de lista", digits=(16, 4), readonly=True)
    action = fields.Selection(PROPOSAL_ACTIONS, string="Qué pasa", readonly=True)
    reason = fields.Char(string="Motivo", readonly=True)
    apply = fields.Boolean(string="Aplicar")
    applied = fields.Boolean(string="Aplicado", readonly=True,
                             help="Ya se aplicó: no se vuelve a aplicar aunque se pulse otra vez.")
    adjust_confirmed = fields.Boolean(string="Ajusta un pedido confirmado", readonly=True,
                                      help="El pedido de esa OC y semana ya está confirmado: se desbloquea, se "
                                           "cambia y se vuelve a bloquear (solo el administrador de ventas).")
    sale_line_ids = fields.Many2many('sale.order.line', string="Líneas de pedido", readonly=True)

    @api.onchange('delivery_date')
    def _onchange_qb_delivery_date(self):
        """Cambiar la fecha de entrega marca el renglón para aplicarlo (también uno «sin cambio»)."""
        for line in self:
            if line.delivery_date != line.delivery_date_proposed and line.action != 'no_entra' \
                    and not line.applied and not (line.action == 'por_autorizar'):
                line.apply = True

    def _qb_slot(self):
        """(día, días de recolección) del renglón, para reconocer sus pedidos (3.25.0)."""
        self.ensure_one()
        if not self.pickup_weekday:
            return None, ()
        terms = self.env['qb.delivery.terms'].sudo()._qb_for(
            self.partner_id, self.ship_to_id, self.plant, self.proposal_id.env.company)
        return int(self.pickup_weekday), tuple(terms._qb_pickup_days())

    def _qb_order_for(self, current, allow_confirmed=True):
        """El pedido de la OC y semana del renglón donde va lo nuevo: una cotización si hay; si no, el
        pedido confirmado (si el renglón ajusta confirmados); si no, una cotización nueva."""
        self.ensure_one()
        proposal = self.proposal_id
        orders = current.order_id
        order = orders.filtered(lambda o: o.state in ('draft', 'sent'))[:1] or proposal._qb_find_order(self)
        if not order and self.adjust_confirmed and allow_confirmed:
            order = orders.filtered(lambda o: o.state == 'sale')[:1]
        return order or self.env['sale.order'].create(proposal._qb_order_vals(self))

    @staticmethod
    def _qb_open_qty(sol):
        """Lo que aún se puede cambiar de una línea: si su entrega ya se surtió completa, nada."""
        return any(move.state not in ('done', 'cancel') for move in sol.move_ids) or sol.order_id.state != 'sale'

    def _qb_write_qty(self, sol, qty, note):
        """Cambia la cantidad de ``sol``; en un pedido confirmado y bloqueado, lo desbloquea, la cambia,
        lo vuelve a bloquear y deja nota (lo que Ventas hace a mano)."""
        order = sol.order_id
        was_locked = bool(order._fields.get('locked') and order.locked)
        before = sol.product_uom_qty
        if was_locked:
            order.action_unlock()
        sol.write({'product_uom_qty': qty})
        if was_locked:
            order.action_lock()
        if order.state == 'sale':
            order.message_post(body=Markup("Cantidad de %s: %s → %s (%s).") % (
                sol.product_id.display_name, '{:,.2f}'.format(before), '{:,.2f}'.format(qty), note))

    def _qb_forecast_line(self):
        """3.29.0: la semana del pronóstico de este renglón (para ligar el renglón de pedido)."""
        self.ensure_one()
        domain = [('company_id', '=', self.env.company.id),
                  ('partner_id', '=', self.partner_id.commercial_partner_id.id),
                  ('product_id', '=', self.product_id.id), ('week', '=', self.week),
                  ('ship_to_id', '=', self.ship_to_id.id or False)]
        return self.env['qb.forecast.line'].sudo().search(domain, limit=1)

    def _qb_apply(self):
        """Deja en los pedidos de la OC y semana la cantidad del pronóstico del producto, nunca menos de
        lo entregado. Devuelve los pedidos que tocó."""
        self.ensure_one()
        note = "release %s" % self.release_id.name if self.release_id else "pronóstico de la semana %s" % self.week
        # 3.16.1: se vuelven a leer los pedidos al aplicar (otro usuario, o un clic doble, pudo haber
        # pedido ya esa semana); lo que se compara es lo que hay ahora, no lo de la propuesta.
        current = self.proposal_id._qb_existing(
            self.env.company, self.partner_id, self.customer_po, self.week, self.product_id,
            self.ship_to_id, *self._qb_slot()).sudo(False)
        target = max(self.qty_forecast, self.proposal_id._qb_floor(current))
        sols = current.filtered(
            lambda s: s.order_id.state in ('draft', 'sent') or (self.adjust_confirmed and s.order_id.state == 'sale'))
        fixed = current - sols
        editable = sols.filtered(self._qb_open_qty)
        frozen = (sols - editable) | fixed
        need = target - sum(frozen.mapped('product_uom_qty'))
        touched = self.env['sale.order']
        if editable:
            first, rest = editable[0], editable[1:]
            qty = max(need - sum(rest.mapped('product_uom_qty')), first.qty_delivered, first.qty_invoiced, 0.0)
            if qty <= 0 and first.order_id.state in ('draft', 'sent'):
                touched |= first.order_id
                first.unlink()
            else:
                self._qb_write_qty(first, qty, note)
                touched |= first.order_id
            return touched
        if need > 0:
            # Sin línea que se pueda cambiar (nueva, o la entrega ya se surtió): va a la cotización de la
            # OC y semana, o al pedido confirmado si el renglón lo ajusta.
            # Si la entrega del confirmado ya se surtió completa, lo que se pide de más va a un pedido
            # nuevo (cotización), no al surtido.
            order = self._qb_order_for(current, allow_confirmed=not (sols - editable))
            was_locked = bool(order._fields.get('locked') and order.locked)
            if was_locked:
                order.action_unlock()
            self.env['sale.order.line'].create({
                'order_id': order.id, 'product_id': self.product_id.id, 'product_uom_qty': need,
                'qb_forecast_week': self.week, 'qb_release_id': self.release_id.id or False,
                'qb_customer_part': self.customer_part or False,
                'qb_forecast_line_id': self._qb_forecast_line().id or False})
            if was_locked:
                order.action_lock()
            touched |= order
        return touched
