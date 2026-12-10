# -*- coding: utf-8 -*-
"""57.205.0 (Jose, 2026-12-09: «haz lo del AMEF también»): el AMEF de proceso de un producto se arma solo
con lo que Odoo ya sabe, para que el PPAP no se quede sin AMEF.

- **Pasos**: la ruta del producto, de la materia prima en proceso al terminado: las operaciones del
  desarrollo (si el producto salió de uno) o las de las listas de materiales, bajando a los componentes que
  también se fabrican.
- **Modos de falla y controles**: cada punto de control de calidad de la operación con su característica
  da un renglón «<característica> fuera de especificación» con el punto como control actual. Una operación
  sin punto de control queda con un renglón sin modo de falla, para que el equipo lo escriba.
- **NC del producto** (`quality.alert`): cada desviación distinta es un modo de falla, en su operación si la
  NC trae centro de trabajo y si no en «NC sin operación identificada», con las NC ligadas y los datos de
  ocurrencia (NC contra órdenes terminadas del producto en los mismos 12 meses).
- **Severidad, ocurrencia y detección no se llenan**: no hay dato en Odoo que las sustente; las califica el
  equipo de Ingeniería y Calidad. Tampoco el efecto ni la causa.
- **Idempotente**: «Actualizar desde Odoo» agrega lo nuevo y refresca notas, NC y controles vacíos de los
  renglones que generó; nunca toca lo que el equipo escribió ni las calificaciones. Solo en borrador.
- El PPAP crea el AMEF de proceso en borrador si el producto no tiene uno (elemento 6).
"""
from dateutil.relativedelta import relativedelta
from markupsafe import Markup

from odoo import api, fields, models
from odoo.exceptions import UserError

NC_WINDOW_MONTHS = 12
STEP_NC = "NC sin operación identificada"
STEP_PLAN = "Producto terminado (plan de control)"


RETURN_PREFIX = "Devolución de cliente validada"  # texto que pone sgi_integration al abrir la NC de una devolución
RETURN_MODE = "Devolución del cliente sin defecto registrado en la NC"


def _first_line(text):
    text = (text or '').strip()
    return text.splitlines()[0].strip() if text else ''


class SgiFmeaLineAuto(models.Model):
    _inherit = 'sgi.fmea.line'

    auto_key = fields.Char(string="Clave de origen", index=True, copy=False, readonly=True,
                           help="Identifica el renglón que generó Odoo para no duplicarlo al actualizar.")
    source_note = fields.Char(string="De dónde sale", readonly=True,
                              help="Ruta, punto de control o NC de Odoo de donde salió el renglón.")
    occurrence_evidence = fields.Char(
        string="Datos de ocurrencia", readonly=True,
        help="NC del modo de falla contra órdenes terminadas del producto en los últimos 12 meses. Es el dato "
             "para calificar la ocurrencia; la calificación la pone el equipo.")
    nc_ids = fields.Many2many('quality.alert', 'sgi_fmea_line_nc_rel', 'line_id', 'alert_id',
                              string="NC del modo de falla", readonly=True)


class SgiFmeaAuto(models.Model):
    _inherit = 'sgi.fmea'

    sgi_auto_at = fields.Datetime(string="Actualizado desde Odoo el", readonly=True, copy=False)
    sgi_unrated_count = fields.Integer(string="Renglones sin calificar", compute='_compute_sgi_unrated_count',
                                       help="Modos de falla sin severidad, ocurrencia o detección.")

    @api.depends('line_ids.failure_mode', 'line_ids.severity', 'line_ids.occurrence', 'line_ids.detection')
    def _compute_sgi_unrated_count(self):
        for fmea in self:
            fmea.sgi_unrated_count = len(fmea.line_ids.filtered(
                lambda l: l.failure_mode and not (l.severity and l.occurrence and l.detection)))

    # ------------------------------------------------------------------
    # Datos de Odoo
    # ------------------------------------------------------------------
    def _sgi_auto_route(self):
        """[(artículo, operación)] de la materia prima en proceso al terminado."""
        self.ensure_one()
        variants = self.product_tmpl_id.with_context(active_test=False).product_variant_ids
        if not variants:
            return []
        project = self.env['project.project'].with_context(active_test=False).search(
            [('sgi_is_ft', '=', True), '|', ('sgi_dev_product_id', 'in', variants.ids),
             ('sgi_dev_product_proceso_id', 'in', variants.ids)], order='id desc', limit=1)
        if project:
            ops = project._sgi_dev_route_operations()
            if ops:
                return ops
        return self._sgi_bom_route(variants[:1])[0]

    @api.model
    def _sgi_bom_route(self, product):
        """Recorre las listas de materiales de la materia prima en proceso al terminado.

        Devuelve ([(artículo, operación)], listas de materiales sin operaciones). Lo usan el AMEF y el
        diagrama de flujo del PPAP (elemento 5), para que los dos vean la misma ruta."""
        Bom = self.env['mrp.bom']
        out, seen, sin_ops = [], set(), Bom
        # 57.206.0: las preparaciones (fórmulas de cocina, auxiliares de acabado) no son pasos de la ruta de
        # la tela: no cuentan como «sin operaciones». Categorías en un parámetro, por nombre completo.
        skip = [c.strip().lower() for c in self.env['ir.config_parameter'].sudo().get_param(
            'quimibond_sgi.ruta_categorias_preparacion', 'Cocina,Aux. acabado').split(',') if c.strip()]

        def walk(product, depth):
            nonlocal sin_ops
            if product.id in seen or depth > 5:
                return
            seen.add(product.id)
            bom = Bom._bom_find(product).get(product)
            if not bom:
                return
            for line in bom.bom_line_ids:
                walk(line.product_id, depth + 1)
            if bom.operation_ids:
                out.extend((product, op) for op in bom.operation_ids.sorted(lambda o: (o.sequence, o.id)))
            elif not any(c in (product.categ_id.complete_name or '').lower() for c in skip):
                sin_ops |= bom

        walk(product, 0)
        return out, sin_ops

    def _sgi_auto_ncs(self, products):
        since = fields.Datetime.now() - relativedelta(months=NC_WINDOW_MONTHS)
        return self.env['quality.alert'].search([
            ('product_tmpl_id', 'in', products.product_tmpl_id.ids), ('create_date', '>=', since)], order='id')

    def _sgi_auto_done_mos(self, products):
        since = fields.Datetime.now() - relativedelta(months=NC_WINDOW_MONTHS)
        return self.env['mrp.production'].search_count([
            ('product_id', 'in', products.ids), ('state', '=', 'done'), ('date_finished', '>=', since)])

    @staticmethod
    def _sgi_step_label(product, op):
        return "%s · %s (%s)" % (product.default_code or product.display_name, op.name or '',
                                 op.workcenter_id.name or "sin centro de trabajo")

    def _sgi_auto_rows(self):
        """Renglones que propone Odoo: [dict(auto_key, step, failure_mode, current_controls, source_note,
        occurrence_evidence, nc_ids)]."""
        self.ensure_one()
        route = self._sgi_auto_route()
        products = self.env['product.product'].browse({p.id for p, _op in route}) \
            | self.product_tmpl_id.product_variant_ids
        plan = self.control_plan_id or self.product_tmpl_id.sgi_control_plan_id
        Point = self.env['quality.point']
        rows = []
        used_points = Point
        for product, op in route:
            step = self._sgi_step_label(product, op)
            points = Point.search([('operation_id', '=', op.id)])
            used_points |= points
            with_char = points.filtered('sgi_characteristic')
            for point in with_char:
                rows.append({
                    'auto_key': 'op:%d:pt:%d' % (op.id, point.id), 'step': step,
                    'failure_mode': "%s fuera de especificación" % point.sgi_characteristic,
                    'current_controls': "%s (%s)" % (point.title or point.name, point.test_type_id.name or ''),
                    'source_note': "Punto de control %s de la operación %s." % (point.name, op.name)})
            if not with_char:
                controls = ", ".join(p.title or p.name for p in points)
                rows.append({
                    'auto_key': 'op:%d' % op.id, 'step': step, 'failure_mode': False,
                    'current_controls': controls or False,
                    'source_note': "Operación de la ruta %s." % (
                        "con controles sin característica" if points else "sin punto de control: el equipo "
                                                                          "escribe sus modos de falla")})
        for point in plan.point_ids.filtered('sgi_characteristic') - used_points if plan else []:
            rows.append({
                'auto_key': 'plan:%d' % point.id, 'step': STEP_PLAN,
                'failure_mode': "%s fuera de especificación" % point.sgi_characteristic,
                'current_controls': "%s (%s)" % (point.title or point.name, point.test_type_id.name or ''),
                'source_note': "Punto de control %s del plan %s, sin operación." % (point.name, plan.display_name)})
        # NC del producto agrupadas por desviación
        ncs = self._sgi_auto_ncs(products)
        if ncs:
            mos = self._sgi_auto_done_mos(self.product_tmpl_id.product_variant_ids)
            op_by_wc = {}
            for product, op in route:
                op_by_wc.setdefault(op.workcenter_id.id, (product, op))
            groups = {}
            for nc in ncs:
                mode = nc._sgi_fmea_failure_mode()
                where = op_by_wc.get(nc.workcenter_id.id) if nc.workcenter_id else None
                key = ('op:%d' % where[1].id if where else 'nc', mode.lower())
                groups.setdefault(key, {'where': where, 'mode': mode, 'ncs': self.env['quality.alert']})
                groups[key]['ncs'] |= nc
            for (place, mode_key), g in groups.items():
                step = self._sgi_step_label(*g['where']) if g['where'] else STEP_NC
                rows.append({
                    'auto_key': 'nc:%s:%s' % (place, mode_key[:120]), 'step': step, 'failure_mode': g['mode'][:250],
                    'current_controls': False,
                    'source_note': "NC %s." % ", ".join(g['ncs'].mapped('name')),
                    'occurrence_evidence': "%d NC en %d meses; %d orden(es) terminada(s) del producto." % (
                        len(g['ncs']), NC_WINDOW_MONTHS, mos),
                    'nc_ids': g['ncs'].ids})
        return rows

    # ------------------------------------------------------------------
    # Generar y actualizar
    # ------------------------------------------------------------------
    def action_sgi_fmea_from_odoo(self):
        for fmea in self:
            if fmea.state != 'borrador':
                raise UserError("Solo un AMEF en borrador se actualiza desde Odoo.")
            if not fmea.product_tmpl_id:
                raise UserError("Elija el producto del AMEF: los pasos salen de su ruta.")
            if fmea.fmea_type != 'proceso':
                raise UserError("Solo el AMEF de proceso se arma desde la ruta del producto.")
        added = self._sgi_fmea_fill()
        for fmea in self:
            body = Markup("Actualizado desde Odoo: %d renglón(es) nuevo(s).") % added.get(fmea.id, 0)
            fmea.message_post(body=body)
        return True

    def _sgi_fmea_fill(self):
        """Agrega los renglones que falten y refresca los generados. {id: nuevos}."""
        Line = self.env['sgi.fmea.line']
        added = {}
        for fmea in self:
            reader = fmea.sudo()
            if not fmea.control_plan_id and reader.product_tmpl_id.sgi_control_plan_id:
                fmea.control_plan_id = reader.product_tmpl_id.sgi_control_plan_id
            existing = {l.auto_key: l for l in fmea.line_ids if l.auto_key}
            seq = max(fmea.line_ids.mapped('sequence') or [0])
            new = []
            for row in reader._sgi_auto_rows():
                nc_ids = row.pop('nc_ids', [])
                line = existing.get(row['auto_key'])
                if line:
                    vals = {'source_note': row['source_note'],
                            'occurrence_evidence': row.get('occurrence_evidence') or False}
                    if nc_ids:
                        vals['nc_ids'] = [(6, 0, nc_ids)]
                    if not line.current_controls and row.get('current_controls'):
                        vals['current_controls'] = row['current_controls']
                    line.write(vals)
                    continue
                seq += 10
                new.append(dict(row, fmea_id=fmea.id, sequence=seq, nc_ids=[(6, 0, nc_ids)]))
            if new:
                Line.create(new)
            fmea.sgi_auto_at = fields.Datetime.now()
            added[fmea.id] = len(new)
        return added

    def _sgi_create_from_odoo(self, product_tmpl):
        """AMEF de proceso en borrador del producto, armado desde Odoo."""
        fmea = self.create({
            'name': "AMEF de proceso — %s" % (product_tmpl.default_code or product_tmpl.name),
            'fmea_type': 'proceso', 'product_tmpl_id': product_tmpl.id,
            'control_plan_id': product_tmpl.sgi_control_plan_id.id or False})
        fmea._sgi_fmea_fill()
        fmea.message_post(body="Generado desde Odoo (ruta, plan de control y NC del producto). Falta que el "
                               "equipo califique severidad, ocurrencia y detección, y escriba efecto y causa.")
        return fmea


class QualityAlertFmea(models.Model):
    _inherit = 'quality.alert'

    def _sgi_fmea_failure_mode(self):
        """Modo de falla de la NC para el AMEF: la causa registrada (catálogo o texto), si no la desviación.
        La NC automática de una devolución no dice el defecto: todas esas van a un solo renglón."""
        self.ensure_one()
        if self.reason_id:
            return self.reason_id.name
        deviation = _first_line(self.sgi_deviation)
        if deviation.startswith(RETURN_PREFIX):
            return RETURN_MODE
        return deviation or self.title or self.name
