# -*- coding: utf-8 -*-
"""1.0.5: el PPAP con los libros de Calidad.

- **Tabla de 10 rollos** (SGI 57.210.0): un rollo es una columna del libro (``qb_libro_ref`` sin la
  característica); si el producto tiene mediciones de Revisión de tela acabada, la tabla sale de ellas y no de
  Rama (el PPAP de Calidad reporta el ancho de Inspección, 1.63–1.65 m, no el de la salida de la Rama); la
  especificación es la del libro tal como la escribió Calidad («1.6 +0.05/-0.02»).
- **Plan de control desde los libros**: si el producto no tiene plan, al actualizar el PPAP se arma uno en
  **borrador** con los puntos de control que salieron de sus libros (una característica por etapa, con la
  especificación del libro). No se marca vigente: Calidad lo revisa, completa criticidad, equipo de medición y
  plan de reacción, y lo libera.
"""
import re

from odoo import api, fields, models, _

PARAM_MUESTREO = 'qb_calidad_drive.plan_muestreo'
RE_ROLLO = re.compile(r'^(.* · columna [A-Z]+) · ')
RE_SPEC = re.compile(r'especificación «([^»]*)»')


def _es_rama(point):
    return (point.title or point.sgi_characteristic or '').upper().rstrip().endswith('· RAMA')


class SgiPpapLibros(models.Model):
    _inherit = 'sgi.ppap'

    def _sgi_sample_checks(self, checks):
        checks = super()._sgi_sample_checks(checks)
        inspeccion = checks.filtered(lambda c: c.qb_libro_ref and not _es_rama(c.point_id))
        return inspeccion or checks

    @api.model
    def _sgi_sample_roll(self, check):
        found = RE_ROLLO.match(check.qb_libro_ref or '')
        if found:
            return ('libro', found.group(1))
        return super()._sgi_sample_roll(check)

    @api.model
    def _sgi_sample_lot(self, check):
        # Con qb_calidad_mediciones, la orden como la escribió Calidad («20491-J»).
        orden = check['qb_orden_libro'] if 'qb_orden_libro' in check._fields else False
        return orden or super()._sgi_sample_lot(check) or ''

    @api.model
    def _sgi_sample_spec(self, point):
        found = RE_SPEC.search(point.note or '')
        if found and found.group(1).strip() not in ('', '-'):
            return found.group(1).strip()
        return super()._sgi_sample_spec(point)

    def _sgi_fill_from_odoo(self, post=False):
        for ppap in self.filtered(lambda p: p.state == 'preparacion'):
            tmpl = ppap.sudo().product_tmpl_id
            if tmpl and not tmpl.sgi_control_plan_id:
                self.env['sgi.control.plan'].sudo()._qb_plan_desde_libros(tmpl)
        return super()._sgi_fill_from_odoo(post=post)


class SgiControlPlanLibros(models.Model):
    _inherit = 'sgi.control.plan'

    @api.model
    def _qb_plan_desde_libros(self, tmpl):
        """Plan de control en borrador con los puntos que salieron de los libros de Calidad del producto. Sin
        puntos de los libros, o si ya están en otro plan, no hace nada. Devuelve el plan o un recordset vacío."""
        variants = tmpl.with_context(active_test=False).product_variant_ids
        if not variants:
            return self
        grupos = self.env['quality.check'].sudo()._read_group(
            [('product_id', 'in', variants.ids), ('qb_libro_ref', '!=', False)], ['point_id'])
        puntos = self.env['quality.point'].sudo().browse([p.id for (p,) in grupos if p]).filtered(
            lambda p: not p.sgi_control_plan_id)
        if not puntos:
            return self
        muestreo = (self.env['ir.config_parameter'].sudo().get_param(PARAM_MUESTREO) or '').strip()
        rama = puntos.filtered(_es_rama)
        notas = _(
            "Armado solo desde los libros de Calidad el %(f)s: %(n)s característica(s), %(r)s de Rama y %(i)s de "
            "Revisión de tela acabada, con la especificación del libro (ver la nota de cada punto). Muestreo: "
            "%(m)s. Calidad lo revisa, completa criticidad, equipo de medición y plan de reacción, y lo marca "
            "vigente.", f=fields.Date.to_string(fields.Date.context_today(self)), n=len(puntos), r=len(rama),
            i=len(puntos - rama), m=muestreo or _("por definir (parámetro %s)", PARAM_MUESTREO))
        plan = self.create({
            'name': _("Plan de control %s (de los libros de Calidad)", tmpl.default_code or tmpl.name),
            'product_tmpl_ids': [(6, 0, tmpl.ids)], 'phase': 'produccion', 'state': 'borrador', 'notes': notas})
        puntos.write({'sgi_control_plan_id': plan.id})
        if not tmpl.sgi_control_plan_id:
            tmpl.sgi_control_plan_id = plan
        return plan
