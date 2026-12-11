# -*- coding: utf-8 -*-
"""57.210.0 (Jose, 10-dic-2026: «seguir automatizando el PPAP»).

- **Tabla de 10 rollos** (elementos 9 y 10): la que Calidad arma a mano en el PPAP (TQ-1 WJ042Q22JNN160,
  nov-2026: «10 rolls», una fila por característica con su especificación, los 10 valores y OK / NO OK).
  Sale de las inspecciones con medida del producto (``quality.check``): los 10 rollos medidos más recientes
  y, de cada característica, el valor de esos mismos rollos. Lo que el laboratorio reporta como texto
  (flamabilidad «SE/NBR») no es una medida en Odoo y no entra. Otros módulos dicen qué inspecciones cuentan,
  cómo se identifica un rollo y de dónde sale la especificación (``qb_calidad_drive``: los libros de Calidad).
- **Anexos solos**: los documentos de Documentos cuyo nombre coincide con lo que se configura por elemento
  (certificados ISO, MSDS, alcance del laboratorio) se agregan a los anexos del elemento. Nunca se quita un
  anexo. Un patrón que termina en « *» solo toma un documento que trae la clave del producto en el nombre
  (una MSDS o una hoja de empaque son de un producto, no de la empresa).
"""
from odoo import api, fields, models

SAMPLE_ROLLS = 10
MESES = ['ene', 'feb', 'mar', 'abr', 'may', 'jun', 'jul', 'ago', 'sep', 'oct', 'nov', 'dic']
# Elemento AIAG → parámetro con los nombres (o partes del nombre) de los documentos que se anexan solos.
PARAM_ANEXOS = {
    12: ('quimibond_sgi.ppap_anexos_12', 'Alcance del laboratorio'),
    17: ('quimibond_sgi.ppap_anexos_17', 'Certificado ISO 9001,Certificado ISO 14001,Certificado ISO 45001,'
                                         'MSDS *,F-P-C14-02 *'),
}
KINDS = [('dimensional', "Dimensional (elemento 9)"), ('material', "Material y desempeño (elemento 10)")]


class SgiPpapSample(models.Model):
    _name = 'sgi.ppap.sample'
    _description = "PPAP: tabla de 10 rollos (elementos 9 y 10)"
    _order = 'ppap_id, kind, sequence, id'

    ppap_id = fields.Many2one('sgi.ppap', string="PPAP", required=True, ondelete='cascade', index=True)
    kind = fields.Selection(KINDS, string="Tabla", required=True)
    sequence = fields.Integer(string="Secuencia", default=10)
    name = fields.Char(string="Característica", required=True)
    spec = fields.Char(string="Especificación")
    unit = fields.Char(string="Unidad")
    point_id = fields.Many2one('quality.point', string="Punto de control", ondelete='set null')
    v1 = fields.Float(string="Rollo 1", digits=(16, 4))
    v2 = fields.Float(string="Rollo 2", digits=(16, 4))
    v3 = fields.Float(string="Rollo 3", digits=(16, 4))
    v4 = fields.Float(string="Rollo 4", digits=(16, 4))
    v5 = fields.Float(string="Rollo 5", digits=(16, 4))
    v6 = fields.Float(string="Rollo 6", digits=(16, 4))
    v7 = fields.Float(string="Rollo 7", digits=(16, 4))
    v8 = fields.Float(string="Rollo 8", digits=(16, 4))
    v9 = fields.Float(string="Rollo 9", digits=(16, 4))
    v10 = fields.Float(string="Rollo 10", digits=(16, 4))
    n = fields.Integer(string="Rollos medidos")
    measured = fields.Char(string="Rollos con medición", help="Una «x» por columna medida y un «-» por la vacía.")
    result = fields.Selection([('ok', "OK"), ('no_ok', "NO OK")], string="Resultado")

    def _sgi_values(self):
        """Los valores medidos, en orden; un rollo sin medición de esta característica queda en blanco."""
        self.ensure_one()
        mask = (self.measured or '').ljust(SAMPLE_ROLLS, '-')
        return [self['v%d' % i] if mask[i - 1] == 'x' else None for i in range(1, SAMPLE_ROLLS + 1)]


class SgiPpapSampleFill(models.Model):
    _inherit = 'sgi.ppap'

    sample_ids = fields.One2many('sgi.ppap.sample', 'ppap_id', string="Tabla de 10 rollos")
    sample_lots = fields.Char(string="Lotes de la tabla", help="Lotes u órdenes de los 10 rollos de la tabla.")
    sample_period = fields.Char(string="Periodo de la tabla", help="Meses en que se midieron los 10 rollos.")
    sample_blank = fields.Char(string="Rollos sin medición", compute='_compute_sample_blank',
                               help="Columnas de la tabla en las que esa característica no se midió.")

    @api.depends('sample_ids.n')
    def _compute_sample_blank(self):
        for ppap in self:
            cortos = ppap.sample_ids.filtered(lambda s: s.n < SAMPLE_ROLLS)
            ppap.sample_blank = ", ".join("%s (%d de %d)" % (s.name, s.n, SAMPLE_ROLLS) for s in cortos) or False

    # ------------------------------------------------------------------
    # Ganchos: otros módulos dicen qué inspecciones cuentan y cómo se leen.
    # ------------------------------------------------------------------
    def _sgi_sample_checks(self, checks):
        """Inspecciones que entran a la tabla (todas, por default)."""
        return checks

    @api.model
    def _sgi_sample_roll(self, check):
        """Lo que identifica al rollo de la inspección: el lote; sin lote, la orden y la fecha; sin orden, la
        inspección misma."""
        if check.lot_ids:
            return ('lot', tuple(sorted(check.lot_ids.ids)))
        if check.production_id:
            return ('mo', check.production_id.id, check.control_date)
        return ('check', check.id)

    @api.model
    def _sgi_sample_lot(self, check):
        """Nombre del lote u orden del rollo, para el encabezado de la tabla."""
        return ", ".join(check.lot_ids.mapped('name')) or check.production_id.name or ''

    @api.model
    def _sgi_sample_spec(self, point):
        """Especificación de la característica como se escribe en la tabla."""
        lo, hi = point.tolerance_min, point.tolerance_max
        unit = (' %s' % point.norm_unit) if point.norm_unit else ''
        if not (lo or hi):
            return ''
        if hi < lo:
            return "mín. %g%s" % (lo, unit)
        return "%g – %g%s" % (lo, hi, unit)

    def _sgi_dimensional_words(self):
        return [w.strip().lower() for w in self.env['ir.config_parameter'].sudo().get_param(
            'quimibond_sgi.ppap_palabras_dimensionales',
            'masa,peso,gramaje,ancho,espesor,densidad,hilos,rendimiento').split(',') if w.strip()]

    # ------------------------------------------------------------------
    # Tabla
    # ------------------------------------------------------------------
    def _sgi_sample_rows(self):
        """([vals de sgi.ppap.sample], lotes, periodo): los 10 rollos medidos más recientes del producto."""
        self.ensure_one()
        variants = self._sgi_variants()
        if not variants:
            return [], False, False
        checks = self.env['quality.check'].search([
            ('product_id', 'in', variants.ids), ('test_type', '=', 'measure'),
            ('quality_state', 'in', ('pass', 'fail')), ('control_date', '!=', False)],
            order='control_date desc, id desc', limit=20000)
        checks = self._sgi_sample_checks(checks)
        keys, by_roll = [], {}
        for check in checks:
            key = self._sgi_sample_roll(check)
            if key not in by_roll:
                if len(keys) == SAMPLE_ROLLS:
                    continue
                keys.append(key)
                by_roll[key] = {}
            by_roll[key].setdefault(check.point_id, check)
        if not keys:
            return [], False, False
        keys.reverse()  # del más viejo al más nuevo, como la tabla de Calidad
        words = self._sgi_dimensional_words()
        chosen = self.env['quality.check'].browse(
            [c.id for k in keys for c in by_roll[k].values()])
        rows = []
        for seq, point in enumerate(chosen.point_id.sorted(lambda p: (p.sgi_characteristic or p.title or '', p.id))):
            name = point.sgi_characteristic or point.title or point.name
            vals = {'name': name, 'point_id': point.id, 'sequence': seq, 'unit': point.norm_unit or '',
                    'spec': self._sgi_sample_spec(point),
                    'kind': 'dimensional' if any(w in (name or '').lower() for w in words) else 'material'}
            mine, mask = [], ''
            for i, key in enumerate(keys, start=1):
                check = by_roll[key].get(point)
                if check:
                    vals['v%d' % i] = check.measure
                    mine.append(check)
                mask += 'x' if check else '-'
            vals.update(n=len(mine), measured=mask)
            vals['result'] = 'no_ok' if any(c.quality_state == 'fail' for c in mine) else 'ok'
            rows.append(vals)
        lots = []
        for key in keys:
            label = self._sgi_sample_lot(next(iter(by_roll[key].values())))
            if label and label not in lots:
                lots.append(label)
        dates = sorted(d for d in chosen.mapped('control_date') if d)
        period = False
        if dates:
            first, last = ('%s-%d' % (MESES[d.month - 1], d.year) for d in (dates[0], dates[-1]))
            period = first if first == last else '%s a %s' % (first, last)
        return rows, ", ".join(lots), period

    def _sgi_fill_samples(self):
        for ppap in self:
            rows, lots, period = ppap.sudo()._sgi_sample_rows()
            ppap.sample_ids.unlink()
            ppap.write({'sample_ids': [(0, 0, r) for r in rows], 'sample_lots': lots or False,
                        'sample_period': period or False})

    def _sgi_sample_found(self, dimensional):
        """(None, estado, nota) de la tabla de 10 rollos para el elemento 9 o 10; None si no hay tabla."""
        rows = self.sample_ids.filtered(lambda s: s.kind == ('dimensional' if dimensional else 'material'))
        if not rows:
            return None
        bad = rows.filtered(lambda s: s.result == 'no_ok')
        note = "Tabla de %d rollos (%s; %s): %s." % (
            SAMPLE_ROLLS, self.sample_period or 'sin fecha', self.sample_lots or 'sin lote',
            ", ".join(rows.mapped('name')))
        if bad:
            return (None, False, note + " NO OK: %s; explíquelo en el PSW." % ", ".join(bad.mapped('name')))
        return (None, 'listo', note + " Todas OK.")

    def _sgi_prod_fallback(self, found, dimensional, project=None):
        """57.210.0: sin resultados del desarrollo, primero la tabla de 10 rollos; si no hay, la estadística.
        57.214.0: un no conforme de la corrida del desarrollo tampoco se tapa con la tabla."""
        if found and found[1]:
            return found
        if self._sgi_dev_no_conforme(project, dimensional):
            return found
        prod = super()._sgi_prod_fallback(found, dimensional, project)
        table = self._sgi_sample_found(dimensional)
        if not table:
            return prod
        if prod and prod is not found:
            return (None, table[1], table[2] + " " + prod[2])
        return table

    # ------------------------------------------------------------------
    # Anexos
    # ------------------------------------------------------------------
    def _sgi_attach_documents(self):
        """Agrega a los anexos de los elementos 12 y 17 los documentos configurados que haya en Documentos."""
        if 'documents.document' not in self.env:
            return
        Doc = self.env['documents.document'].sudo()
        get = self.env['ir.config_parameter'].sudo().get_param
        for ppap in self:
            code = (ppap.product_tmpl_id.default_code or '').strip()
            for seq, (param, default) in PARAM_ANEXOS.items():
                element = ppap.element_ids.filtered(lambda e: e.template_id.sequence == seq)[:1]
                if not element:
                    continue
                found = self.env['ir.attachment']
                for pattern in [p.strip() for p in (get(param, default) or '').split(',') if p.strip()]:
                    by_product = pattern.endswith('*')
                    pattern = pattern.rstrip('* ').strip()
                    if not pattern or (by_product and not code):
                        continue
                    domain = [('type', '=', 'binary'), ('attachment_id', '!=', False), ('name', 'ilike', pattern)]
                    if by_product:
                        domain.append(('name', 'ilike', code))
                    doc = Doc.search(domain, order='create_date desc, id desc', limit=1)
                    if doc:
                        found |= doc.attachment_id
                new = found - element.attachment_ids
                if new:
                    element.write({'attachment_ids': [(4, a.id) for a in new]})

    def _sgi_fill_from_odoo(self, post=False):
        todo = self.filtered(lambda p: p.state == 'preparacion')
        todo._sgi_fill_samples()
        todo._sgi_attach_documents()
        return super()._sgi_fill_from_odoo(post=post)
