# -*- coding: utf-8 -*-
import base64
import json
import logging
from datetime import datetime, time

from odoo import api, fields, models, _
from odoo.exceptions import UserError

from . import libro as lector

_logger = logging.getLogger(__name__)


class QualityCheck(models.Model):
    _inherit = 'quality.check'

    qb_hoja_id = fields.Many2one('mrp.hoja.calidad', string="Libro de calidad", readonly=True, index=True,
                                 ondelete='set null', copy=False,
                                 help="Libro de Rama o de Revisión de tela acabada de donde salió esta medición.")
    qb_hoja_ref = fields.Char(string="Celda del libro", readonly=True, index=True, copy=False,
                              help="Libro, columna (rollo) y característica: identifica la medición para no "
                                   "duplicarla al volver a leer el libro.")


class MrpHojaCalidad(models.Model):
    _inherit = 'mrp.hoja.calidad'

    qb_check_ids = fields.One2many('quality.check', 'qb_hoja_id', string="Mediciones en Calidad")
    qb_check_count = fields.Integer(string="Mediciones", compute='_compute_qb_check_count')
    qb_leido_el = fields.Datetime(string="Leído el", readonly=True, copy=False)
    qb_revision_leida = fields.Char(string="Revisión leída", readonly=True, copy=False)
    qb_lectura = fields.Text(string="Resultado de la lectura", readonly=True, copy=False)

    def _compute_qb_check_count(self):
        data = self.env['quality.check'].sudo()._read_group(
            [('qb_hoja_id', 'in', self.ids)], ['qb_hoja_id'], ['__count'])
        counts = {hoja.id: n for hoja, n in data}
        for hoja in self:
            hoja.qb_check_count = counts.get(hoja.id, 0)

    # ------------------------------------------------------------------ lectura del documento
    def _qb_contenido(self):
        """JSON base y revisiones vigentes del documento de hoja de cálculo."""
        doc = self.documento_id.sudo()
        if hasattr(doc, '_get_spreadsheet_serialized_snapshot') and hasattr(doc, '_build_spreadsheet_messages'):
            data = json.loads(doc._get_spreadsheet_serialized_snapshot())
            return data, doc._build_spreadsheet_messages()
        raw = base64.b64decode(doc.spreadsheet_snapshot) if doc.spreadsheet_snapshot else doc.spreadsheet_data
        data = json.loads(raw or '{}')
        revs = doc.with_context(active_test=True).spreadsheet_revision_ids.sorted('id')
        return data, [dict(json.loads(r.commands), nextRevisionId=r.revision_uuid) for r in revs]

    # ------------------------------------------------------------------ producto, puntos y rollos
    def _qb_producto(self):
        self.ensure_one()
        Product = self.env['product.product'].sudo()
        return Product.search([('default_code', '=', self.articulo)], limit=1) or \
            Product.search([('default_code', '=', 'I' + (self.articulo or ''))], limit=1)

    def _qb_caracteristica(self, car):
        """Nombre de la característica en Calidad. 1.1.0: lo medido a la salida de la Rama es otra etapa que lo
        de Revisión de tela acabada (otro rollo, otra especificación), así que va en su propio punto: «PESO ·
        RAMA». El estudio de habilidad de Calidad (F-IT-P-C14-02-01) sale del libro de Rama."""
        return '%s · RAMA' % car['nombre'] if self.tipo == 'rama' else car['nombre']

    def _qb_punto(self, producto, car, cache):
        """Punto de control con medida de la característica para el producto. Si no existe, se crea con la
        especificación del propio libro, «Bajo pedido» para que Odoo no genere inspecciones en las órdenes."""
        etiqueta = self._qb_caracteristica(car)
        clave = lector._norm(etiqueta)
        if clave in cache:
            return cache[clave]
        Point = self.env['quality.point'].sudo()
        tipo = self.env.ref('quality_control.test_type_measure')
        candidatos = Point.search([('product_ids', 'in', producto.ids), ('test_type_id', '=', tipo.id)])
        punto = candidatos.filtered(
            lambda p: lector._norm(p.sgi_characteristic or p.title or p.name) == clave)[:1]
        if not punto:
            picking_type = self.env['stock.picking.type'].sudo().search(
                [('code', '=', 'mrp_operation'), ('company_id', 'in', (producto.company_id or self.env.company).ids)],
                limit=1)
            team = self.env['quality.alert.team'].sudo().search([], limit=1)
            if not picking_type or not team:
                raise UserError(_("Falta un tipo de operación de fabricación o un equipo de calidad para crear el "
                                  "punto de control de %s.", clave))
            vals = {
                'title': etiqueta.capitalize(), 'sgi_characteristic': etiqueta, 'test_type_id': tipo.id,
                'product_ids': [(6, 0, producto.ids)], 'picking_type_ids': [(6, 0, picking_type.ids)],
                'team_id': team.id, 'measure_on': 'product', 'measure_frequency_type': 'on_demand',
                'norm_unit': car['unidad'],
                'note': _("Creado al leer el libro %(libro)s (%(tipo)s). Método %(m)s, especificación «%(s)s».",
                          libro=self.name, tipo=dict(self._fields['tipo'].selection).get(self.tipo, ''),
                          m=car['metodo'] or '-', s=car['spec'] or '-'),
            }
            if car['minimo'] is not None:
                vals.update(norm=car['nominal'], tolerance_min=car['minimo'], tolerance_max=car['maximo'])
            punto = Point.create(vals)
        cache[clave] = punto
        return punto

    def _qb_rollo(self, rollo):
        """Lote del rollo: por el nombre del rollo final (lote) o por la orden y el número de rollo."""
        texto = str(rollo.get('rollo') or '').strip()
        if not texto:
            return self.env['stock.lot'], None
        Final = self.env['mrp.rollo.final'].sudo()
        final = Final.search([('name', '=', texto)], limit=1)
        orden = self.env['mrp.production']
        if rollo.get('orden'):
            orden = self.env['mrp.production'].sudo().search([('name', '=', str(rollo['orden']).strip())], limit=1)
        if not final and orden:
            num = lector.numero(texto)
            if num is not None:
                final = Final.search(['|', ('production_id', '=', orden.id), ('production_m_id', '=', orden.id),
                                      ('secuencia', '=', int(num))], limit=1)
        lote = final.lot_id or self.env['stock.lot'].sudo().search([('name', '=', texto)], limit=1)
        return lote, (orden or final.production_m_id or final.production_id or None)

    # ------------------------------------------------------------------ pasar mediciones
    def action_qb_pasar_mediciones(self):
        for hoja in self:
            hoja._qb_pasar_mediciones(forzar=True)
        return True

    def _qb_pasar_mediciones(self, forzar=False):
        self.ensure_one()
        doc = self.documento_id.sudo()
        if not forzar and doc.current_revision_uuid and doc.current_revision_uuid == self.qb_revision_leida:
            return
        producto = self._qb_producto()
        if not producto:
            self.sudo().write({'qb_leido_el': fields.Datetime.now(), 'qb_lectura': _(
                "No hay producto con la clave %s ni I%s: no se pasan mediciones.", self.articulo, self.articulo)})
            return
        data, revisiones = self._qb_contenido()
        libro = lector.leer(data, revisiones)
        celdas = libro.hoja(lector.HOJA_CAPTURA)
        if celdas is None:
            self.sudo().write({'qb_leido_el': fields.Datetime.now(), 'qb_lectura': _(
                "El libro no tiene la hoja «%s».", lector.HOJA_CAPTURA)})
            return
        caracteristicas, rollos = lector.leer_captura(celdas)
        Check = self.env['quality.check'].sudo()
        existentes = {c.qb_hoja_ref: c for c in Check.search([('qb_hoja_id', '=', self.id)])}
        vistos, puntos, sin_lote, sin_tol = set(), {}, 0, set()
        creados = cambiados = 0
        for rollo in rollos:
            lote, orden = self._qb_rollo(rollo)
            if rollo.get('rollo') and not lote:
                sin_lote += 1
            when = datetime.combine(rollo['fecha'], time(12)) if rollo.get('fecha') else fields.Datetime.now()
            for car in caracteristicas:
                medidas = rollo['valores'].get(car['nombre'])
                if not medidas:
                    continue
                ref = 'libro %s · columna %s · %s' % (self.id, lector.col_a_letras(rollo['columna']), car['nombre'])
                vistos.add(ref)
                punto = self._qb_punto(producto, car, puntos)
                valor = round(sum(medidas) / len(medidas), 6)
                if punto.tolerance_min or punto.tolerance_max:
                    estado = 'pass' if punto.tolerance_min <= valor <= punto.tolerance_max else 'fail'
                else:
                    estado = 'none'
                    sin_tol.add(car['nombre'])
                nota = _("Rollo %(r)s, orden %(o)s, evento %(e)s, laboratorista %(l)s. Repeticiones: %(m)s.",
                         r=rollo.get('rollo') or '-', o=rollo.get('orden') or '-', e=rollo['evento'],
                         l=rollo.get('laboratorista') or '-', m=', '.join('%g' % m for m in medidas))
                vals = {'measure': valor, 'quality_state': estado, 'lot_ids': [(6, 0, lote.ids)],
                        'control_date': when, 'note': nota,
                        'production_id': orden.id if orden and orden._name == 'mrp.production' else False}
                check = existentes.get(ref)
                if check:
                    if check.measure != valor or check.quality_state != estado or check.lot_ids != lote:
                        check.write(vals)
                        cambiados += 1
                    continue
                vals.update({'point_id': punto.id, 'product_id': producto.id, 'test_type_id': punto.test_type_id.id,
                             'team_id': punto.team_id.id, 'company_id': producto.company_id.id or self.env.company.id,
                             'title': punto.title, 'qb_hoja_id': self.id, 'qb_hoja_ref': ref})
                Check.create(vals)
                creados += 1
        borrar = Check.browse([c.id for r, c in existentes.items() if r not in vistos])
        borrados = len(borrar)
        borrar.unlink()
        partes = [_("%(n)s rollo(s) con mediciones en %(c)s característica(s): %(a)s nuevas, %(m)s cambiadas, "
                    "%(b)s borradas (ya no están en el libro).", n=len(rollos), c=len(caracteristicas), a=creados,
                    m=cambiados, b=borrados)]
        if sin_lote:
            partes.append(_("%s rollo(s) sin lote encontrado en Odoo (cuentan para el Cpk, sin trazabilidad).",
                            sin_lote))
        if sin_tol:
            partes.append(_("Sin tolerancia numérica en el libro (no se dictaminan): %s.", ', '.join(sorted(sin_tol))))
        if libro.avisos:
            partes.append(_("Comandos de la hoja no interpretados: %s. Revise que los valores coincidan.",
                            ', '.join(sorted(set(libro.avisos)))))
        self.sudo().write({'qb_leido_el': fields.Datetime.now(), 'qb_revision_leida': doc.current_revision_uuid,
                           'qb_lectura': '\n'.join(partes)})

    @api.model
    def cron_qb_pasar_mediciones(self):
        """Libros de Rama y de Revisión de tela acabada (vigentes y cerrados aún sin leer) que cambiaron desde la
        última lectura. Un libro que falla no detiene a los demás."""
        libros = self.with_context(active_test=False).search([
            ('tipo', 'in', ('rama', 'inspeccion')), '|', ('active', '=', True), ('qb_leido_el', '=', False)])
        for hoja in libros:
            try:
                with self.env.cr.savepoint():
                    hoja._qb_pasar_mediciones()
            except Exception as exc:  # noqa: BLE001 — se anota y sigue con el siguiente libro
                _logger.exception("No se pudo leer el libro %s", hoja.id)
                hoja.sudo().write({'qb_leido_el': fields.Datetime.now(),
                                   'qb_lectura': _("Error al leer el libro: %s", exc)})

    def action_qb_ver_mediciones(self):
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window', 'name': _("Mediciones de %s", self.name), 'res_model': 'quality.check',
            'view_mode': 'list,pivot,graph,form', 'domain': [('qb_hoja_id', '=', self.id)],
            'context': {'create': False},
        }
