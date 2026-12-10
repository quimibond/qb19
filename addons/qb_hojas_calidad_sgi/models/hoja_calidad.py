# -*- coding: utf-8 -*-
import base64
import json
import logging

from odoo import api, fields, models, _
from odoo.addons.qb_calidad_drive.models import libro as lector

_logger = logging.getLogger(__name__)


class QualityCheck(models.Model):
    _inherit = 'quality.check'

    qb_hoja_id = fields.Many2one('mrp.hoja.calidad', string="Libro de calidad", readonly=True, index=True,
                                 ondelete='set null', copy=False,
                                 help="Libro de Rama o de Revisión de tela acabada de donde salió esta medición.")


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
        Volcado = self.env['qb.calidad.volcado']
        producto = Volcado._qb_producto(self.articulo)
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
        partes = Volcado._qb_volcar(celdas, producto, self.tipo, _("Libro %s", self.name), 'libro %s' % self.id,
                                    existentes=self.qb_check_ids.sudo(), vals_origen={'qb_hoja_id': self.id})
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
