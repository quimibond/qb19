# -*- coding: utf-8 -*-
"""Certificado de calidad por embarque armado con las mediciones del libro de Inspección.

Hoy el laboratorio arma el CoA fuera de Odoo y la salida queda «Pendiente» (163 salidas desde junio de 2026 a clientes
que lo exigen, ninguna con CoA adjunto, revisado el 10-dic-2026). Aquí, por cada producto y lote de la salida se juntan
las mediciones de **Inspección** (tela acabada; Rama no va al cliente) de ese lote y se resume cada característica:
especificación del libro, rollos medidos, mínimo, máximo, promedio y dictamen.

El CoA se genera y se adjunta solo si **cada lote** de la salida tiene mediciones y **ninguna** característica con
tolerancia sale «No conforme». Si falta algo, no se adjunta nada y la salida dice qué falta (sigue «Pendiente» y el
aviso «Salida sin CoA» del SGI sigue abierto). Una característica sin tolerancia arriba y abajo en el libro
(«MÁX -3») se reporta con su especificación y sin dictamen. Adjuntar no manda nada: el envío al cliente es con el
botón «Enviar CoA», y se deja un aviso «CoA listo para enviar».

Se intenta al validar la salida (parámetro ``qb_calidad_mediciones.coa_automatico``, encendido al instalar) y cada noche
para las salidas de los últimos 30 días que siguen pendientes (las mediciones pueden llegar después del embarque)."""
import logging
from datetime import timedelta

from odoo import api, fields, models, _
from odoo.exceptions import UserError

from . import calculos

_logger = logging.getLogger(__name__)

PARAM_AUTO = 'qb_calidad_mediciones.coa_automatico'
DIAS_REINTENTO = 30
DICTAMEN = {'conforme': "Conforme / Pass", 'no_conforme': "No conforme / Fail",
            'sin_tolerancia': "Ver especificación / See spec", 'sin_datos': "—"}


class StockPicking(models.Model):
    _inherit = 'stock.picking'

    # ------------------------------------------------------------------ datos
    def _qb_coa_lineas(self):
        """[{product, lot, qty, uom, caracteristicas: [...], problema}] de la salida, un renglón por producto y lote."""
        self.ensure_one()
        Check = self.env['quality.check'].sudo()
        Volcado = self.env['qb.calidad.volcado']
        grupos = {}
        for ml in self.move_line_ids.filtered(lambda m: m.quantity):
            clave = (ml.product_id.id, ml.lot_id.id)
            g = grupos.setdefault(clave, {'product': ml.product_id, 'lot': ml.lot_id, 'qty': 0.0,
                                         'uom': ml.product_uom_id})
            g['qty'] += ml.quantity
        lineas = []
        for g in grupos.values():
            g['caracteristicas'], g['problema'] = [], False
            if not g['lot']:
                g['problema'] = _("%s sale sin lote: no se puede ligar con sus mediciones.",
                                  g['product'].display_name)
                lineas.append(g)
                continue
            checks = Check.search([('lot_ids', 'in', g['lot'].ids), ('qb_etapa', '=', 'inspeccion'),
                                   ('product_id', 'in', Volcado._qb_productos_del_lote(g['product']).ids),
                                   ('point_id', '!=', False)], order='control_date, id')
            por_punto = {}
            for check in checks:
                por_punto.setdefault(check.point_id, []).append(check)
            for punto, lista in sorted(por_punto.items(), key=lambda kv: kv[1][0].qb_libro_ref or ''):
                tiene_tol = bool(punto.tolerance_min or punto.tolerance_max)
                res = calculos.resumen([c.measure for c in lista], punto.tolerance_min if tiene_tol else None,
                                       punto.tolerance_max if tiene_tol else None)
                res.update(caracteristica=punto.sgi_characteristic or punto.title or punto.name,
                           unidad=punto.norm_unit or lista[-1].norm_unit or '',
                           especificacion=next((c.qb_especificacion for c in reversed(lista) if c.qb_especificacion),
                                               '') or ('%g – %g' % (punto.tolerance_min, punto.tolerance_max)
                                                       if tiene_tol else ''),
                           texto=DICTAMEN[res['dictamen']])
                g['caracteristicas'].append(res)
            if not g['caracteristicas']:
                g['problema'] = _("El lote %(l)s de %(p)s no tiene mediciones del libro de Inspección.",
                                  l=g['lot'].name, p=g['product'].display_name)
            else:
                malas = [c['caracteristica'] for c in g['caracteristicas'] if c['dictamen'] == 'no_conforme']
                if malas:
                    g['problema'] = _("El lote %(l)s de %(p)s tiene rollos fuera de especificación en: %(c)s.",
                                      l=g['lot'].name, p=g['product'].display_name, c=', '.join(malas))
            lineas.append(g)
        return lineas

    # ------------------------------------------------------------------ generar
    def _qb_coa_generar(self):
        """Genera y adjunta el CoA de cada salida que lo pide y lo tiene completo. Devuelve {picking: problema}
        de las que no se pudo (sin tocar nada en ellas)."""
        problemas = {}
        reporte = self.env.ref('qb_calidad_mediciones.action_report_coa_embarque')
        for picking in self:
            if not picking.sgi_requires_coa or picking.sgi_coa_status != 'pendiente':
                continue
            lineas = picking._qb_coa_lineas()
            faltan = [lin['problema'] for lin in lineas if lin['problema']]
            if not lineas:
                faltan = [_("La salida no tiene productos hechos.")]
            if faltan:
                problemas[picking] = faltan
                continue
            pdf, _tipo = self.env['ir.actions.report'].sudo()._render_qweb_pdf(reporte.report_name, picking.ids)
            adjunto = self.env['ir.attachment'].sudo().create({
                'name': 'CoA %s.pdf' % picking.name.replace('/', '-'), 'type': 'binary', 'raw': pdf,
                'mimetype': 'application/pdf', 'res_model': 'stock.picking', 'res_id': picking.id})
            picking._sgi_coa_register(adjunto)
            picking.message_post(body=_("CoA generado con las mediciones del libro de Inspección (%s lote(s)). "
                                        "Revíselo y mándelo con «Enviar CoA».", len(lineas)),
                                 attachment_ids=adjunto.ids)
            self.env['sgi.cron'].sudo()._sgi_schedule(
                picking, _("CoA listo para enviar: %s", picking.name),
                _("El CoA se generó con las mediciones del laboratorio. Revíselo y mándelo al cliente con «Enviar "
                  "CoA»; el aviso se cierra solo."),
                picking._sgi_coa_notice_user_id(), key='qb_coa_listo:%d' % picking.id)
        return problemas

    def action_qb_coa_generar(self):
        problemas = self._qb_coa_generar()
        if len(self) == 1 and problemas:
            raise UserError(_("No se generó el CoA:\n%s", '\n'.join(problemas[self])))
        for picking, faltan in problemas.items():
            picking.message_post(body=_("No se pudo generar el CoA con las mediciones: %s", ' '.join(faltan)))
        hechos = len(self.filtered(lambda p: p.sgi_coa_status == 'adjunto'))
        return {'type': 'ir.actions.client', 'tag': 'display_notification', 'params': {
            'type': 'success' if not problemas else 'warning', 'title': _("CoA con las mediciones"),
            'message': _("%(h)s con CoA adjunto; %(p)s sin generar (la razón quedó en cada salida).",
                         h=hechos, p=len(problemas)),
            'next': {'type': 'ir.actions.client', 'tag': 'soft_reload'}}}

    def action_qb_coa_vista_previa(self):
        self.ensure_one()
        return self.env.ref('qb_calidad_mediciones.action_report_coa_embarque').report_action(self)

    def action_qb_coa_enviar(self):
        self.ensure_one()
        if not self.sgi_coa_attachment_ids:
            raise UserError(_("La salida no tiene CoA adjunto."))
        destinatarios = self._sgi_coa_recipients()
        if not destinatarios:
            raise UserError(_("Indique en el cliente a quién se manda el CoA («Reciben el CoA»)."))
        self._sgi_coa_send(self.sgi_coa_attachment_ids, destinatarios)
        acts = self.env['mail.activity'].sudo().search([
            ('res_model', '=', 'stock.picking'), ('res_id', '=', self.id), ('sgi_cron_key', '=like', 'qb_coa_listo:%')])
        if acts:
            self.env['sgi.cron'].sudo()._sgi_close_activities(acts, "CoA enviado")
        return True

    # ------------------------------------------------------------------ automático
    @api.model
    def _qb_coa_automatico(self):
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_AUTO) or ''
        return valor.strip().lower() in ('1', 'true', 'yes', 'si', 'sí')

    def _action_done(self):
        res = super()._action_done()
        if self._qb_coa_automatico():
            pendientes = self.filtered(lambda p: p.state == 'done' and p.sgi_coa_status == 'pendiente')
            for picking in pendientes:
                try:
                    with self.env.cr.savepoint():
                        problemas = picking._qb_coa_generar()
                        if problemas:
                            picking.message_post(body=_("No se generó el CoA con las mediciones: %s",
                                                        ' '.join(problemas[picking])))
                except Exception:  # noqa: BLE001 — el CoA nunca detiene el embarque
                    _logger.exception("No se pudo generar el CoA de la salida %s", picking.id)
        return res

    @api.model
    def cron_qb_coa_pendientes(self):
        """Cada noche: salidas de los últimos 30 días que siguen pendientes (las mediciones llegan después)."""
        if not self._qb_coa_automatico():
            return
        desde = fields.Datetime.now() - timedelta(days=DIAS_REINTENTO)
        pendientes = self.sudo().search([('sgi_coa_status', '=', 'pendiente'), ('state', '=', 'done'),
                                         ('date_done', '>=', desde)])
        for picking in pendientes:
            try:
                with self.env.cr.savepoint():
                    picking._qb_coa_generar()
            except Exception:  # noqa: BLE001 — una salida que falla no detiene a las demás
                _logger.exception("No se pudo generar el CoA de la salida %s", picking.id)
