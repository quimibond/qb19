# -*- coding: utf-8 -*-
"""Avisos de proceso: fuera de especificación y fuera de control.

Al pasar un libro se revisan sus mediciones medidas desde la fecha del parámetro
``qb_calidad_mediciones.alertas_desde`` (se pone sola al instalar: el historial no avisa; vacío apaga los avisos).

* **Fuera de especificación**: un rollo cuyo promedio cae fuera de la tolerancia del libro (inspección «Fallido»).
* **Fuera de control** (manual SPC de AIAG, carta de individuales con todos los rollos del punto): un rollo fuera de la
  media ± 3 σ dentro, o 7 seguidos del mismo lado de la media. Pide al menos 20 rollos. Avisa aunque el rollo esté en
  especificación: el proceso cambió.

Un aviso (actividad) por característica y orden, en la primera medición que lo disparó, con la clave del SGI para no
repetirlo. Va al usuario del parámetro ``qb_calidad_mediciones.usuario_alertas``; si no hay, al responsable del punto de
control; si no, al Jefe de Calidad del SGI (el mismo que recibe «Salida sin CoA»)."""
import logging

from odoo import api, fields, models

from odoo.addons.quimibond_sgi.models.sgi_calendar import sgi_add_business_days, sgi_today

from . import calculos

_logger = logging.getLogger(__name__)

PARAM_DESDE = 'qb_calidad_mediciones.alertas_desde'
PARAM_USUARIO = 'qb_calidad_mediciones.usuario_alertas'
# Tope de avisos nuevos por lectura de un libro: un libro con muchos rollos atrasados no inunda la bandeja; los que
# no caben salen en las lecturas siguientes (la clave del SGI evita repetir los que ya están).
MAX_AVISOS_POR_LIBRO = 20
RAZONES = {'limite': "fuera de los límites de control (media ± 3 σ)",
           'racha': "7 rollos seguidos del mismo lado de la media"}


class QualityCheck(models.Model):
    _inherit = 'quality.check'

    @api.model
    def _qb_alertas_desde(self):
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_DESDE)
        return fields.Date.to_date(valor) if valor else None

    @api.model
    def _qb_usuario_alertas(self, punto):
        valor = (self.env['ir.config_parameter'].sudo().get_param(PARAM_USUARIO) or '').strip()
        if valor.isdigit():
            user = self.env['res.users'].sudo().browse(int(valor)).exists()
            if user.active:
                return user.id
        if punto.user_id.active:
            return punto.user_id.id
        return self.env['stock.picking']._sgi_coa_notice_user_id()

    @api.model
    def _qb_accion_mediciones(self, domain, nombre, contexto=None):
        """La acción «Mediciones de los libros» (sus vistas de lista, carta y pivote) con otro dominio."""
        action = self.env['ir.actions.act_window']._for_xml_id('qb_calidad_mediciones.qb_medicion_action')
        action.update(name=nombre, domain=domain, context=dict({'create': False}, **(contexto or {})))
        return action

    def _qb_grupo(self):
        return self.qb_orden_libro or ', '.join(self.lot_ids.mapped('name')) or '-'

    @api.model
    def _qb_revisar_alertas(self, ref_base):
        desde = self._qb_alertas_desde()
        if not desde:
            return
        # Por la fecha del libro: una medición sin fecha toma la de la lectura y avisaría de todo el historial.
        nuevos = self.sudo().search([('qb_libro_ref', '=like', ref_base + ' · columna %'),
                                     ('qb_fecha_libro', '>=', desde), ('qb_fecha_libro', '<=', sgi_today(self.env))])
        if not nuevos:
            return
        try:
            with self.env.cr.savepoint():
                # Sin correo de «se le asignó una actividad»: el aviso queda en la campana y en Mis pendientes.
                nuevos = nuevos.with_context(mail_activity_quick_update=True, qb_avisos_cupo=[MAX_AVISOS_POR_LIBRO])
                nuevos._qb_avisar_fuera_spec()
                nuevos._qb_avisar_fuera_control()
        except Exception:  # noqa: BLE001 — un aviso que falla nunca detiene la lectura del libro
            _logger.exception("No se pudieron revisar los avisos de proceso de %s", ref_base)

    def _qb_avisar(self, tipo, titulo, detalle):
        """Un aviso por punto y orden (``tipo`` es la clave); ``self`` = las mediciones que lo disparan."""
        cupo = self.env.context.get('qb_avisos_cupo')
        if cupo is not None:
            if cupo[0] <= 0:
                return
            cupo[0] -= 1
        primera = self.sorted(lambda c: (c.qb_fecha_libro or fields.Date.today(), c.id))[0]
        punto = primera.point_id
        grupo = primera._qb_grupo()
        hoy = sgi_today(self.env)
        nota = "%s<br/>Producto: %s. Característica: %s. Especificación del libro: %s.<br/>%s" % (
            titulo, primera.product_id.display_name, punto.sgi_characteristic or punto.title or '',
            primera.qb_especificacion or '-', '<br/>'.join(detalle))
        self.env['sgi.cron'].sudo()._sgi_schedule(
            primera, "%s: %s, orden %s" % (titulo, punto.sgi_characteristic or punto.title, grupo), nota,
            self._qb_usuario_alertas(punto), date_deadline=sgi_add_business_days(self.env, hoy, 1),
            key='%s:%d:%s' % (tipo, punto.id, grupo))

    @staticmethod
    def _qb_linea(check, extra=''):
        return "Rollo %s (%s): %.4g %s%s" % (
            check.qb_rollo_libro or '-', fields.Date.to_string(check.qb_fecha_libro) if check.qb_fecha_libro else '-',
            check.measure, check.norm_unit or '', extra)

    def _qb_avisar_fuera_spec(self):
        grupos = {}
        for check in self.filtered(lambda c: c.quality_state == 'fail' and c.point_id):
            grupos.setdefault((check.point_id.id, check._qb_grupo()), []).append(check.id)
        for ids in grupos.values():
            checks = self.browse(ids)
            checks._qb_avisar('qb_fuera_spec', "Fuera de especificación",
                              [self._qb_linea(c) for c in checks.sorted(lambda c: (c.qb_fecha_libro or fields.Date.today(), c.id))])

    def _qb_avisar_fuera_control(self):
        for punto in self.point_id:
            serie = self.sudo().search([('point_id', '=', punto.id), ('measure', '!=', False),
                                        ('qb_fecha_libro', '!=', False)], order='qb_fecha_libro, id')
            idx = {c.id: i for i, c in enumerate(serie)}
            revisar = [idx[c.id] for c in self if c.point_id == punto and c.id in idx]
            marcados = calculos.fuera_de_control(serie.mapped('measure'), revisar)
            if not marcados:
                continue
            lim = calculos.limites_control(serie.mapped('measure'))
            grupos = {}
            for i, razones in marcados.items():
                check = serie[i]
                grupos.setdefault(check._qb_grupo(), []).append((check, razones))
            for lista in grupos.values():
                checks = self.browse([c.id for c, _r in lista])
                detalle = ["Carta de %d rollos: media %.4g, límites de control %.4g a %.4g." % (
                    len(serie), lim[0], lim[2], lim[3])]
                detalle += [self._qb_linea(c, " — " + ", ".join(RAZONES[r] for r in razones)) for c, razones in lista]
                checks._qb_avisar('qb_fuera_control', "Proceso fuera de control", detalle)
