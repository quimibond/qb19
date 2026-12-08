"""Origen de cada oportunidad que entra por el sitio.

Cada formulario del sitio B2B manda un campo oculto ``qb_origen``. Aquí se
convierte en una etiqueta de CRM («Web · Cotización», «Web · Diseñador»…)
para que Ventas y el resumen mensual sepan de qué página vino cada
oportunidad. La fuente y la campaña (enlaces con ``utm_source``…) las pone
Odoo solo desde la visita; el medio «Website» también.
"""
import json
import logging
import re

from odoo.addons.website_crm.controllers.website_form import WebsiteForm
from odoo.http import request

# clave que manda el formulario → etiqueta en CRM
ORIGENES = {
    'cotizar': 'Web · Cotización',
    'disenador': 'Web · Diseñador',
    'mercado': 'Web · Mercado',
    'automotriz': 'Web · Compradores automotrices',
    'ficha': 'Web · Ficha técnica',
    'llamada': 'Web · Llamada',
    'certificados': 'Web · Certificados',
    # Lo que llega sin origen: una página vieja con formulario o un envío directo.
    'contacto': 'Web · Contacto',
}
# Campo que una persona no ve y un robot sí llena: con algo escrito, la solicitud se descarta.
CAMPO_TRAMPA = 'qb_sitio_web'

_logger = logging.getLogger(__name__)
PREFIJO_ETIQUETA = 'Web · '

RE_RENGLON_ORIGEN = re.compile(r'^\s*qb_origen\s*:.*\n?', re.M)


def etiqueta_origen(env, origen):
    """La etiqueta de CRM del origen; se crea la primera vez."""
    nombre = ORIGENES.get(origen)
    if not nombre:
        return env['crm.tag']
    Tag = env['crm.tag'].sudo()
    return Tag.search([('name', '=', nombre)], limit=1) or Tag.create({'name': nombre})


def vendedor_llamada(website, mercado):
    """Quién atiende la solicitud: confección tiene su vendedor; lo demás, el general.

    El mercado llega como lo ve el visitante: «Confección» o, en /en, «Apparel».
    """
    sitio = website.sudo()
    if (mercado or '').strip().lower().startswith(('confecc', 'apparel')) and sitio.qb_llamadas_confeccion_user_id:
        return sitio.qb_llamadas_confeccion_user_id
    return sitio.qb_llamadas_user_id


class QuimibondFormulario(WebsiteForm):

    def _handle_website_form(self, model_name, **kwargs):
        del_sitio = model_name == 'crm.lead' and request.website.qb_diseno_b2b
        if del_sitio:
            trampa = (request.params.pop(CAMPO_TRAMPA, None) or '').strip()
            kwargs.pop(CAMPO_TRAMPA, None)
            if trampa:
                _logger.info('Solicitud del sitio descartada: llenó el campo trampa.')
                return json.dumps({'id': 0})
        respuesta = super()._handle_website_form(model_name, **kwargs)
        if del_sitio:
            try:
                datos = json.loads(respuesta)
            except (TypeError, ValueError):
                datos = None
            id_lead = isinstance(datos, dict) and datos.get('id')
            if id_lead:
                # El aviso nunca debe tirar la solicitud: ya está guardada.
                try:
                    with request.env.cr.savepoint():
                        request.env['crm.lead'].sudo().browse(id_lead)._qb_solicitud_recibida(request.website)
                except Exception:
                    _logger.exception('Solicitud del sitio %s: no se pudo avisar ni agendar.', id_lead)
        return respuesta

    def insert_record(self, request, model_sudo, values, custom, meta=None):
        if model_sudo.model == 'crm.lead' and request.website.qb_diseno_b2b:
            origen = (request.params.get('qb_origen') or '').strip()
            if origen not in ORIGENES:
                origen = 'contacto'
            # El campo oculto no es del modelo: Odoo lo agrega al texto de la
            # oportunidad. Se quita de ahí y queda como etiqueta.
            custom = RE_RENGLON_ORIGEN.sub('', custom or '')
            values['tag_ids'] = [(4, etiqueta_origen(request.env, origen).id)]
            # Toda solicitud del sitio sale con vendedor: sin él no hay aviso
            # y la oportunidad se queda sin abrir (Lamitex, 2026-11-25).
            if not values.get('user_id'):
                vendedor = vendedor_llamada(request.website, request.params.get('Mercado'))
                if vendedor:
                    values['user_id'] = vendedor.id
            # Entra como oportunidad, al tablero: en el menú «Leads» nadie la veía.
            values['type'] = 'opportunity'
            # El aviso al vendedor es el correo con la solicitud completa
            # (models/solicitudes.py), no el «Te asignaron…» de Odoo.
            request.update_context(mail_auto_subscribe_no_notify=True)
        return super().insert_record(request, model_sudo, values, custom, meta=meta)
