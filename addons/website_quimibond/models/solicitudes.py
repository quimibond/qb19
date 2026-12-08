"""Que cada solicitud del sitio se atienda.

Una solicitud del sitio (cotización, llamada, diseñador, ficha técnica…)
entra a CRM como oportunidad, con vendedor. Aquí se hace lo que faltaba para
que alguien la conteste (Lamitex esperó dos semanas en noviembre de 2026):

* **Correo al vendedor** con la solicitud completa. Al responderlo, la
  respuesta le llega al cliente.
* **Actividad** «Atender solicitud del sitio» para el siguiente día hábil.
  Marcarla como hecha es la señal de que la solicitud ya se atendió.
* **Acuse al cliente**, en su idioma, con el nombre de quien le va a contestar.
* **Respaldo**: cada tarde de día hábil, las solicitudes cuya actividad sigue
  abierta y ya venció se mandan a «Correos de respaldo» del sitio.
"""
from datetime import timedelta

from markupsafe import Markup, escape

from odoo import fields, models

TIPO_ACTIVIDAD = 'website_quimibond.actividad_solicitud_sitio'
ZONA = 'America/Mexico_City'

ACUSE = {
    'es': {
        'asunto': 'Recibimos su solicitud | Quimibond',
        'saludo': 'Estimado(a) %s:',
        'recibida': 'Recibimos su solicitud «%s».',
        'con_vendedor': '%s, de nuestro equipo de Ventas, le responderá a más tardar el siguiente día hábil.',
        'sin_vendedor': 'Nuestro equipo de Ventas le responderá a más tardar el siguiente día hábil.',
        'antes': 'Si necesita algo antes, responda a este correo o llámenos al %s.',
        'firma': 'Quimibond',
    },
    'en': {
        'asunto': 'We received your request | Quimibond',
        'saludo': 'Dear %s,',
        'recibida': 'We received your request "%s".',
        'con_vendedor': '%s, from our Sales team, will reply by the next business day.',
        'sin_vendedor': 'Our Sales team will reply by the next business day.',
        'antes': 'If you need anything sooner, reply to this email or call us at +52 %s.',
        'firma': 'Quimibond',
    },
}


def siguiente_dia_habil(dia):
    """El siguiente día de lunes a viernes."""
    dia += timedelta(days=1)
    while dia.weekday() >= 5:
        dia += timedelta(days=1)
    return dia


def _parrafo(texto, *valores):
    return Markup('<p>%s</p>') % (escape(texto) % tuple(escape(v) for v in valores) if valores else escape(texto))


class CrmLead(models.Model):
    _inherit = 'crm.lead'

    def _qb_hoy(self):
        return fields.Date.context_today(self.with_context(tz=ZONA))

    def _qb_liga(self):
        self.ensure_one()
        return '%s/mail/view?model=crm.lead&res_id=%s' % (self.get_base_url(), self.id)

    def _qb_solicitud_recibida(self, sitio):
        """Lo que pasa al entrar una solicitud del sitio: etapa, actividad, aviso y acuse."""
        self.ensure_one()
        lead = self.sudo()
        sitio = sitio.sudo()
        if lead.type == 'opportunity' and not lead.stage_id:
            # Las etapas de Quimibond son de un equipo; sin etapa la
            # oportunidad no tiene columna en el tablero.
            lead.stage_id = self.env['crm.stage'].sudo().search([], order='sequence, id', limit=1)
        vendedor = lead.user_id
        if vendedor:
            lead.message_subscribe(partner_ids=vendedor.partner_id.ids)
            lead.activity_schedule(
                TIPO_ACTIVIDAD,
                date_deadline=siguiente_dia_habil(lead._qb_hoy()),
                summary='Atender solicitud del sitio',
                note=Markup('<p>Conteste al cliente y marque esta actividad como hecha. '
                            'Mientras siga abierta, la solicitud cuenta como sin atender.</p>'),
                user_id=vendedor.id,
            )
        lead._qb_avisar_vendedor(sitio)
        if sitio.qb_acuse_cliente:
            lead._qb_acuse_cliente(sitio)

    def _qb_avisar_vendedor(self, sitio):
        """Correo con la solicitud completa a quien la atiende (o al respaldo, si no hay vendedor)."""
        self.ensure_one()
        vendedor = self.user_id
        para = vendedor.email_formatted if vendedor and vendedor.email else sitio.qb_respaldo_correos
        if not para:
            return self.env['mail.mail']
        origen = ', '.join(self.tag_ids.mapped('name')) or 'Sitio web'
        empresa = self.partner_name or self.partner_id.commercial_company_name or ''

        def fila(texto, valor):
            if not valor:
                return Markup('')
            return Markup('<tr><td style="padding:3px 14px 3px 0;color:#666">%s</td><td style="padding:3px 0"><b>%s</b></td></tr>') % (
                texto, valor)

        cuerpo = Markup('<p>Entró una solicitud por el sitio web y le toca atenderla.</p>')
        if self.email_from:
            cuerpo += Markup('<p><b>Para contestar, responda este correo: su respuesta le llega directo al cliente (%s).</b></p>') % (
                self.email_from)
        cuerpo += Markup('<table>')
        cuerpo += fila('Asunto', self.name)
        cuerpo += fila('Origen', origen)
        cuerpo += fila('Nombre', self.contact_name)
        cuerpo += fila('Empresa', empresa)
        cuerpo += fila('Correo', self.email_from)
        cuerpo += fila('Teléfono', self.phone)
        cuerpo += fila('País', self.country_id.name)
        cuerpo += Markup('</table>')
        if self.description:
            cuerpo += Markup('<div style="margin:12px 0;padding:10px 14px;border-left:3px solid #ccc">%s</div>') % (
                Markup(self.description))
        adjuntos = self.env['ir.attachment'].sudo().search([('res_model', '=', 'crm.lead'), ('res_id', '=', self.id)])
        if adjuntos:
            cuerpo += Markup('<p>Trae %s archivo(s): %s. Se abren desde la solicitud.</p>') % (
                len(adjuntos), ', '.join(adjuntos.mapped('name')))
        cuerpo += Markup('<p><a href="%s">Abrir la solicitud</a>. Cuando le haya contestado al cliente, marque como hecha la '
                         'actividad «Atender solicitud del sitio» (vence el siguiente día hábil).</p>') % self._qb_liga()
        valores = {
            'subject': 'Solicitud del sitio: %s' % ' · '.join(p for p in (self.name, empresa) if p),
            'body_html': cuerpo,
            'email_to': para,
            'email_from': sitio.company_id.email_formatted or self.env.user.email_formatted,
            'auto_delete': True,
        }
        if self.email_from:
            valores['reply_to'] = self.email_from
        return self.env['mail.mail'].sudo().create(valores)

    def _qb_acuse_cliente(self, sitio):
        """Correo al cliente: recibimos su solicitud y quién le contesta."""
        self.ensure_one()
        if not self.email_from:
            return self.env['mail.mail']
        from ..controllers import contenido
        textos = ACUSE['en' if (self.lang_id.code or '').startswith('en') else 'es']
        vendedor = self.user_id
        cuerpo = _parrafo(textos['saludo'], self.contact_name or self.partner_name or '')
        cuerpo += _parrafo(textos['recibida'], self.name or '')
        cuerpo += _parrafo(textos['con_vendedor'], vendedor.name) if vendedor else _parrafo(textos['sin_vendedor'])
        cuerpo += _parrafo(textos['antes'], contenido.TELEFONO)
        cuerpo += _parrafo(textos['firma'])
        remitente = (vendedor.email_formatted if vendedor and vendedor.email else False) or sitio.company_id.email_formatted
        return self.env['mail.mail'].sudo().create({
            'subject': textos['asunto'],
            'body_html': cuerpo,
            'email_to': self.email_from,
            'email_from': remitente or self.env.user.email_formatted,
            'reply_to': remitente or False,
            'auto_delete': True,
        })


class Website(models.Model):
    _inherit = 'website'

    qb_respaldo_correos = fields.Char(
        string='Correos de respaldo de las solicitudes',
        help='Direcciones, separadas por coma, que reciben cada tarde de día hábil la lista de las '
             'solicitudes del sitio que nadie ha atendido: las que tienen vencida la actividad '
             '«Atender solicitud del sitio». Vacío, no se envía.',
    )
    qb_acuse_cliente = fields.Boolean(
        string='Acuse al cliente', default=True,
        help='Al entrar una solicitud por el sitio, le manda a la persona un correo que confirma que se '
             'recibió y le dice quién de Ventas le va a contestar, a más tardar el siguiente día hábil.',
    )

    def _qb_solicitudes_sin_atender(self, hoy=None):
        """Oportunidades con la actividad de la solicitud vencida (hoy incluido)."""
        Lead = self.env['crm.lead'].sudo()
        tipo = self.env.ref(TIPO_ACTIVIDAD, raise_if_not_found=False)
        if not tipo:
            return Lead
        hoy = hoy or Lead._qb_hoy()
        actividades = self.env['mail.activity'].sudo().search([
            ('activity_type_id', '=', tipo.id), ('res_model', '=', 'crm.lead'), ('date_deadline', '<=', hoy)])
        return Lead.browse(actividades.mapped('res_id')).exists().sorted('create_date')

    def _qb_cron_solicitudes_sin_atender(self, hoy=None):
        """Tarde de día hábil: lo que sigue sin atender, al respaldo y con copia a quien le toca."""
        sitio = self.sudo().search([('qb_diseno_b2b', '=', True), ('qb_respaldo_correos', '!=', False)], limit=1)
        hoy = hoy or self.env['crm.lead']._qb_hoy()
        if not sitio or hoy.weekday() >= 5:
            return False
        pendientes = self._qb_solicitudes_sin_atender(hoy)
        if not pendientes:
            return False
        cuerpo = Markup('<p>Estas solicitudes del sitio web siguen sin atender (su actividad «Atender solicitud del '
                        'sitio» está vencida). Quien la tenga asignada: conteste al cliente y marque la actividad como hecha.</p>'
                        '<table style="border-collapse:collapse">'
                        '<tr><th align="left" style="padding:4px 12px 4px 0">Entró</th><th align="left" style="padding:4px 12px 4px 0">Solicitud</th>'
                        '<th align="left" style="padding:4px 12px 4px 0">Empresa</th><th align="left" style="padding:4px 12px 4px 0">Atiende</th>'
                        '<th align="left" style="padding:4px 0">Días</th></tr>')
        for lead in pendientes:
            cuerpo += Markup('<tr><td style="padding:4px 12px 4px 0">%s</td><td style="padding:4px 12px 4px 0"><a href="%s">%s</a></td>'
                             '<td style="padding:4px 12px 4px 0">%s</td><td style="padding:4px 12px 4px 0">%s</td>'
                             '<td style="padding:4px 0">%s</td></tr>') % (
                fields.Date.to_string(lead.create_date.date()), lead._qb_liga(), lead.name,
                lead.partner_name or lead.contact_name or '', lead.user_id.name or 'Sin vendedor',
                (hoy - lead.create_date.date()).days)
        cuerpo += Markup('</table>')
        vendedores = pendientes.mapped('user_id').filtered('email')
        return self.env['mail.mail'].sudo().create({
            'subject': 'Solicitudes del sitio sin atender: %s' % len(pendientes),
            'body_html': cuerpo,
            'email_to': sitio.qb_respaldo_correos,
            'email_cc': ', '.join(vendedores.mapped('email_formatted')),
            'email_from': sitio.company_id.email_formatted or self.env.user.email_formatted,
            'auto_delete': True,
        })
