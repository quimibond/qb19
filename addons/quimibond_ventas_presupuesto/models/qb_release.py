# -*- coding: utf-8 -*-
"""Releases de clientes: perfil por cliente, el release (una versión por
documento recibido), sus partes y sus semanas, y su aplicación al pronóstico.

Flujo (E1a): se sube el archivo → «Leer» (lector determinístico del perfil)
→ Ventas revisa → «Aplicar»: reescribe el pronóstico del cliente en las
semanas que cubre el release (repartido por año) y recalcula el MPS. El
release anterior del mismo perfil queda «reemplazado» (comparable). Un
release se lee completo o queda «por revisar» con el motivo; se aplica
completo o no se aplica (una transacción).

El buzón, el acuse, las diferencias y el CUM son E1b.
"""
import base64
from collections import defaultdict
from datetime import timedelta

from odoo import api, fields, models
from odoo.exceptions import UserError

from ..release import fxi_sum, generic_table, lear_aiag, pdf_table, reglas, units, woodbridge_pdf


def _qb_fmt(qty):
    return ("%.2f" % (qty or 0.0)).rstrip('0').rstrip('.')


_READERS = [
    ('lear_aiag', "Lear — texto AIAG (Supplier Schedule / Material Release)"),
    ('fxi_sum', "FXI — Excel SUM (reporte SAP)"),
    ('generic_table', "Excel / CSV genérico (parte × fecha)"),
    ('woodbridge_pdf', "Woodbridge — PDF «Supplier Release Planning Schedule» (Saltillo, León)"),
    ('pdf_table', "PDF genérico con tabla (parte × fecha: COPO)"),
]


def _monday(day):
    return day - timedelta(days=day.weekday())


class QbReleaseProfile(models.Model):
    _name = 'qb.release.profile'
    _description = "Perfil de release por cliente"
    _inherit = ['mail.thread']
    _order = 'partner_id, ship_to_id'

    name = fields.Char(string="Nombre", compute='_compute_name', store=True)
    partner_id = fields.Many2one('res.partner', string="Cliente", required=True,
                                 domain="[('is_company', '=', True)]", tracking=True)
    plant = fields.Char(string="Planta (pronóstico)", tracking=True,
                        help="Planta del cliente como la escribe el pronóstico (Silao, Tennessee) "
                             "mientras no exista como dirección de entrega. Un perfil por planta.")
    ship_to_id = fields.Many2one('res.partner', string="Planta / ship-to",
                                 domain="[('id', 'child_of', partner_id)]", tracking=True)
    supplier_code = fields.Char(string="Nuestro número de proveedor", tracking=True,
                                help="Como nos identifica el cliente (Lear 6PIN0010, FXI 105925).")
    team_id = fields.Many2one('crm.team', string="Mercado", required=True, tracking=True,
                              help="Equipo del pronóstico que se crea al aplicar.")
    reader = fields.Selection(_READERS, string="Lector", required=True, tracking=True)
    date_basis = fields.Selection([
        ('embarque', "Fecha de embarque"),
        ('entrega', "Fecha de entrega en planta del cliente"),
    ], string="Las fechas del release son", required=True, default='embarque',
        tracking=True)
    transit_days = fields.Integer(string="Días de tránsito", tracking=True,
                                  help="Si el release trae fechas de entrega, se "
                                       "restan para obtener la semana de embarque.")
    firm_rule = fields.Selection([
        ('semanas', "N semanas desde la fecha del release"),
        ('fab_auth', "Hasta la autorización de producto terminado (Fab)"),
    ], string="Zona firme", required=True, default='semanas', tracking=True)
    firm_weeks = fields.Integer(string="Semanas firmes", default=3, tracking=True)
    so_weeks = fields.Integer(
        string="Semanas a pedido", default=4, tracking=True,
        help="Semanas de la zona firme que se proponen como pedido de venta (E2). "
             "El resto queda como pronóstico / autorización.")
    ack_required = fields.Boolean(string="Exige acuse", tracking=True)
    ack_hours = fields.Integer(string="Plazo del acuse (h)", default=24)
    cum_managed = fields.Boolean(string="Maneja acumulados (CUM)", tracking=True)
    cum_reset_date = fields.Date(string="Reinicio del CUM", tracking=True)
    sales_user_id = fields.Many2one('res.users', string="Responsable en Ventas",
                                    tracking=True)
    logistics_user_id = fields.Many2one('res.users', string="Responsable en Logística")
    # 3.3.0: lector genérico (diseño v3, 2.10.4). Lo que no se adivina del archivo.
    generic_uom = fields.Char(string="Unidad del cliente", tracking=True,
                              help="Como la manda el cliente: MT, LY, KG, M2… (el archivo no siempre la trae).")
    generic_part_header = fields.Char(string="Encabezado de la parte", tracking=True,
                                      help="Texto de la columna con la parte del cliente (Part Number). Vacío = "
                                           "se busca «parte», «part», «material»… o la primera columna de texto.")
    generic_part_col = fields.Integer(string="Columna de la parte (número)", tracking=True,
                                      help="1 = columna A. Gana sobre el encabezado; sirve cuando el archivo trae "
                                           "todo el encabezado en una celda (Shawmut Silao: 5, «Item»).")
    generic_desc_col = fields.Integer(string="Columna de la descripción (número)", tracking=True,
                                      help="1 = columna A. Si la descripción trae nuestro código, la sugerencia "
                                           "de producto lo usa (Shawmut Silao: 6, «Desc»).")
    generic_po_header = fields.Char(string="Encabezado de la OC", tracking=True)
    generic_desc_header = fields.Char(string="Encabezado de la descripción", tracking=True)
    generic_date_order = fields.Selection([('dmy', "Día/mes/año (31/12/26)"), ('mdy', "Mes/día/año (12/31/26)")],
                                          string="Fechas de texto", default='dmy', tracking=True,
                                          help="Solo para fechas escritas como texto; las fechas de Excel no "
                                               "dependen de esto.")
    sender_domains = fields.Char(
        string="Dominios del remitente",
        help="Separados por coma (lear.com, fxi.com): así se reconoce el correo (E1b).")
    company_id = fields.Many2one('res.company', required=True,
                                 default=lambda self: self.env.company)
    active = fields.Boolean(default=True)
    release_ids = fields.One2many('qb.release', 'profile_id', string="Releases")

    _profile_uniq = models.Constraint(
        'unique nulls not distinct (company_id, partner_id, ship_to_id, plant)',
        "Ya hay un perfil de release para ese cliente y planta.")

    def _qb_terms(self):
        """Condiciones de entrega del cliente y planta del perfil (3.19.0)."""
        self.ensure_one()
        return self.env['qb.delivery.terms']._qb_for(self.partner_id, self.ship_to_id, self.plant,
                                                     self.company_id)

    @api.depends('partner_id', 'ship_to_id', 'plant')
    def _compute_name(self):
        for profile in self:
            name = profile.partner_id.name or ''
            if profile.ship_to_id:
                name = "%s — %s" % (name, profile.ship_to_id.name)
            elif profile.plant:
                name = "%s — %s" % (name, profile.plant)
            profile.name = name


class QbRelease(models.Model):
    _name = 'qb.release'
    _description = "Release de cliente"
    _inherit = ['mail.thread', 'mail.activity.mixin']
    _order = 'release_date desc, id desc'

    name = fields.Char(string="Release", compute='_compute_name', store=True)
    profile_id = fields.Many2one('qb.release.profile', string="Perfil", required=True,
                                 index=True, tracking=True)
    partner_id = fields.Many2one(related='profile_id.partner_id', store=True,
                                 string="Cliente")
    company_id = fields.Many2one(related='profile_id.company_id', store=True)
    release_ref = fields.Char(string="Release ID", tracking=True)
    release_date = fields.Date(string="Fecha del release", tracking=True)
    version = fields.Integer(string="Versión", readonly=True, copy=False)
    previous_id = fields.Many2one('qb.release', string="Release anterior",
                                  readonly=True, copy=False)
    file = fields.Binary(string="Archivo", attachment=True, copy=False)
    filename = fields.Char(string="Nombre del archivo")
    state = fields.Selection([
        ('recibido', "Recibido"),
        ('por_revisar', "Por revisar"),
        ('leido', "Leído"),
        ('revisado', "Revisado por Ventas"),
        ('aplicado', "Aplicado"),
        ('reemplazado', "Reemplazado"),
        ('descartado', "Descartado"),
    ], string="Estado", default='recibido', required=True, tracking=True, copy=False)
    error_reason = fields.Text(string="Motivo", readonly=True, copy=False)
    part_ids = fields.One2many('qb.release.part', 'release_id', string="Partes",
                               copy=False)
    line_ids = fields.One2many('qb.release.line', 'release_id', string="Semanas",
                               copy=False)
    forecast_line_ids = fields.One2many('qb.forecast.line', 'release_id', string="Semanas del pronóstico")
    # Hasta 2.x el release escribía en el pronóstico como documento; se conserva la liga histórica.
    forecast_ids = fields.Many2many('sgi.sales.budget', string="Pronósticos escritos (histórico)",
                                    readonly=True, copy=False)
    applied_date = fields.Datetime(string="Aplicado el", readonly=True, copy=False)
    applied_by_id = fields.Many2one('res.users', string="Aplicó", readonly=True,
                                    copy=False)
    unmapped_count = fields.Integer(string="Partes sin producto confirmado",
                                    compute='_compute_unmapped_count')

    @api.depends('profile_id', 'release_ref', 'release_date')
    def _compute_name(self):
        for release in self:
            parts = [release.profile_id.partner_id.name or "Release"]
            if release.release_ref:
                parts.append(release.release_ref)
            if release.release_date:
                parts.append(fields.Date.to_string(release.release_date))
            release.name = " · ".join(parts)

    @api.depends('part_ids.catalog_part_id.state')
    def _compute_unmapped_count(self):
        for release in self:
            release.unmapped_count = len(release.part_ids.filtered(
                lambda p: p.catalog_part_id.state != 'confirmado'))

    # --- Lectura ----------------------------------------------------------------
    def _qb_parse_file(self):
        """Archivo → lista de partes normalizadas (mismo formato para todos los
        lectores). Levanta ValueError (LearReleaseError / FxiReleaseError) si no
        se puede leer."""
        self.ensure_one()
        if not self.profile_id:
            raise ValueError("Elija el perfil del cliente y dé «Leer».")
        if not self.file:
            raise ValueError("El release no tiene archivo.")
        content = base64.b64decode(self.file)
        reader = self.profile_id.reader
        if reader == 'lear_aiag':
            text = content.decode('utf-8', errors='replace')
            text = self._qb_eml_body(text)
            data = lear_aiag.parse(text)
            return [{
                'release_ref': p['release_ref'], 'release_date': p['release_date'],
                'customer_part': p['customer_part'], 'description': p.get('description'),
                'customer_po': p.get('customer_po'), 'uom': p['uom'],
                'cum_received': p.get('cum_received', 0.0),
                'in_transit_qty': p.get('in_transit_qty', 0.0),
                'last_receipt_date': p.get('last_receipt_date'),
                'last_receipt_qty': p.get('last_receipt_qty', 0.0),
                'packing_slip': p.get('packing_slip'),
                'fab_auth_qty': p.get('fab_auth_qty', 0.0),
                'fab_auth_date': p.get('fab_auth_date'),
                'raw_auth_qty': p.get('raw_auth_qty', 0.0),
                'raw_auth_date': p.get('raw_auth_date'),
                'lines': [{'date': ln['date'], 'qty': ln['req_qty'],
                           'line_type': ln['qty_type'], 'cum_req': ln['cum_req_qty'],
                           'net_req': ln['net_req_qty']} for ln in p['lines']],
            } for p in data['parts']]
        if reader == 'fxi_sum':
            data = fxi_sum.parse_xlsx(content)
            return [{
                'release_ref': p['release_ref'], 'release_date': p['release_date'],
                'customer_part': p['customer_part'], 'description': p.get('description'),
                'customer_po': p.get('agreement'), 'uom': p['uom'],
                'cum_received': p.get('raw_accum_rcvd', 0.0),
                'vendor_auth_qty': p.get('vendor_auth_qty', 0.0),
                'lines': [{'date': ln['date'], 'qty': ln['gross_need'],
                           'line_type': 'P', 'cum_req': ln['cum'], 'net_req': 0.0}
                          for ln in p['lines']],
            } for p in data['parts']]
        if reader == 'generic_table':
            profile = self.profile_id
            if not units.customer_unit(profile.generic_uom):
                raise ValueError("El perfil no dice en qué unidad manda el cliente (MT, LY, KG, M2…).")
            data = generic_table.parse_file(
                content, self.filename or '', part_header=profile.generic_part_header or None,
                po_header=profile.generic_po_header or None, desc_header=profile.generic_desc_header or None,
                order=profile.generic_date_order or 'dmy',
                part_col=profile.generic_part_col - 1 if profile.generic_part_col > 0 else None,
                desc_col=profile.generic_desc_col - 1 if profile.generic_desc_col > 0 else None)
            ref = (self.filename or '').rsplit('.', 1)[0] or False
            today = fields.Date.context_today(self)
            if data['warnings']:
                self.message_post(body="Avisos del archivo:\n- " + "\n- ".join(data['warnings'][:30]))
            return [{
                'release_ref': ref, 'release_date': today, 'customer_part': p['customer_part'],
                'description': p.get('description'), 'customer_po': p.get('customer_po'),
                'uom': profile.generic_uom.strip().upper(),
                'lines': [{'date': ln['date'], 'qty': ln['qty'], 'line_type': 'P'} for ln in p['lines']],
            } for p in data['parts']]
        if reader == 'woodbridge_pdf':
            return self._qb_parse_woodbridge(content)
        if reader == 'pdf_table':
            return self._qb_parse_pdf_table(content)
        raise ValueError("El perfil no tiene un lector conocido.")

    @staticmethod
    def _qb_pdf_reader_cls():
        """Lector de PDF que trae Odoo (pypdf o PyPDF2, según la versión)."""
        try:
            from odoo.tools.pdf import PdfReader
            return PdfReader
        except ImportError:  # pragma: no cover - versiones con PyPDF2
            from odoo.tools.pdf import PdfFileReader
            return PdfFileReader

    def _qb_parse_pdf_table(self, content):
        """3.27.0: PDF con una tabla parte × fecha (COPO). Usa los encabezados del lector genérico del perfil;
        de cada parte toma su OC, la última factura considerada (como el packing slip) y lo recibido."""
        profile = self.profile_id
        if not units.customer_unit(profile.generic_uom):
            raise ValueError("El perfil no dice en qué unidad manda el cliente (MT, LY, KG, M2…).")
        try:
            text = pdf_table.pdf_layout_text(content, self._qb_pdf_reader_cls())
        except pdf_table.PdfTableError:
            raise
        except Exception as exc:  # pypdf lanza muchos tipos distintos con PDF dañados
            raise ValueError("No se pudo leer el PDF: %s" % exc) from exc
        data = pdf_table.parse_text(
            text, order=profile.generic_date_order or 'dmy',
            part_header=profile.generic_part_header or None, po_header=profile.generic_po_header or None,
            desc_header=profile.generic_desc_header or None,
            part_col=profile.generic_part_col - 1 if profile.generic_part_col > 0 else None,
            desc_col=profile.generic_desc_col - 1 if profile.generic_desc_col > 0 else None)
        if data['warnings']:
            self.message_post(body="Avisos del archivo:\n- " + "\n- ".join(data['warnings'][:30]))
        ref = data.get('release_ref') or (self.filename or '').rsplit('.', 1)[0] or False
        when = data.get('release_date') or fields.Date.context_today(self)
        return [{
            'release_ref': ref, 'release_date': when, 'customer_part': p['customer_part'],
            'description': p.get('description'), 'customer_po': p.get('customer_po'),
            'uom': profile.generic_uom.strip().upper(),
            'cum_received': p.get('cum_received', 0.0), 'packing_slip': p.get('last_invoice'),
            'lines': [{'date': ln['date'], 'qty': ln['qty'], 'line_type': 'P'} for ln in p['lines']],
        } for p in data['parts']]

    def _qb_parse_woodbridge(self, content):
        """3.16.0: release de Woodbridge (Saltillo Lamination) en PDF o en su texto. El número de
        proveedor del archivo tiene que ser el del perfil (130551 Saltillo, 130551L León): así un
        release de una planta no se aplica sobre la otra."""
        if content[:4] == b'%PDF' or (self.filename or '').lower().endswith('.pdf'):
            try:
                text = woodbridge_pdf.pdf_text(content, self._qb_pdf_reader_cls())
            except Exception as exc:  # pypdf lanza muchos tipos distintos con PDF dañados
                raise ValueError("No se pudo leer el PDF: %s" % exc) from exc
        else:
            text = content.decode('utf-8', errors='replace')
        data = woodbridge_pdf.parse_text(text)
        code = (self.profile_id.supplier_code or '').strip().upper()
        if code and data['vendor'] and data['vendor'] != code:
            raise ValueError("El release es del proveedor %s y el perfil %s es del %s: súbalo en el perfil "
                             "de esa planta." % (data['vendor'], self.profile_id.name, code))
        return [{
            'release_ref': p['release_ref'], 'release_date': p['release_date'],
            'customer_part': p['customer_part'], 'description': p.get('description'),
            'customer_po': p.get('customer_po'), 'uom': p['uom'],
            'cum_received': p.get('cum_received', 0.0),
            'lines': [{'date': ln['date'], 'qty': ln['qty'],
                       'line_type': 'F' if ln['authorization'] in ('Firm', 'Fabrication') else 'P',
                       'cum_req': ln['cum'], 'net_req': ln['qty']} for ln in p['lines']],
        } for p in data['parts']]

    @staticmethod
    def _qb_eml_body(text):
        """Si el archivo es un .eml, devuelve su cuerpo de texto."""
        if 'MATERIAL RELEASE' in text.upper() and 'Content-Type' not in text[:2000]:
            return text
        import email
        from email import policy
        message = email.message_from_string(text, policy=policy.default)
        body = message.get_body(preferencelist=('plain',))
        return body.get_content() if body else text

    def action_read(self):
        """Lee el archivo con el lector del perfil. Todo o nada: si algo falla, el
        release queda «por revisar» con el motivo y sin partes."""
        for release in self:
            if release.state not in ('recibido', 'por_revisar', 'leido'):
                raise UserError("Solo se lee un release recibido, por revisar o leído.")
            release.part_ids.unlink()
            try:
                parts = release._qb_parse_file()
            except (ValueError, UnicodeDecodeError) as exc:
                release.write({'state': 'por_revisar', 'error_reason': str(exc)})
                release.message_post(body="No se pudo leer: %s" % exc)
                continue
            refs = {p['release_ref'] for p in parts}
            dates = {p['release_date'] for p in parts if p['release_date']}
            release._qb_create_parts(parts)
            release.write({
                'state': 'leido', 'error_reason': False,
                'release_ref': ", ".join(sorted(r for r in refs if r)),
                'release_date': max(dates) if dates else False,
            })
            release._qb_link_previous()
            if release.unmapped_count:
                release.message_post(
                    body="Leído. %d parte(s) sin producto confirmado en el catálogo: "
                         "confírmalas en Ventas → Presupuesto y pronóstico → Partes del "
                         "cliente antes de aplicar." % release.unmapped_count)
        return True

    def _qb_create_parts(self, parts):
        self.ensure_one()
        Part = self.env['qb.release.part']
        for data in parts:
            catalog = self._qb_catalog_part(data)
            part = Part.create({
                'release_id': self.id,
                'catalog_part_id': catalog.id,
                'customer_part': data['customer_part'],
                'description': data.get('description'),
                'customer_po': data.get('customer_po'),
                'customer_uom': data['uom'],
                'cum_received': data.get('cum_received', 0.0),
                'in_transit_qty': data.get('in_transit_qty', 0.0),
                'last_receipt_date': data.get('last_receipt_date'),
                'last_receipt_qty': data.get('last_receipt_qty', 0.0),
                'packing_slip': data.get('packing_slip'),
                'fab_auth_qty': data.get('fab_auth_qty', 0.0),
                'fab_auth_date': data.get('fab_auth_date'),
                'raw_auth_qty': data.get('raw_auth_qty', 0.0),
                'raw_auth_date': data.get('raw_auth_date'),
                'vendor_auth_qty': data.get('vendor_auth_qty', 0.0),
            })
            self.env['qb.release.line'].create([{
                'release_part_id': part.id,
                'date_customer': line['date'],
                'qty_customer': line['qty'],
                'line_type': line.get('line_type') or 'P',
                'cum_req': line.get('cum_req', 0.0),
                'net_req': line.get('net_req', 0.0),
            } for line in data['lines']])

    def _qb_catalog_part(self, data):
        """Parte del catálogo para (cliente, planta, parte). Si no existe se crea
        y se le sugiere producto; nunca se confirma sola."""
        self.ensure_one()
        profile = self.profile_id
        Catalog = self.env['qb.customer.part']
        domain = [('partner_id', '=', profile.partner_id.id),
                  ('customer_part', '=', data['customer_part']),
                  ('company_id', '=', profile.company_id.id)]
        catalog = Catalog.search(domain + [('ship_to_id', '=', profile.ship_to_id.id)],
                                 limit=1) \
            or Catalog.search(domain + [('ship_to_id', '=', False)], limit=1)
        if not catalog:
            catalog = Catalog.create({
                'partner_id': profile.partner_id.id,
                'ship_to_id': profile.ship_to_id.id,
                'customer_part': data['customer_part'],
                'customer_description': data.get('description'),
                'customer_po': data.get('customer_po'),
                'customer_uom': data['uom'],
                'company_id': profile.company_id.id,
            })
            catalog.action_suggest_product()
        return catalog

    def _qb_link_previous(self):
        """Versión y release anterior (el último aplicado del mismo perfil)."""
        for release in self:
            previous = self.search([
                ('profile_id', '=', release.profile_id.id),
                ('id', '!=', release.id),
                ('state', 'in', ('aplicado', 'reemplazado')),
            ], order='release_date desc, id desc', limit=1)
            last_version = max(release.profile_id.release_ids.mapped('version') or [0])
            vals = {'previous_id': previous.id}
            if not release.version:
                vals['version'] = last_version + 1
            release.write(vals)

    # --- Revisión y aplicación ----------------------------------------------------
    def action_confirm_suggestions(self):
        """3.3.0 (diseño v3, 2.10.3): confirma de una vez las partes de este release que ya tienen
        producto sugerido. Las que no tienen producto se quedan para captura."""
        Catalog = self.env['qb.customer.part']
        for release in self:
            catalog = release.part_ids.catalog_part_id.filtered(
                lambda c: c.state == 'sugerido' and c.product_id)
            missing = release.part_ids.catalog_part_id.filtered(lambda c: c.state == 'sin_producto')
            if not catalog and not missing:
                raise UserError("No hay partes por confirmar en este release.")
            catalog.action_confirm()
            Catalog |= catalog
            body = "Se confirmaron %d parte(s): %s." % (
                len(catalog), ", ".join(c.display_name for c in catalog)) if catalog else ""
            if missing:
                body += " Sin producto (captúrelo en Partes del cliente): %s." % ", ".join(
                    missing.mapped('customer_part'))
            release.message_post(body=body.strip())
        return {'type': 'ir.actions.client', 'tag': 'display_notification', 'params': {
            'type': 'success' if Catalog else 'warning', 'sticky': False,
            'message': "Partes confirmadas: %d." % len(Catalog)}}

    @api.model
    def cron_qb_release_reminders(self, days=2):
        """3.16.0 (diseño v3, 2.9): un release recibido, por revisar o leído hace más de ``days`` días
        deja una actividad al responsable de Ventas del perfil (una sola por release)."""
        limit = fields.Datetime.now() - timedelta(days=days)
        todo = self.env.ref('mail.mail_activity_data_todo', raise_if_not_found=False)
        late = self.search([('state', 'in', ('recibido', 'por_revisar', 'leido')), ('create_date', '<', limit)])
        done = 0
        for release in late:
            user = release.profile_id.sales_user_id
            summary = "Revisar el release %s" % release.name
            # 3.30.0: el que llegó por correo ya tiene su actividad «Aprobar release».
            if not user or release.activity_ids.filtered(
                    lambda a: a.summary == summary or (a.summary or '').startswith("Aprobar release")):
                continue
            release.activity_schedule(
                activity_type_id=todo.id if todo else False, summary=summary, user_id=user.id,
                note="Lleva más de %d días sin revisar (%s). Léalo, confirme las partes, márquelo revisado y "
                     "aplíquelo al pronóstico." % (days, dict(self._fields['state'].selection)[release.state]))
            done += 1
        return done

    def action_mark_reviewed(self):
        for release in self:
            if release.state != 'leido':
                raise UserError("Solo se marca revisado un release leído.")
            release.state = 'revisado'
        return True

    def action_discard(self):
        for release in self:
            if release.state == 'aplicado':
                raise UserError("Un release aplicado no se descarta: aplica el "
                                "siguiente y este quedará reemplazado.")
            release.state = 'descartado'
        return True

    def _qb_check_applicable(self):
        self.ensure_one()
        if self.state != 'revisado':
            raise UserError("Solo se aplica un release revisado por Ventas.")
        problems = []
        for part in self.part_ids:
            if part.catalog_part_id.state != 'confirmado':
                problems.append("%s: sin producto confirmado en el catálogo"
                                % part.customer_part)
                continue
            bad = part.line_ids.filtered(lambda ln: not ln.qty_ok)
            if bad:
                problems.append("%s: %d semana(s) sin conversión de %s a %s (falta "
                                "rendimiento m/kg en la ficha o factor fijo)" % (
                                    part.customer_part, len(bad), part.customer_uom,
                                    part.product_id.uom_id.name))
        if problems:
            raise UserError("No se aplica el release %s:\n- %s" % (
                self.name, "\n- ".join(problems)))

    def action_apply(self):
        """Escribe el release en el pronóstico vigente (qb.forecast.line, 3.0.0).

        Por producto y semana de embarque, la cantidad = la del release (suma de las
        partes del mismo producto, ya en la unidad de venta). Desde la primera semana
        del release en adelante, las semanas de esos productos y de ese cliente y
        planta que el release ya no trae se quitan (queda en la bitácora); las
        anteriores no se tocan. Ya no escribe en el Programa Maestro (desconectado
        en 3.0.0, decisión de Jose 2026-11-05)."""
        Line = self.env['qb.forecast.line']
        for release in self:
            release._qb_check_applicable()
            profile = release.profile_id
            partner = profile.partner_id.commercial_partner_id
            ship_to = profile.ship_to_id
            # 3.38.0 (Jose, 30-nov): la planta del perfil va a la línea aunque el perfil también tenga dirección
            # de entrega (antes FXI Juárez quedaba con dirección y sin planta).
            plant = profile.plant or False
            demand = defaultdict(float)
            info = {}
            for line in release.line_ids:
                key = (line.product_id, line.week)
                demand[key] += line.qty
                part = line.release_part_id
                info.setdefault(key, {'customer_part': part.customer_part or False,
                                      'customer_part_id': part.catalog_part_id.id or False,
                                      'customer_po': part.customer_po or False,
                                      'delivery_date': line.date_customer})
            start = min(week for (_p, week) in demand)
            products = release.line_ids.product_id
            current = _monday(fields.Date.context_today(self))
            terms = profile._qb_terms()
            # 3.40.0: por mes calendario el embarque cae antes de la primera semana del release: se buscan sus líneas
            # desde la semana en curso para no duplicarlas.
            lower = min(start, current) if terms.frozen_weeks > 0 or terms.group_mode == 'mes' else start
            # 3.15.1: por ARTÍCULO, no por producto. El forecast de Excel traía a Shawmut en WJ (metros)
            # y el release viene en IWJ (kilos): son la misma tela y la semana se reemplaza, no se suma
            # (el 9-nov la primera aplicación duplicó 62 semanas).
            articulos = products.mapped(lambda p: p.qb_articulo_id or p)
            existing = Line.search([
                ('company_id', '=', release.company_id.id), ('partner_id', '=', partner.id),
                *Line._qb_place_domain(ship_to, plant),
                # El código del artículo cuenta aunque su propio artículo no esté calculado todavía.
                '|', '|', ('product_id', 'in', products.ids), ('product_id', 'in', articulos.ids),
                ('articulo_id', 'in', articulos.ids),
                ('week', '>=', lower)])
            asked = dict(demand)
            demand, rule_notes = release._qb_apply_rules(demand, info, existing, current, terms)
            by_key, repeated = {}, Line
            # Con dirección de entrega la planta no distingue: una línea sin planta (antes de 3.38.0) y otra con
            # ella son la misma semana; se queda la primera y la otra se trata como semana que ya no viene.
            for ln in existing.sorted(lambda l: ((l.plant or False) != plant, l.id)):
                if (ln.product_id, ln.week) in by_key:
                    repeated |= ln
                else:
                    by_key[(ln.product_id, ln.week)] = ln
            by_articulo = defaultdict(list)
            for ln in existing:
                by_articulo[(ln.product_id.qb_articulo_id or ln.product_id, ln.week)].append(ln)
            created = changed = kept = moved = 0
            to_create = []
            notes = []
            Apply = Line.with_context(qb_release_apply=True)
            # 3.31.0: la semana queda en la unidad en que pide el cliente (Lear en metros, Shawmut y FXI en
            # yardas); los kilos y los metros siguen en sus columnas. Antes quedaba en la unidad de venta y,
            # al cambiarle la unidad para ver los metros, el número de kilos se leía como metros (Lear, 20-nov).
            unit_of = release._qb_forecast_units()
            # 3.40.0 (Jose, 7-dic): por mes calendario, la línea que ya cubre ese mes es la misma aunque Ventas le
            # haya movido la semana: no se crea otra. 3.40.1: solo para los embarques del mes (con cantidad), sin
            # tomar la línea de otro embarque del mes, y cada línea una sola vez. Se busca por el mes que cubre, luego
            # por la misma fecha de entrega y, para las líneas de antes de 3.40.0 sin mes, por el mes de su entrega.
            if terms.group_mode == 'mes':
                shipments = {k for k, q in demand.items() if q > 1e-9 and info.get(k, {}).get('mes_cubre')}
                for key in sorted(shipments, key=lambda k: k[1]):
                    if key in by_key:
                        continue
                    product = key[0]
                    month, delivery = info[key]['mes_cubre'], info[key].get('delivery_date')
                    free = [(k, ln) for k, ln in by_key.items()
                            if k[0] == product and k not in shipments and ln.week >= current]
                    tests = (lambda ln: ln.mes_cubre == month,
                             lambda ln: delivery and ln.delivery_date == delivery,
                             lambda ln: not ln.mes_cubre and ln.delivery_date
                             and ln.delivery_date.replace(day=1) == month)
                    for test in tests:
                        found = [k for k, ln in free if test(ln)]
                        if found:
                            by_key[key] = by_key.pop(min(found, key=lambda k: abs((k[1] - key[1]).days)))
                            break
            for (product, week), qty in demand.items():
                ask = asked.get((product, week), 0.0)
                qty_origen, uom_origen = Line._qb_en_unidad(product, qty, unit_of.get(product))
                vals = dict(info[(product, week)], plant=plant, qty_origen=qty_origen, uom_origen=uom_origen,
                            origen='release', release_id=release.id, qty_release=ask, qty_propuesta=qty,
                            ajustado=False, release_cambio=False, week=week,
                            regla_nota=rule_notes.get((product, week), False))
                line = by_key.get((product, week))
                if line and line.ajustado:
                    by_key.pop((product, week))
                    proposal = qty
                    qty = ask
                    # 3.17.0 (Jose, 18-nov): el ajuste de Ventas se conserva; solo cambia lo que pide
                    # el cliente y, si cambió, la semana queda marcada. 3.40.0: también queda la cantidad que
                    # propone el release con sus reglas (rollos, mes) para aceptarla con «Usar la propuesta del release».
                    differs = abs(proposal - line.qty_propuesta) > 1e-6 if line.qty_propuesta else \
                        abs(qty - line.qty_release) > 1e-6
                    if differs:
                        moved += 1
                        notes.append(line._qb_change_vals(
                            line.qty_venta, line.qty_venta,
                            note="El cliente ahora pide %s (antes %s) y el release propone %s; se conserva el "
                                 "ajuste de Ventas" % (_qb_fmt(qty), _qb_fmt(line.qty_release), _qb_fmt(proposal))))
                    keep = dict(info[(product, week)], plant=plant, qty_release=qty, release_id=release.id,
                                qty_propuesta=proposal, regla_nota=rule_notes.get((product, week), False),
                                release_cambio=line.release_cambio or differs)
                    if line.week != week:
                        # Ventas le movió la semana: su fecha de entrega se queda.
                        keep.pop('delivery_date', None)
                    Apply.browse(line.id).write(keep)
                    kept += 1
                    continue
                if qty <= 1e-9:
                    continue  # 3.18.0: la regla la dejó en cero (se juntó o se descontó): se quita
                line = by_key.pop((product, week), None)
                if not line:
                    # La misma tela en otro código (metros / kilos): se cambia a la del release.
                    for candidate in by_articulo.get((product.qb_articulo_id or product, week), []):
                        if (candidate.product_id, week) in by_key:
                            line = by_key.pop((candidate.product_id, week))
                            vals['product_id'] = product.id
                            break
                if line:
                    Apply.browse(line.id).write(vals)
                    changed += 1
                else:
                    vals.update(company_id=release.company_id.id, partner_id=partner.id,
                                ship_to_id=ship_to.id or False, plant=plant,
                                product_id=product.id, week=week)
                    to_create.append(vals)
            new_lines = Line.create(to_create)
            created = len(new_lines)
            # Lo anterior a la primera semana del release (las congeladas que el release ya no trae)
            # no se toca.
            stale = Line.browse([ln.id for ln in by_key.values() if ln.week >= start]) \
                | repeated.filtered(lambda l: l.week >= start)
            # 3.17.0: una semana ajustada que el release ya no trae se queda, marcada.
            stale_kept = stale.filtered('ajustado')
            for line in stale_kept:
                notes.append(line._qb_change_vals(
                    line.qty_venta, line.qty_venta,
                    note="El release ya no trae la semana (antes pedía %s); se conserva el ajuste de "
                         "Ventas" % _qb_fmt(line.qty_release)))
            stale_kept.write({'qty_release': 0.0, 'qty_propuesta': 0.0, 'release_cambio': True})
            stale -= stale_kept
            kept += len(stale_kept)
            moved += len(stale_kept)
            removed = len(stale)
            stale.unlink()
            if notes:
                self.env['qb.forecast.change'].sudo().create(notes)
            previous = self.search([
                ('profile_id', '=', profile.id),
                ('state', '=', 'aplicado'), ('id', '!=', release.id)])
            previous.write({'state': 'reemplazado'})
            release.write({
                'state': 'aplicado',
                'applied_date': fields.Datetime.now(), 'applied_by_id': self.env.user.id,
            })
            Line.search([('release_id', '=', release.id)]).action_qb_refresh()
            body = "Aplicado al pronóstico vigente: %d semana(s) nueva(s), %d cambiada(s) y " \
                   "%d quitada(s) (ya no venían en el release)." % (created, changed, removed)
            if kept:
                body += " %d semana(s) ajustada(s) por Ventas se conservan; en %d el cliente cambió " \
                        "lo que pide (filtro «El cliente cambió» del pronóstico)." % (kept, moved)
            release.message_post(body=body)
        self.env['qb.demand.line'].action_qb_rebuild()
        return True


    def _qb_forecast_units(self):
        """{producto: 'm' | 'yd' | 'kg' | 'm2'}: la unidad en que el cliente pide cada producto del release,
        si todas sus partes la piden en la misma y se convierten por unidad (no con factor fijo).

        3.31.1: manda la unidad del catálogo, la misma con que se convierte la cantidad, no la que trae
        impresa el release (Saltillo imprime MTR en el WJ060 y pide en yardas; Ventas corrige el catálogo)."""
        self.ensure_one()
        found = defaultdict(set)
        for part in self.part_ids.filtered('product_id'):
            catalog = part.catalog_part_id
            auto = catalog.conversion != 'fija'
            uom = catalog.customer_uom or part.customer_uom
            found[part.product_id].add(units.forecast_unit(uom) if auto else None)
        return {product: next(iter(unit)) for product, unit in found.items() if len(unit) == 1 and None not in unit}

    def _qb_apply_rules(self, demand, info, existing, current, terms):
        """3.18.0: semanas congeladas, embarques cada N semanas y redondeo a rollos (release/reglas.py),
        por producto, según las condiciones de entrega del cliente (3.19.0). Devuelve ({(producto, lunes): cantidad},
        {(producto, lunes): nota}); agrega a ``info`` las semanas nuevas (la semana 4 que recibe lo de
        las congeladas, las congeladas que el release ya no trae)."""
        self.ensure_one()
        frozen = max(terms.frozen_weeks or 0, 0)
        group = terms.group_weeks if (terms.group_weeks or 0) > 1 else 0
        # 3.39.0 (Jose, 1-dic): FXI Juárez embarca por mes calendario. 3.40.0 (Jose, 7-dic): la entrega es N semanas
        # antes del primer lunes del mes (1 = el último lunes del mes anterior) y se embarca con el adelanto del
        # cliente, como cualquier semana del release.
        por_mes = max(terms.month_lead_weeks or 0, 0) if terms.group_mode == 'mes' else None
        if por_mes is not None:
            group = 0
        by_product = defaultdict(dict)
        for (product, week), qty in demand.items():
            by_product[product][week] = qty
        result, notes = {}, {}
        for product, asks in by_product.items():
            roll, roll_uom = terms._qb_roll_for(product)
            articulo = product.qb_articulo_id or product
            # 3.28.0/3.29.0 (Jose, 19-nov): una semana con pedido confirmado se queda con lo pedido; en las
            # congeladas es su programado y después de ellas es «fija».
            ordered = self._qb_week_orders(articulo, current, product)
            frozen_weeks = {current + timedelta(weeks=i) for i in range(frozen)}
            fijas = {w: q for w, q in ordered.items() if w not in frozen_weeks}
            if not (frozen or group or roll or fijas or por_mes is not None):
                result.update({(product, week): qty for week, qty in asks.items()})
                continue
            programado = defaultdict(float)
            for ln in existing:
                if (ln.product_id.qb_articulo_id or ln.product_id) != articulo or \
                        not current <= ln.week < current + timedelta(weeks=frozen):
                    continue
                qty = ln.qty_venta if ln.product_id == product else ln.product_id.qb_convertir(
                    ln.qty_venta, 'venta', product._qb_sale_unit())
                programado[ln.week] += qty or 0.0
            frozen_ordered = {w: q for w, q in ordered.items() if w in frozen_weeks}
            programado.update(frozen_ordered)

            def round_up(qty, product=product, roll=roll, roll_uom=roll_uom):
                in_roll = product.qb_convertir(qty, 'venta', roll_uom)
                if in_roll is None:
                    return None
                return product.qb_convertir(reglas.redondear_arriba(in_roll, roll), roll_uom, 'venta')

            entregas = {}
            weeks, week_notes = reglas.aplicar_reglas(
                asks, dict(programado), current, congeladas=frozen, agrupar=group,
                inicio_bloques=_monday(terms.group_start) if terms.group_start else None,
                redondear=round_up if roll else None, con_pedido=set(frozen_ordered), fijas=fijas,
                por_mes=por_mes, entregas=entregas, embarque=self._qb_ship_date,
                fecha_cliente={w: info[(product, w)].get('delivery_date') for w in asks})
            sample = next(iter(info[(product, w)] for w in asks))
            for week, qty in weeks.items():
                result[(product, week)] = qty
                info.setdefault((product, week), {k: v for k, v in sample.items() if k != 'delivery_date'})
                if week in entregas:
                    # 3.40.0: el embarque del mes lleva la fecha de entrega de la regla y el mes que cubre.
                    delivery, month = entregas[week]
                    info[(product, week)] = dict(info[(product, week)], delivery_date=delivery, mes_cubre=month)
                if week in week_notes:
                    notes[(product, week)] = week_notes[week]
        return result, notes

    def _qb_ship_date(self, delivery):
        """Fecha de embarque de una fecha de entrega en planta del cliente: la misma cuenta que las semanas del
        release (días de tránsito del perfil o días hábiles de adelanto de las condiciones de entrega)."""
        self.ensure_one()
        profile = self.profile_id
        if profile.date_basis != 'entrega':
            return delivery
        if profile.transit_days:
            return delivery - timedelta(days=profile.transit_days)
        return reglas.restar_dias_habiles(delivery, profile._qb_terms().lead_days)

    def _qb_week_orders(self, articulo, current, product):
        """{lunes: cantidad pedida} de las semanas desde la actual que tienen pedido confirmado, en la unidad
        de venta de ``product``. Solo cuando los pedidos se pueden atribuir a este perfil: con dirección de
        entrega, los de esa dirección; sin ella, si el cliente no tiene otro perfil (Saltillo y León
        comparten cliente y no se distinguen)."""
        self.ensure_one()
        profile = self.profile_id
        if not profile.ship_to_id and self.env['qb.release.profile'].search_count([
                ('partner_id', '=', profile.partner_id.id), ('company_id', '=', self.company_id.id),
                ('id', '!=', profile.id)]):
            return {}
        ordered = self.env['qb.forecast.line']._qb_ordered_by_week(
            self.company_id, profile.partner_id, articulo, profile.ship_to_id or None)
        out = {}
        for week, qty in ordered.items():
            if week >= current and qty and qty > 1e-6:
                if product != articulo:
                    qty = articulo.qb_convertir(qty, 'venta', product._qb_sale_unit())
                if qty:
                    out[week] = qty
        return out


class QbReleasePart(models.Model):
    _name = 'qb.release.part'
    _description = "Parte de un release"
    _order = 'release_id, customer_part'

    release_id = fields.Many2one('qb.release', required=True, ondelete='cascade',
                                 index=True)
    catalog_part_id = fields.Many2one('qb.customer.part', string="Parte del catálogo",
                                      required=True)
    product_id = fields.Many2one(related='catalog_part_id.product_id', string="Producto")
    mapping_state = fields.Selection(related='catalog_part_id.state',
                                     string="Catálogo")
    customer_part = fields.Char(string="Parte del cliente", required=True)
    description = fields.Char(string="Descripción del cliente")
    customer_po = fields.Char(string="PO / contrato")
    customer_uom = fields.Char(string="Unidad del cliente")
    cum_received = fields.Float(string="CUM recibido (cliente)")
    in_transit_qty = fields.Float(string="En tránsito")
    last_receipt_date = fields.Date(string="Última recepción")
    last_receipt_qty = fields.Float(string="Cantidad última recepción")
    packing_slip = fields.Char(string="Último packing slip")
    fab_auth_qty = fields.Float(string="Autorización Fab (CUM)")
    fab_auth_date = fields.Date(string="Fab hasta")
    raw_auth_qty = fields.Float(string="Autorización Raw (CUM)")
    raw_auth_date = fields.Date(string="Raw hasta")
    vendor_auth_qty = fields.Float(string="Autorización del proveedor")
    line_ids = fields.One2many('qb.release.line', 'release_part_id', string="Semanas")


class QbReleaseLine(models.Model):
    _name = 'qb.release.line'
    _description = "Semana de un release"
    _order = 'release_part_id, date_customer'

    release_part_id = fields.Many2one('qb.release.part', required=True,
                                      ondelete='cascade', index=True)
    release_id = fields.Many2one(related='release_part_id.release_id', store=True,
                                 index=True)
    product_id = fields.Many2one(related='release_part_id.product_id', store=True,
                                 string="Producto")
    date_customer = fields.Date(string="Fecha del cliente", required=True)
    date_ship = fields.Date(string="Fecha de embarque", compute='_compute_dates',
                            store=True)
    week = fields.Date(string="Semana (lunes)", compute='_compute_dates', store=True)
    qty_customer = fields.Float(string="Cantidad (unidad del cliente)")
    qty = fields.Float(string="Cantidad (unidad del producto)",
                       compute='_compute_qty', store=True, digits='Product Unit')
    qty_ok = fields.Boolean(string="Convertida", compute='_compute_qty', store=True)
    line_type = fields.Char(string="Tipo (cliente)", help="P = planeado, F = firme…")
    zone = fields.Selection([
        ('firme', "Firme"),
        ('materia_prima', "Materia prima autorizada"),
        ('planeado', "Planeado"),
    ], string="Zona", compute='_compute_zone', store=True)
    cum_req = fields.Float(string="CUM requerido")
    net_req = fields.Float(string="Neto requerido")

    @api.depends('date_customer', 'release_part_id.release_id.profile_id.date_basis',
                 'release_part_id.release_id.profile_id.transit_days')
    def _compute_dates(self):
        for line in self:
            profile = line.release_part_id.release_id.profile_id
            ship = line.date_customer
            if ship and profile.date_basis == 'entrega':
                if profile.transit_days:
                    ship = ship - timedelta(days=profile.transit_days)
                else:
                    # 3.19.0: sin días de tránsito en el perfil, los días de adelanto de las condiciones
                    # de entrega; 3.21.0: hábiles, sin sábados ni domingos (Jose, 19-nov).
                    lead = profile._qb_terms().lead_days
                    if lead:
                        ship = reglas.restar_dias_habiles(ship, lead)
            line.date_ship = ship
            line.week = _monday(ship) if ship else False

    @api.depends('qty_customer', 'release_part_id.catalog_part_id.product_id',
                 'release_part_id.catalog_part_id.state',
                 'release_part_id.catalog_part_id.conversion',
                 'release_part_id.catalog_part_id.factor',
                 'release_part_id.catalog_part_id.customer_uom')
    def _compute_qty(self):
        for line in self:
            catalog = line.release_part_id.catalog_part_id
            qty = catalog.to_product_qty(line.qty_customer) if catalog.product_id else None
            line.qty = qty or 0.0
            line.qty_ok = qty is not None

    @api.depends('week', 'release_part_id.fab_auth_date', 'release_part_id.raw_auth_date',
                 'release_part_id.release_id.release_date',
                 'release_part_id.release_id.profile_id.firm_rule',
                 'release_part_id.release_id.profile_id.firm_weeks')
    def _compute_zone(self):
        for line in self:
            part = line.release_part_id
            profile = part.release_id.profile_id
            if not line.week:
                line.zone = 'planeado'
                continue
            if profile.firm_rule == 'fab_auth' and part.fab_auth_date:
                firm = line.date_customer <= part.fab_auth_date
            else:
                start = _monday(part.release_id.release_date or line.week)
                firm = line.week < start + timedelta(weeks=profile.firm_weeks or 0)
            if firm:
                line.zone = 'firme'
            elif part.raw_auth_date and line.date_customer <= part.raw_auth_date:
                line.zone = 'materia_prima'
            else:
                line.zone = 'planeado'
