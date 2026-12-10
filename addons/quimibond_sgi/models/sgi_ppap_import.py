# -*- coding: utf-8 -*-
"""57.207.0: el listado de Calidad F-P-C14-01 («Listado de emisión de PPAP») → PPAP antecedentes en Odoo.

Jose subió el listado el 9-dic-2026 para que el PPAP automático parta de lo que Calidad ya emitió:

1. **Probar** lee el Excel (cada hoja con el encabezado «Numero de parte», «Articulo», «Cliente»…) y dice
   renglón por renglón qué haría: cliente y artículo que encontró en Odoo, o por qué no.
2. **Cargar** crea cada PPAP como **antecedente** (aprobado o enviado, con sus fechas), sin llenarlo desde
   Odoo ni crear AMEF, y marca «Exige PPAP» y el nivel en el cliente con el del PPAP más reciente. Si el
   cliente tiene niveles distintos en el listado, queda «Nivel por confirmar». No se repite: un PPAP con la
   misma referencia del listado no se vuelve a crear.

El artículo se busca por su clave; si no está (cambió de clave), por el número de parte del cliente en el
catálogo de partes del cliente. Lo que no se encuentra no se inventa: queda en la lista como «No se carga».
"""
import base64
import io
import re
import unicodedata
from datetime import date, datetime, timedelta

from dateutil.relativedelta import relativedelta

from odoo import api, fields, models
from odoo.exceptions import UserError

# Nombre del cliente en el listado → texto para buscarlo en Odoo (lo demás se busca tal cual).
CUSTOMER_ALIASES = {
    'TQ1': 'TQ-1',
    'SWISSTEX': 'ZWISSTEX',
}
STATUS_STATE = {'APROBADO': 'aprobado'}


def _norm(text):
    text = unicodedata.normalize('NFKD', str(text or '')).encode('ascii', 'ignore').decode()
    return re.sub(r'[^a-z0-9]+', '_', text.lower()).strip('_')


def _date(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return False


def _text(value):
    if value is None:
        return ''
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value).strip()


def read_listado(raw):
    """[{hoja, fila, no, solicitud, parte, articulo, cliente, nivel, emision, aprobacion, estatus}] del Excel."""
    try:
        import openpyxl
    except ImportError:
        raise UserError("openpyxl no está disponible en este servidor.")
    try:
        book = openpyxl.load_workbook(io.BytesIO(raw), read_only=True, data_only=True)
    except Exception as exc:
        raise UserError("No se pudo abrir el Excel: %s" % exc)
    wanted = {
        'no': 'no', 'fecha_de_solicitud': 'solicitud', 'numero_de_parte': 'parte', 'articulo': 'articulo',
        'cliente': 'cliente', 'nivel_de_emision': 'nivel', 'fecha_de_emision': 'emision',
        'fecha_de_aprovacion': 'aprobacion', 'fecha_de_aprobacion': 'aprobacion', 'estatus': 'estatus',
    }
    out = []
    for sheet in book.worksheets:
        header, index = None, {}
        for number, row in enumerate(sheet.iter_rows(values_only=True), start=1):
            if header is None:
                keys = [_norm(c) for c in row]
                if 'numero_de_parte' in keys and 'cliente' in keys:
                    header = keys
                    for i, key in enumerate(keys):
                        if key in wanted and wanted[key] not in index:
                            index[wanted[key]] = i
                continue
            first = row[index['no']] if 'no' in index and index['no'] < len(row) else None
            if not isinstance(first, (int, float)):
                continue
            get = lambda k: row[index[k]] if k in index and index[k] < len(row) else None  # noqa: E731
            out.append({
                'hoja': sheet.title, 'fila': number, 'no': _text(first),
                'solicitud': _date(get('solicitud')), 'parte': _text(get('parte')),
                'articulo': _text(get('articulo')), 'cliente': _text(get('cliente')),
                'nivel': _text(get('nivel')), 'emision': _date(get('emision')),
                'aprobacion': _date(get('aprobacion')), 'estatus': _text(get('estatus')).upper(),
            })
    if not out:
        raise UserError("No encontré renglones: el listado debe tener el encabezado «Numero de parte» y «Cliente».")
    return out


class SgiPpapImport(models.TransientModel):
    _name = 'sgi.ppap.import'
    _description = "Importar el listado de PPAP de Calidad (F-P-C14-01)"

    file = fields.Binary(string="Listado (Excel)", required=True)
    filename = fields.Char(string="Archivo")
    tested = fields.Boolean(readonly=True)
    line_ids = fields.One2many('sgi.ppap.import.line', 'wizard_id', string="Renglones", readonly=True)
    summary = fields.Text(string="Resumen", readonly=True)

    # ------------------------------------------------------------------
    def _find_partner(self, name):
        query = CUSTOMER_ALIASES.get(name.upper().strip(), name.strip())
        Partner = self.env['res.partner'].sudo()
        partners = Partner.search([('is_company', '=', True), ('name', '=ilike', query)], limit=1) or \
            Partner.search([('is_company', '=', True), ('name', '=ilike', query + '%'),
                            ('customer_rank', '>', 0)], order='customer_rank desc', limit=1)
        return partners

    def _find_product(self, code, part, partner):
        Tmpl = self.env['product.template'].sudo().with_context(active_test=False)
        clean = re.sub(r'\s+', '', code or '').upper()
        if clean:
            tmpls = Tmpl.search([('default_code', '=', clean)])
            active = tmpls.filtered('active')
            if active:
                return active[:1], "por su clave"
        if part and partner and 'qb.customer.part' in self.env:
            cp = self.env['qb.customer.part'].sudo().search([
                ('partner_id', 'child_of', partner.commercial_partner_id.id), ('customer_part', '=', part),
                ('state', '=', 'confirmado')], limit=1)
            product = cp.product_id if cp and 'product_id' in cp._fields else None
            if product:
                return product.product_tmpl_id, "por el número de parte del cliente (clave en el listado: %s)" % code
        return Tmpl.browse(), ""

    def _plan(self):
        """Lo que haría la carga, renglón por renglón, sin escribir."""
        self.ensure_one()
        rows = read_listado(base64.b64decode(self.file))
        Ppap = self.env['sgi.ppap'].sudo()
        plan = []
        for row in rows:
            ref = "F-P-C14-01 %s #%s %s %s" % (row['hoja'], row['no'], row['cliente'], row['parte'])
            vals = {'sheet': row['hoja'], 'row': row['fila'], 'customer': row['cliente'], 'part': row['parte'],
                    'article': row['articulo'], 'level': row['nivel'], 'status': row['estatus'],
                    'date_submitted': row['emision'], 'date_decision': row['aprobacion'], 'import_ref': ref}
            partner = self._find_partner(row['cliente'])
            product, how = self._find_product(row['articulo'], row['parte'], partner) if partner else (None, "")
            if not partner:
                vals.update(action='skip', note="El cliente «%s» no está en Odoo." % row['cliente'])
            elif not product:
                vals.update(action='skip', partner_id=partner.id,
                            note="El artículo «%s» no está en Odoo (ni la parte %s en el catálogo del cliente)." % (
                                row['articulo'], row['parte']))
            elif row['nivel'] not in ('1', '2', '3', '4', '5'):
                vals.update(action='skip', partner_id=partner.id, product_tmpl_id=product.id,
                            note="Nivel «%s» no válido en el listado: corríjalo y vuelva a cargar." % row['nivel'])
            elif Ppap.search_count([('sgi_import_ref', '=', ref)]):
                vals.update(action='exists', partner_id=partner.id, product_tmpl_id=product.id,
                            note="Ya se cargó.")
            else:
                vals.update(action='create', partner_id=partner.id, product_tmpl_id=product.id,
                            note="Artículo encontrado %s." % how if how else "")
            plan.append(vals)
        return plan

    def action_test(self):
        self.ensure_one()
        plan = self._plan()
        self.line_ids.unlink()
        self.write({'tested': True, 'line_ids': [(0, 0, v) for v in plan], 'summary': self._summary(plan)})
        return self._reopen()

    @staticmethod
    def _summary(plan):
        n = {a: sum(1 for p in plan if p['action'] == a) for a in ('create', 'exists', 'skip')}
        return "%d renglones: %d se cargan, %d ya estaban, %d no se cargan." % (
            len(plan), n['create'], n['exists'], n['skip'])

    def action_load(self):
        self.ensure_one()
        if not self.tested:
            raise UserError("Primero «Probar»: revise qué se carga y qué no.")
        if not (self.env.user.has_group('quimibond_sgi.group_sgi_user')
                or self.env.user.has_group('quality.group_quality_user')):
            raise UserError("Solo SGI o Calidad cargan el listado de PPAP.")
        plan = self._plan()
        Ppap = self.env['sgi.ppap'].with_context(sgi_ppap_no_fill=True, mail_create_nosubscribe=True)
        created = Ppap
        for p in plan:
            if p['action'] != 'create':
                continue
            state = STATUS_STATE.get(p['status'], 'enviado' if p['date_submitted'] else 'preparacion')
            created |= Ppap.create({
                'partner_id': p['partner_id'], 'product_tmpl_id': p['product_tmpl_id'], 'level': p['level'],
                'reason': 'solicitud_cliente', 'state': state, 'customer_part_number': p['part'],
                'date_submitted': p['date_submitted'], 'date_decision': p['date_decision'] if state == 'aprobado'
                else False, 'sgi_is_history': True, 'sgi_import_ref': p['import_ref'],
                'notes': "Antecedente del listado de Calidad F-P-C14-01 (hoja %s, renglón %s): %s %s, nivel %s, "
                         "estatus «%s»." % (p['sheet'], p['row'], p['customer'], p['article'], p['level'],
                                           p['status'] or 'sin estatus'),
            })
        self._update_customers(plan)
        self.write({'summary': self._summary(plan) + " Cargados: %d." % len(created)})
        return {
            'type': 'ir.actions.act_window', 'name': "PPAP cargados del listado", 'res_model': 'sgi.ppap',
            'view_mode': 'list,form', 'domain': [('id', 'in', created.ids)],
        }

    def _update_customers(self, plan):
        """«Exige PPAP» y el nivel del PPAP más reciente de cada cliente; «por confirmar» si el listado trae
        niveles distintos para ese cliente."""
        by_partner = {}
        for p in plan:
            if p.get('partner_id') and p['level'] in ('1', '2', '3', '4', '5'):
                by_partner.setdefault(p['partner_id'], []).append(p)
        Partner = self.env['res.partner'].sudo()
        for partner_id, rows in by_partner.items():
            latest = max(rows, key=lambda r: (r['date_decision'] or r['date_submitted'] or date.min))
            levels = {r['level'] for r in rows}
            partner = Partner.browse(partner_id).with_company(self.env.company)
            vals = {'sgi_requires_ppap': True}
            if not partner.sgi_ppap_level:
                vals['sgi_ppap_level'] = latest['level']
                vals['sgi_ppap_level_to_confirm'] = len(levels) > 1
            partner.write(vals)

    def _reopen(self):
        return {'type': 'ir.actions.act_window', 'res_model': self._name, 'res_id': self.id,
                'view_mode': 'form', 'target': 'new'}


class SgiPpapImportLine(models.TransientModel):
    _name = 'sgi.ppap.import.line'
    _description = "Renglón del listado de PPAP"
    _order = 'id'

    wizard_id = fields.Many2one('sgi.ppap.import', required=True, ondelete='cascade')
    action = fields.Selection([('create', "Se carga"), ('exists', "Ya estaba"), ('skip', "No se carga")],
                              string="Qué pasa")
    sheet = fields.Char(string="Hoja")
    row = fields.Integer(string="Renglón")
    customer = fields.Char(string="Cliente (listado)")
    part = fields.Char(string="Número de parte")
    article = fields.Char(string="Artículo (listado)")
    level = fields.Char(string="Nivel")
    status = fields.Char(string="Estatus")
    date_submitted = fields.Date(string="Emisión")
    date_decision = fields.Date(string="Aprobación")
    partner_id = fields.Many2one('res.partner', string="Cliente en Odoo")
    product_tmpl_id = fields.Many2one('product.template', string="Artículo en Odoo")
    import_ref = fields.Char(string="Referencia")
    note = fields.Char(string="Nota")


class SgiPpapRevalidation(models.Model):
    """Revalidación anual: el PPAP nuevo nace solo antes del aniversario del último aprobado."""
    _inherit = 'sgi.ppap'

    sgi_is_history = fields.Boolean(
        string="Antecedente", readonly=True, copy=False,
        help="PPAP emitido antes de Odoo, cargado del listado de Calidad F-P-C14-01. No se llena desde Odoo.")
    sgi_import_ref = fields.Char(string="Referencia del listado", readonly=True, copy=False, index=True)
    sgi_revalidation_of_id = fields.Many2one('sgi.ppap', string="Revalida a", readonly=True, copy=False,
                                             help="El PPAP aprobado cuyo aniversario originó esta revalidación.")
    sgi_revalidation_due = fields.Date(
        string="Revalidar antes del", compute='_compute_sgi_revalidation_due', store=True,
        help="Aprobación + meses de revalidación (parámetro quimibond_sgi.ppap_revalidacion_meses, 12).")

    @api.depends('state', 'date_decision', 'date_submitted')
    def _compute_sgi_revalidation_due(self):
        months = int(self.env['ir.config_parameter'].sudo().get_param(
            'quimibond_sgi.ppap_revalidacion_meses', 12) or 12)
        for ppap in self:
            base = ppap.date_decision if ppap.state == 'aprobado' else False
            ppap.sgi_revalidation_due = base + relativedelta(months=months) if base else False

    def action_sgi_fill(self):
        if self.filtered('sgi_is_history'):
            raise UserError("Un antecedente del listado no se llena desde Odoo: cree la revalidación.")
        return super().action_sgi_fill()

    @api.model
    def cron_sgi_ppap_revalidation(self):
        """Crea el PPAP de revalidación de cada parte de un cliente que exige PPAP, `aviso` días antes del
        aniversario del último aprobado, si no hay ya uno abierto (preparación o enviado) más reciente."""
        get = self.env['ir.config_parameter'].sudo().get_param
        notice = int(get('quimibond_sgi.ppap_revalidacion_aviso_dias', 30) or 30)
        limit = fields.Date.context_today(self) + timedelta(days=notice)
        due = self.search([('state', '=', 'aprobado'), ('sgi_revalidation_due', '!=', False),
                           ('sgi_revalidation_due', '<=', limit)], order='date_decision desc')
        done, created = set(), self.browse()
        for old in due:
            key = (old.partner_id.commercial_partner_id.id, old.product_tmpl_id.id)
            if key in done:
                continue
            done.add(key)
            partner = old.partner_id
            if not (partner.sgi_requires_ppap or partner.commercial_partner_id.sgi_requires_ppap):
                continue
            newer = self.search_count([
                ('partner_id', 'child_of', key[0]), ('product_tmpl_id', '=', key[1]), ('id', '!=', old.id),
                '|', ('state', 'in', ('preparacion', 'enviado', 'interino')),
                '&', ('state', '=', 'aprobado'), ('date_decision', '>', old.date_decision)])
            if newer:
                continue
            # 57.211.0: una parte que falla (producto archivado, ruta rota) no detiene a las demás ni deshace
            # las ya creadas, y queda en «Fallas de procesos automáticos».
            try:
                with self.env.cr.savepoint():
                    new = self.create({
                        'partner_id': old.partner_id.id, 'product_tmpl_id': old.product_tmpl_id.id,
                        'level': partner.sgi_ppap_level or old.level, 'reason': 'recertificacion',
                        'customer_part_number': old.customer_part_number, 'sgi_revalidation_of_id': old.id,
                        'notes': "Revalidación anual de %s (aprobado el %s, revalidar antes del %s)." % (
                            old.folio, old.date_decision, old.sgi_revalidation_due),
                    })
            except Exception:  # noqa: BLE001 — se registra y sigue con la siguiente parte
                self.env['sgi.cron']._sgi_record_failure("Revalidación anual de PPAP", old)
                continue
            created |= new
        return created
