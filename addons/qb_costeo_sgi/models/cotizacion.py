# -*- coding: utf-8 -*-
"""La cotización y el proyecto de desarrollo de producto (C1).

Toma del proyecto lo que ya está capturado una sola vez (regla del brief: sin
recaptura): cliente, artículo en desarrollo, gramaje / ancho / galga de la
tabla de características (`sgi.dev.characteristic`, claves `masa`, `ancho`,
`galga`) y volumen y precio objetivo de la solicitud. También apunta las
fichas C1 de costo y cotización a este modelo y liga las cotizaciones
importadas del cotizador anterior con su proyecto FT.
"""
import logging
import re

from odoo import api, fields, models
from odoo.exceptions import UserError

from odoo.addons.qb_cotizador.models.cotizacion import YARDA_M

_logger = logging.getLogger(__name__)

CODE_GAUGE = 'galga'
# 1.8.0: el lote mínimo es texto libre del PDF («2,000 yd», «5,000 m», «300 kg»).
LOTE_RE = re.compile(r'([\d][\d,]*(?:\.\d+)?)\s*(yardas|yarda|yds|yd|metros|metro|mts|mt|m|kilos|kgs|kg)\b')
LOTE_UNIDADES = {'yardas': 'yd', 'yarda': 'yd', 'yds': 'yd', 'yd': 'yd', 'metros': 'm', 'metro': 'm', 'mts': 'm',
                 'mt': 'm', 'm': 'm', 'kilos': 'kg', 'kgs': 'kg', 'kg': 'kg'}
# Ligas decididas a mano (Jose, 2026-10-07): cotización vieja → proyecto.
# 1.2.0 (Jose 2026-10-08, punto 1): la liga nunca cambia valores de origen
# (la galga «21» que ponía 1.0.0 se regresó a «18» por MCP).
LEGACY_PROJECT_LINKS = {121: 491}
C1_COT_DELIVERABLES = {
    'C1-COSTO': {
        'measure_domain': "[('project_id', '!=', False), ('approved_date', '!=', False)]",
        'measure_date_field': 'approved_date', 'measure_user_field': 'approved_by_id',
        'complete_domain': "[('precio_objetivo', '>', 0)]",
        'complete_criteria': "Cotización del desarrollo aprobada por el puesto con precio al cliente.",
    },
    # 1.2.0 (Jose 2026-10-08, punto 3): C1.06 se mide con la cotización
    # presentada (y lo que fue presentada: vencida, ganada, perdida).
    'C1-COTIZACION': {
        'measure_domain': "[('project_id', '!=', False), ('presented_date', '!=', False), "
                          "('state', 'in', ('presentada', 'vencida', 'ganada', 'perdida'))]",
        'measure_date_field': 'presented_date', 'measure_user_field': 'presented_by_id',
        'complete_domain': "[('validez_hasta', '!=', False)]",
        'complete_criteria': "Presentada al cliente con precio, vigencia, mínimo, tiempo de entrega y rollo.",
    },
    # 1.3.0 (Jose 2026-10-08, 5.6): C1.17 se mide con el precio de la cotización ganada en la
    # tarifa del cliente (antes: producto vendible por categoría), completo cuando el artículo ya
    # está liberado con lista de materiales.
    'C1-ARTICULO': {
        'measure_domain': "[('project_id', '!=', False), ('pricelist_item_id', '!=', False)]",
        'measure_date_field': 'tarifa_fecha', 'measure_user_field': 'tarifa_user_id',
        'complete_domain': "[('product_id.product_tmpl_id.sgi_dev_state', '=', 'liberado'), "
                           "('product_id.product_tmpl_id.bom_ids', '!=', False)]",
        'complete_criteria': "Precio de la cotización ganada en la tarifa del cliente; artículo liberado con "
                             "lista de materiales.",
    },
}


class QbCotizadorCotizacionSgi(models.Model):
    _inherit = 'qb.cotizador.cotizacion'

    project_id = fields.Many2one(
        'project.project', string='Proyecto de desarrollo', index=True, tracking=True,
        domain="[('sgi_is_ft', '=', True), ('is_template', '=', False)]",
        help='Proyecto de desarrollo de producto (C1) al que pertenece la cotización.')
    project_revision = fields.Integer(
        string='Revisión del desarrollo cotizada', readonly=True, copy=False,
        help='Revisión del proyecto con la que se calculó el costo.')

    # 1.8.0: el lote mínimo contra un baño de tintorería (mínimo de baño del jet, quimibond_sgi 57.194.0).
    bano_alerta = fields.Char(compute='_compute_bano_alerta')

    @api.depends('lote_minimo', 'project_id', 'consumo_kg', 'pdf_kg_por_m', 'volumen_uom')
    def _compute_bano_alerta(self):
        for rec in self:
            rec.bano_alerta = rec._qb_sgi_bano_alerta()

    def _qb_sgi_bano_alerta(self):
        """Texto del aviso si el lote mínimo, pasado a kg de tela teñida, no llena un baño; '' si lo llena o si
        no se puede medir (sin teñido en el desarrollo, sin mínimo de baño o sin kg por metro)."""
        self.ensure_one()
        project = self.project_id
        if not project or not project.sgi_dev_product_tenido_id or not self.lote_minimo:
            return ''
        match = LOTE_RE.search(self.lote_minimo.lower())
        if not match:
            return ''
        cantidad = float(match.group(1).replace(',', ''))
        unidad = LOTE_UNIDADES.get(match.group(2))
        bath, src = project._sgi_dev_min_bath()
        if not cantidad or not unidad or not bath:
            return ''
        if unidad == 'kg':
            kg_u = 1.0
        else:
            # kg de tela teñida por metro de acabado: el consumo de la receta; si no, el peso del metro.
            kg_m = self.consumo_kg if self.costo_fuente == 'receta' and self.consumo_kg else self.pdf_kg_por_m
            if not kg_m:
                return ''
            kg_u = kg_m * (YARDA_M if unidad == 'yd' else 1.0)
        kg = cantidad * kg_u
        if kg >= bath:
            return ''
        sube = bath / kg_u
        return ('El lote mínimo (%s ≈ %s kg de %s) no llena un baño de tintorería (%s kg: %s): cada pedido mínimo '
                'paga un baño incompleto. Un baño completo son unos %s %s.' % (
                    self.lote_minimo, '{:,.1f}'.format(kg), project.sgi_dev_product_tenido_id.default_code or 'teñido',
                    '{:g}'.format(bath), src, '{:,.0f}'.format(sube), unidad))

    # ------------------------------------------------------------------
    @api.model
    def _sgi_pick_line(self, project, code):
        return project._sgi_dev_pick(project.sgi_dev_line_ids, code)

    def _qb_sgi_vals_from_project(self, project):
        """Lo que la cotización toma del proyecto; solo lo que el proyecto tiene."""
        vals = {}
        if project.partner_id:
            vals['partner_id'] = project.partner_id.id
        if project.sgi_dev_product_id:
            vals['product_id'] = project.sgi_dev_product_id.id
        elif project.sgi_dev_product_name:
            vals['spec_descripcion'] = project.sgi_dev_product_name
        # 1.4.0 (Dirección General 2026-10-09): el artículo base del desarrollo es el producto hermano
        # de la cotización; sin artículo generado, el costo se toma de él.
        if project.sgi_dev_base_product_id:
            vals['hermano_product_id'] = project.sgi_dev_base_product_id.id
            if not project.sgi_dev_product_id:
                vals['costo_fuente'] = 'hermano'
        # 1.8.0 (Dirección General 2026-10-26): con artículo generado, el costo sale de su receta (el artículo
        # nuevo no tiene costo en el período: antes caía al hermano). Si ya se produjo y tiene costo, el período.
        if project.sgi_dev_product_id:
            vals['costo_fuente'] = 'periodo' if self._qb_sgi_tiene_costo(project.sgi_dev_product_id, project) \
                else 'receta'
        from odoo.addons.quimibond_ficha_tecnica_tela.models.ficha_tecnica_caracteristica import (
            CODE_MASS, CODE_WIDTH)
        mass = self._sgi_pick_line(project, CODE_MASS)
        width = self._sgi_pick_line(project, CODE_WIDTH)
        gauge = self._sgi_pick_line(project, CODE_GAUGE)
        if mass and mass.spec_nominal:
            vals['spec_gramaje'] = mass.spec_nominal
        if width and width.spec_nominal:
            vals['spec_ancho'] = width.spec_nominal
        if gauge and (gauge.spec_nominal or gauge.spec_text):
            vals['spec_galga'] = gauge.spec_text or ('%g' % gauge.spec_nominal)
        if project.sgi_dev_volume:
            vals['volumen'] = project.sgi_dev_volume
            vals['volumen_uom'] = project.sgi_dev_volume_uom or 'm'
        if project.sgi_dev_target_price:
            vals['precio_objetivo'] = project.sgi_dev_target_price
            if project.sgi_dev_currency_id:
                vals['currency_id'] = project.sgi_dev_currency_id.id
        return vals

    @api.model
    def _qb_sgi_tiene_costo(self, product, project):
        company = project.company_id or self.env.company
        Periodo = self.env['qb.periodo'].sudo()
        # El mismo período con que cotiza `_periodo_para_cotizar`: el último cerrado o, sin ninguno, el último con
        # costos calculados.
        periodo = Periodo.para_cotizar(company) or Periodo.search(
            [('company_id', '=', company.id), ('costo_ids', '!=', False)], order='period desc', limit=1)
        if not periodo:
            return False
        return bool(self.env['qb.costo.unitario'].sudo().search_count(
            [('periodo_id', '=', periodo.id), ('product_id', '=', product.id), ('costo_produccion', '>', 0)],
            limit=1))

    @api.onchange('project_id')
    def _onchange_project_id(self):
        if self.project_id:
            self.update(self._qb_sgi_vals_from_project(self.project_id))

    @api.model_create_multi
    def create(self, vals_list):
        for vals in vals_list:
            if vals.get('project_id') and not self.env.context.get('qb_sgi_no_fill'):
                project = self.env['project.project'].browse(vals['project_id'])
                for k, v in self._qb_sgi_vals_from_project(project).items():
                    vals.setdefault(k, v)
        return super().create(vals_list)

    def action_tomar_del_proyecto(self):
        for rec in self.filtered('project_id'):
            rec.write(rec._qb_sgi_vals_from_project(rec.project_id))
        return True

    def action_calcular(self):
        res = super().action_calcular()
        for rec in self.filtered('project_id'):
            rec.project_revision = rec.project_id.sgi_dev_revision
        return res

    def _validar_para_aprobacion(self):
        res = super()._validar_para_aprobacion()
        # 1.4.0: con renglones «Por capturar» en las listas del desarrollo, el costo no está completo.
        if self.project_id and self.project_id.sgi_dev_bom_pending_count:
            raise UserError("El desarrollo %s tiene %d renglón(es) de lista de materiales por capturar (componentes "
                            "que dependen de la clave que cambió respecto al artículo base). Captúrelos antes de "
                            "pedir aprobación." % (self.project_id.display_name, self.project_id.sgi_dev_bom_pending_count))
        return res

    # ------------------------------------------------------------------
    # 1.3.0 (Jose 2026-10-08, 5.6): precio en tarifa automático al ganar
    # ------------------------------------------------------------------
    def _producto_para_tarifa(self):
        """La cotización de un desarrollo se hace antes de que exista el artículo: al ganar, el
        precio va al artículo acabado que generó el proyecto."""
        product = super()._producto_para_tarifa()
        if not product and self.project_id.sgi_dev_product_id:
            product = self.project_id.sgi_dev_product_id
        return product

    def _qb_sgi_vivas_para_tarifa(self):
        """Cotizaciones del proyecto que pueden llevar su precio a la tarifa (no perdidas ni
        reemplazadas)."""
        return self.filtered(lambda c: c.state in ('presentada', 'vencida', 'ganada'))

    # ------------------------------------------------------------------
    # 1.1.0 (Jose 2026-10-08, punto 2): el candado es una aprobación de Odoo
    # (Aprobaciones), no un estado editable. La solicitud nace en la categoría
    # y el asunto del rol «Aprueba» de C1.05 (puesto 183 por el SGI): quien
    # aprueba ahí presenta la cotización; quien rechaza la regresa a borrador.
    # ------------------------------------------------------------------
    approval_request_id = fields.Many2one('approval.request', string="Solicitud de aprobación", readonly=True,
                                          copy=False, ondelete='set null')
    approval_request_status = fields.Selection(related='approval_request_id.request_status', string="Estado en Aprobaciones")

    @api.model
    def _qb_sgi_approval_role(self):
        Role = self.env['sgi.activity.role'].sudo()
        return Role.search([('role', '=', 'aprueba'), ('approval_kind', '=', 'solicitud'),
                            ('activity_id.process_id.code', '=', 'C1'), ('activity_id.number', '=', 'C1.05'),
                            ('approval_category_id', '!=', False)], limit=1)

    @api.model
    def _qb_sgi_approval_subject(self):
        """(categoría, asunto) de Aprobaciones para la cotización; (vacío, vacío) si C1.05 no tiene
        aprobación como solicitud (entonces aprueba el puesto desde la cotización)."""
        role = self._qb_sgi_approval_role()
        if not role:
            return self.env['approval.category'], self.env['sgi.approval.subject']
        Subject = self.env['sgi.approval.subject'].sudo()
        subject = Subject.search([('role_id', '=', role.id), ('category_id', '=', role.approval_category_id.id)], limit=1)
        if not subject:
            subject = Subject.create({'name': 'Cotización de desarrollo (precio antes de cotizar)',
                                      'category_id': role.approval_category_id.id, 'role_id': role.id})
        return role.approval_category_id, subject

    def _qb_sgi_approval_pending(self):
        self.ensure_one()
        return bool(self.approval_request_id) and self.approval_request_id.request_status in ('new', 'pending')

    def action_enviar_aprobacion(self):
        res = super().action_enviar_aprobacion()
        for rec in self:
            if rec._qb_sgi_approval_pending():
                continue
            category, subject = self._qb_sgi_approval_subject()
            if not category:
                rec.message_post(body="C1.05 no tiene aprobación como solicitud en el SGI: aprueba el puesto "
                                      "configurado desde la cotización.")
                continue
            label = rec.folio or rec.name
            # 1.5.0 (Dirección General 2026-10-09): la solicitud y sus aprobadores se crean con sudo.
            # El vendedor (Usuario interno, sin grupos de Aprobaciones) no puede crear
            # `approval.approver`, que nace solo al poner la categoría; `request_owner_id` sigue
            # siendo quien la manda, para que en Aprobaciones se vea quién la pidió.
            request = self.env['approval.request'].sudo().create({
                'name': "Cotización %s · %s" % (label, rec.partner_id.name or 'sin cliente'),
                'category_id': category.id, 'sgi_subject_id': subject.id, 'request_owner_id': self.env.uid,
                'reference': label, 'company_id': rec.company_id.id, 'qb_cotizacion_id': rec.id,
                'reason': "<p>%s %s · precio %s %s (%.4f MXN) · piso lleno %.4f · piso ocioso %.4f · margen neto "
                          "%.1f %% · semáforo %s · costo de la muestra %.2f MXN.%s</p>" % (
                              rec.product_id.default_code or rec.spec_descripcion or '', label, rec.precio_objetivo,
                              rec.currency_id.name, rec.precio_mxn, rec.piso_lleno, rec.piso_ocioso,
                              rec.margen_neto_pct, rec.semaforo or 'sin precio', rec.costo_muestra,
                              (" Proyecto %s." % rec.project_id.display_name) if rec.project_id else ''),
            })
            request.sudo().action_confirm()
            rec.write({'approval_request_id': request.id})
            rec.activity_unlink(['mail.mail_activity_data_todo'])
            rec.message_post(body="Solicitud %s enviada a Aprobaciones (%s): la cotización se presenta cuando se "
                                  "apruebe ahí." % (request.name, category.name))
        return res

    def action_volver_a_borrador(self):
        """1.5.0: retirar la cotización cancela su solicitud viva en Aprobaciones (con sudo: el
        vendedor no tiene grupos de Aprobaciones); volver a enviar crea una solicitud nueva."""
        res = super().action_volver_a_borrador()
        for rec in self.filtered(lambda r: r.approval_request_id and r.approval_request_id.request_status in ('new', 'pending')):
            request = rec.approval_request_id.sudo().with_context(qb_from_approval=True)
            request.action_cancel()
            rec.message_post(body="Solicitud %s cancelada en Aprobaciones: la cotización se retiró." % request.name)
        return res

    def _qb_sgi_approver_line(self, user):
        """1.9.0: el renglón de aprobador de ``user`` en la solicitud viva (pendiente o por iniciar); vacío
        si no la aprueba. Con sudo: quien aprueba puede no tener grupos de Aprobaciones."""
        self.ensure_one()
        if not self._qb_sgi_approval_pending():
            return self.env['approval.approver']
        return self.approval_request_id.sudo().approver_ids.filtered(
            lambda a: a.user_id == user and a.status in ('new', 'pending'))[:1]

    def _puede_aprobar(self, user):
        if self.env.context.get('qb_from_approval'):
            return True
        if self._qb_sgi_approval_pending():
            # 1.9.0 (Dirección General 2026-11-04): quien aprueba la solicitud la aprueba también desde la
            # cotización; antes solo se podía en Aprobaciones.
            return bool(self._qb_sgi_approver_line(user)) and not self._pidio_la_aprobacion(user)
        return super()._puede_aprobar(user)

    def action_aprobar(self):
        if not self.env.context.get('qb_from_approval'):
            pendientes = self.filtered(lambda r: r._qb_sgi_approval_pending())
            for rec in pendientes:
                line = rec._qb_sgi_approver_line(self.env.user)
                if not line or rec._pidio_la_aprobacion(self.env.user):
                    raise UserError("Esta cotización la aprueba %s (solicitud %s en Aprobaciones)." % (
                        ', '.join(rec.approval_request_id.sudo().approver_ids.filtered(
                            lambda a: a.status in ('new', 'pending')).user_id.mapped('name')) or 'el aprobador',
                        rec.approval_request_id.name))
                # 1.9.0: se aprueba la misma solicitud. Aprobaciones queda al día y, si con esto queda aprobada,
                # presenta la cotización (_qb_after_decision); si la categoría pide más aprobadores, espera.
                rec.approval_request_id.sudo().action_approve(approver=line)
                if rec.state == 'por_aprobar':
                    rec.message_post(body="%s aprobó desde la cotización; la solicitud %s espera a los demás "
                                          "aprobadores." % (self.env.user.name, rec.approval_request_id.name))
            self = self - pendientes  # noqa: PLW0642 — las demás siguen el camino de siempre
            if not self:
                return True
        res = super().action_aprobar()
        for rec in self.filtered(lambda r: r.project_id and r.project_id.qb_costo_bloqueado):
            # 1.9.2: con sudo; quien aprueba (Finanzas) no siempre escribe en Proyectos. Sigue a su nombre.
            rec.project_id.sudo().write({'qb_costo_bloqueado': False, 'qb_costo_bloqueo_nota': False})
            rec.project_id.sudo().message_post(body='Cotización %s aprobada tras la revisión: el desarrollo sigue.'
                                        % rec.folio)
        return res

    def _regresar(self, motivo, nota=None):
        """1.9.0: regresar desde la cotización con una solicitud viva en Aprobaciones la rechaza (el renglón de
        quien regresa) o, si no es aprobador, la cancela; así no queda una solicitud pendiente de una cotización
        que ya volvió a borrador. Lo que llega de Aprobaciones (``qb_from_approval``) ya viene decidido."""
        vivas = self.env['approval.request']
        if not self.env.context.get('qb_from_approval'):
            for rec in self.filtered(lambda r: r._qb_sgi_approval_pending()):
                vivas |= rec.approval_request_id
        lineas = {req.id: req.qb_cotizacion_id._qb_sgi_approver_line(self.env.user) for req in vivas}
        res = super()._regresar(motivo, nota)
        for req in vivas.sudo().with_context(qb_from_approval=True):
            line = lineas.get(req.id)
            if line:
                req.action_refuse(approver=line)
            else:
                req.action_cancel()
        return res

    # ------------------------------------------------------------------
    # Fichas C1 medidas con la cotización
    # ------------------------------------------------------------------
    @api.model
    def _qb_sgi_apuntar_entregables(self):
        """C1-COSTO y C1-COTIZACION se miden con la cotización; la actividad
        que solo entrega ese entregable pasa a medirse «por su entregable»."""
        if 'sgi.deliverable' not in self.env:
            return
        Deliverable = self.env['sgi.deliverable'].sudo()
        ir_model = self.env['ir.model'].sudo()._get(self._name)
        for code, vals in C1_COT_DELIVERABLES.items():
            for deliverable in Deliverable.with_context(active_test=False).search([('code', '=', code)]):
                dvals = {k: v for k, v in vals.items() if k in deliverable._fields}
                deliverable.write(dict(dvals, odoo_model_id=ir_model.id))
                # Manual o «Registro en Odoo» sin modelo (el del cotizador anterior se borró con
                # qb_capacidad_costeo y quedó vacío): al entregable.
                domain = [('output_deliverable_ids', 'in', deliverable.id), ('measure_method', 'in', ('manual', 'odoo'))]
                activities = self.env['sgi.process.activity'].sudo().search(domain).filtered(
                    lambda a: a.measure_method == 'manual' or not a.measure_model_id)
                for activity in activities.filtered(lambda a: a.output_deliverable_ids == deliverable):
                    try:
                        with self.env.cr.savepoint():
                            activity.write({'measure_method': 'entregable',
                                            'measure_deliverable_id': deliverable.id})
                    except Exception as exc:  # noqa: BLE001 — la ficha sigue manual; se avisa
                        _logger.warning('qb_costeo_sgi: %s sigue con medición manual: %s',
                                        activity.display_name, exc)
        return True

    # ------------------------------------------------------------------
    # Cotizaciones importadas → proyecto FT
    # ------------------------------------------------------------------
    @api.model
    def _qb_sgi_ligar_legadas(self):
        """Liga las cotizaciones importadas sin proyecto: por el artículo del
        proyecto, por la lista de ligas a mano y por el código del artículo
        en el nombre del proyecto."""
        Project = self.env['project.project'].sudo().with_context(active_test=False)
        n = 0
        for cot in self.sudo().with_context(active_test=False).search(
                [('legacy_id', '!=', 0), ('project_id', '=', False)]):
            project = Project.browse()
            if cot.legacy_id in LEGACY_PROJECT_LINKS:
                project = Project.browse(LEGACY_PROJECT_LINKS[cot.legacy_id]).filtered('sgi_is_ft')
            if not project and cot.product_id:
                project = cot.product_id.product_tmpl_id.sgi_dev_project_id
                if not project:
                    project = Project.search([('sgi_is_ft', '=', True), ('is_template', '=', False),
                                              ('sgi_dev_product_id', '=', cot.product_id.id)], limit=1)
                if not project and cot.product_id.default_code:
                    project = Project.search([('sgi_is_ft', '=', True), ('is_template', '=', False),
                                              ('sgi_dev_product_name', 'ilike', cot.product_id.default_code)],
                                             limit=1)
            if not project:
                continue
            # qb_sgi_no_fill: la liga no recaptura nada del proyecto (los valores de origen se respetan).
            cot.with_context(qb_sgi_no_fill=True).write({'project_id': project.id})
            cot.message_post(body='Ligada al proyecto de desarrollo %s.' % project.display_name)
            n += 1
        if n:
            _logger.info('qb_costeo_sgi: %d cotizaciones ligadas a su proyecto FT', n)
        return n


class ApprovalRequestCotizacion(models.Model):
    _inherit = 'approval.request'

    qb_cotizacion_id = fields.Many2one('qb.cotizador.cotizacion', string="Cotización", index=True,
                                       ondelete='set null', copy=False)

    def _qb_after_decision(self):
        motivo = self.env.ref('qb_cotizador.motivo_regreso_otro', raise_if_not_found=False)
        for request in self.filtered('qb_cotizacion_id'):
            cot = request.qb_cotizacion_id
            if cot.state != 'por_aprobar':
                continue
            if request.request_status == 'approved':
                cot.with_context(qb_from_approval=True).action_aprobar()
            elif request.request_status in ('refused', 'cancel') and motivo:
                cot.with_context(qb_from_approval=True)._regresar(
                    motivo, "%s en Aprobaciones (%s) por %s." % (
                        'Rechazada' if request.request_status == 'refused' else 'Cancelada', request.name,
                        self.env.user.name))

    def action_approve(self, approver=None):
        res = super().action_approve(approver=approver)
        self._qb_after_decision()
        return res

    def action_refuse(self, approver=None):
        res = super().action_refuse(approver=approver)
        self._qb_after_decision()
        return res

    def action_cancel(self):
        res = super().action_cancel()
        self._qb_after_decision()
        return res
