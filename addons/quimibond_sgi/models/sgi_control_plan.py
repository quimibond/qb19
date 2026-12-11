# -*- coding: utf-8 -*-
import base64

from odoo import models, fields, api
from odoo.exceptions import UserError


class QualityPoint(models.Model):
    _inherit = 'quality.point'

    sgi_control_plan_id = fields.Many2one('sgi.control.plan', string="Plan de control",
                                          ondelete='set null', index=True,
                                          help="Plan de control al que pertenece este punto de control de "
                                               "calidad.")
    # Inversa de la liga de migración: qué formatos controlados sustituye
    # este worksheet (para navegar en ambos sentidos).
    sgi_replaced_document_ids = fields.One2many(
        'documents.document', 'sgi_migration_point_id',
        string="Formatos que sustituye")
    sgi_replaced_document_count = fields.Integer(
        compute='_compute_sgi_replaced_document_count',
        string="# Formatos sustituidos")

    def _compute_sgi_replaced_document_count(self):
        for point in self:
            point.sgi_replaced_document_count = len(point.sgi_replaced_document_ids)

    def action_sgi_open_replaced_documents(self):
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window',
            'name': "Formatos que sustituye",
            'res_model': 'documents.document',
            'view_mode': 'list,form',
            'domain': [('id', 'in', self.sgi_replaced_document_ids.ids)],
        }
    sgi_characteristic = fields.Char(string="Característica",
                                     help="Característica de la Master Spec del cliente.")
    sgi_criticality = fields.Selection([
        ('f', "F - Función"),
        ('r', "R - Regulación"),
        ('s', "S - Seguridad"),
    ], string="Criticidad (F/R/S)",
        help="Esquema de criticidad tipo Continental: F=Función, R=Regulación, S=Seguridad.")
    sgi_in_coa = fields.Boolean(string="Aparece en el Certificado de Calidad",
                                help="Si está marcado, esta característica se imprime en el "
                                     "Certificado de Conformidad (CoA) del lote.")
    sgi_cpk_target = fields.Float(string="Cpk objetivo", digits=(4, 2),
                                  help="Cpk objetivo sugerido: 1.33 para F, 1.67 para R/S.")
    sgi_reaction_plan = fields.Text(string="Plan de reacción")
    sgi_equipment_id = fields.Many2one(
        'maintenance.equipment', string="Equipo de medición",
        domain=[('sgi_is_measuring', '=', True)],
        help="Instrumento con el que se mide esta característica. Su calibración "
             "se verifica al registrar la inspección (IATF 7.1.5.2.1).")

    # 57.213.0: columnas del plan de control AIAG que faltaban. Lo que no se
    # captura sale, en el formato impreso, de lo que el punto ya tiene en Odoo
    # (paso de la ruta, tolerancias, equipo, frecuencia); si no hay nada, queda vacío.
    sgi_cp_operation_no = fields.Char(
        string="Núm. de parte o proceso",
        help="Número de la operación en el diagrama de flujo (AIAG: Part/Process Number). Ordena el plan.")
    sgi_cp_operation = fields.Char(
        string="Nombre del proceso u operación",
        help="Descripción de la operación (AIAG: Process Name/Operation Description). "
             "Vacío: se imprime el paso de la ruta o el tipo de operación del punto.")
    sgi_cp_machine = fields.Char(
        string="Máquina, dispositivo o herramental",
        help="Máquina, dispositivo, plantilla o herramienta de manufactura. "
             "Vacío: se imprime el centro de trabajo del paso.")
    sgi_cp_char_type = fields.Selection([
        ('producto', "Producto"),
        ('proceso', "Proceso"),
    ], string="Característica de producto o proceso", default='producto',
        help="En el formato AIAG la característica va en la columna Producto o en la columna Proceso.")
    sgi_cp_spec = fields.Char(
        string="Especificación y tolerancia",
        help="Especificación de producto o proceso con su tolerancia, como la da el cliente o la ficha. "
             "Vacío: se imprimen la norma y las tolerancias del punto.")
    sgi_cp_technique = fields.Char(
        string="Técnica de evaluación o medición",
        help="Cómo se mide. Vacío: se imprime el equipo de medición o el tipo de prueba.")
    sgi_cp_sample_size = fields.Char(
        string="Tamaño de muestra",
        help="Cuántas piezas o rollos se miden (p. ej. «1 m por rollo»). "
             "Vacío: con frecuencia «Todos» se imprime 100 %, con «Aleatoria» el porcentaje.")
    sgi_cp_frequency = fields.Char(
        string="Frecuencia de muestreo",
        help="Cada cuánto se mide (p. ej. «rollo 1 y luego cada 2 rollos»). "
             "Vacío: se imprime la frecuencia de control del punto.")
    sgi_cp_control_method = fields.Char(
        string="Método de control",
        help="Registro con el que se controla (p. ej. «Libro de Inspección, carta X-R»).")
    sgi_cp_reaction_owner = fields.Char(
        string="Responsable de la reacción",
        help="Puesto que ejecuta el plan de reacción. Vacío: se imprime el responsable del punto.")

    def _sgi_cp_row(self):
        """Renglón del plan de control AIAG: lo capturado y, si falta, lo que el punto ya tiene."""
        self.ensure_one()
        op = self.operation_id
        freq_labels = dict(self._fields['measure_frequency_type']._description_selection(self.env))
        spec = self.sgi_cp_spec or ''
        if not spec and self.test_type == 'measure' and (self.tolerance_min or self.tolerance_max):
            unit = (" %s" % self.norm_unit) if self.norm_unit else ''
            if self.tolerance_min > 0 and not self.tolerance_max:
                # «MIN x» de los libros de Calidad: mínima x, máxima 0 = sin máximo.
                spec = "mín. %s%s" % (self.tolerance_min, unit)
            else:
                spec = "%s%s (%s a %s)" % (self.norm, unit, self.tolerance_min, self.tolerance_max)
        sample = self.sgi_cp_sample_size or ''
        if not sample and self.measure_frequency_type == 'all':
            sample = "100 %"
        elif not sample and self.measure_frequency_type == 'random' and self.measure_frequency_value:
            sample = "%s %%" % self.measure_frequency_value
        freq = self.sgi_cp_frequency or ''
        if not freq and self.measure_frequency_type == 'periodical' and self.measure_frequency_unit:
            units = dict(self._fields['measure_frequency_unit']._description_selection(self.env))
            freq = "Cada %s %s" % (self.measure_frequency_unit_value or 1,
                                   (units.get(self.measure_frequency_unit) or '').lower())
        elif not freq and self.measure_frequency_type:
            freq = freq_labels.get(self.measure_frequency_type) or ''
        characteristic = self.sgi_characteristic or self.title or ''
        return {
            'operation_no': self.sgi_cp_operation_no or '',
            'operation': self.sgi_cp_operation or op.name or ", ".join(self.picking_type_ids.mapped('name')),
            'machine': self.sgi_cp_machine or op.workcenter_id.name or '',
            'product': characteristic if self.sgi_cp_char_type != 'proceso' else '',
            'process': characteristic if self.sgi_cp_char_type == 'proceso' else '',
            'special': (self.sgi_criticality or '').upper(),
            'spec': spec,
            'technique': self.sgi_cp_technique or self.sgi_equipment_id.name or self.test_type_id.name or '',
            'sample': sample,
            'frequency': freq,
            'control_method': self.sgi_cp_control_method or '',
            'reaction': self.sgi_reaction_plan or '',
            'owner': self.sgi_cp_reaction_owner or self.user_id.name or '',
        }


class SgiControlPlan(models.Model):
    """Plan de control (P-C11): puntos de control de calidad por producto y fase, con su AMEF.
    Estados borrador, vigente y obsoleto."""
    _name = 'sgi.control.plan'
    _description = "Plan de control (P-C11)"
    _inherit = ['sgi.base.mixin']
    _order = 'folio desc'
    _sgi_sequence_code = 'sgi.control.plan'
    # D-009 (57.41.0): marcar obsoleto (o sacarlo de obsoleto) es del Jefe
    # MAST y del dueño del proceso de sus AMEF.
    _sgi_decision_states = ('obsoleto',)
    _sgi_decision_label = "Marcar obsoleto un plan de control (o sacarlo de obsoleto)"

    _folio_uniq = models.Constraint(
        'unique(folio)',
        "Ya existe un plan de control con ese folio.",
    )

    name = fields.Char(string="Nombre", required=True, tracking=True)
    partner_id = fields.Many2one('res.partner', string="Cliente",
                                 domain="[('is_company', '=', True)]",
                                 help="Cliente para el que se hace el plan de control.")
    product_tmpl_ids = fields.Many2many('product.template', string="Productos",
                                        help="Productos que cubre el plan.")
    phase = fields.Selection([
        ('prototipo', "Prototipo"),
        ('prelanzamiento', "Prelanzamiento"),
        ('lanzamiento_seguro', "Lanzamiento seguro"),
        ('produccion', "Producción"),
    ], string="Fase", default='produccion', required=True, tracking=True,
        help="Fase del producto: prototipo, prelanzamiento, lanzamiento seguro (AIAG 2024) o producción.")
    revision = fields.Char(string="Revisión", default="00", tracking=True)
    state = fields.Selection([
        ('borrador', "Borrador"),
        ('vigente', "Vigente"),
        ('obsoleto', "Obsoleto"),
    ], string="Estado", default='borrador', required=True, tracking=True,
        help="Borrador mientras se arma; vigente cuando aplica; obsoleto cuando se sustituye.")
    point_ids = fields.One2many('quality.point', 'sgi_control_plan_id',
                                string="Puntos de control")
    point_count = fields.Integer(string="N° de puntos", compute='_compute_point_count')
    fmea_ids = fields.One2many('sgi.fmea', 'control_plan_id', string="AMEF ligados")
    fmea_count = fields.Integer(string="# AMEF", compute='_compute_fmea_count')
    document_id = fields.Many2one('documents.document', string="Especificación del cliente",
                                  help="Especificación del cliente en la que se basa el plan.")
    notes = fields.Text(string="Notas")

    # 57.213.0: encabezado del plan de control AIAG.
    key_contact_id = fields.Many2one(
        'res.users', string="Contacto clave", tracking=True,
        help="Persona de contacto del plan (AIAG: Key Contact/Phone). Se imprime con su teléfono.")
    team_ids = fields.Many2many(
        'res.users', 'sgi_control_plan_team_rel', 'plan_id', 'user_id', string="Equipo multidisciplinario",
        help="Equipo que hizo el plan (AIAG: Core Team).")
    date_origin = fields.Date(string="Fecha de origen", default=fields.Date.context_today,
                              help="Fecha en que se hizo el plan por primera vez.")
    date_revision = fields.Date(string="Fecha de revisión", tracking=True,
                                help="Fecha de la revisión vigente del plan.")
    change_level = fields.Char(
        string="Nivel de cambio de ingeniería",
        help="Último nivel de cambio del número de parte del cliente (AIAG: Latest Change Level).")
    supplier_code = fields.Char(
        string="Código de proveedor", compute='_compute_supplier_code', store=True, readonly=False,
        help="Número de proveedor que el cliente le dio a Quimibond. Sale del cliente "
             "(«Código de proveedor en el cliente»); se puede cambiar aquí.")
    customer_eng_approval = fields.Char(string="Aprobación de ingeniería del cliente",
                                        help="Nombre de quien aprueba en el cliente, si lo pide.")
    customer_eng_date = fields.Date(string="Fecha de aprobación de ingeniería del cliente")
    customer_quality_approval = fields.Char(string="Aprobación de calidad del cliente",
                                            help="Nombre de quien aprueba en el cliente, si lo pide.")
    customer_quality_date = fields.Date(string="Fecha de aprobación de calidad del cliente")
    plant_approval_id = fields.Many2one('res.users', string="Aprobación de planta",
                                        help="Quien aprueba el plan en Quimibond.")
    plant_approval_date = fields.Date(string="Fecha de aprobación de planta")
    other_approval = fields.Char(string="Otra aprobación")
    other_approval_date = fields.Date(string="Fecha de otra aprobación")

    @api.depends('partner_id')
    def _compute_supplier_code(self):
        for plan in self:
            partner = plan.partner_id.commercial_partner_id
            code = partner.sgi_supplier_code if partner and 'sgi_supplier_code' in partner._fields else False
            if code or not plan.supplier_code:
                plan.supplier_code = code or False

    def _sgi_cp_points(self):
        """Puntos en el orden del plan: número de operación, secuencia, id."""
        self.ensure_one()
        return self.point_ids.sorted(lambda p: ((p.sgi_cp_operation_no or '').zfill(10), p.sequence, p.id))

    _SGI_CP_REQUIRED = (
        ('operation', "operación"), ('spec', "especificación"), ('technique', "técnica de medición"),
        ('sample', "tamaño de muestra"), ('frequency', "frecuencia"), ('control_method', "método de control"),
        ('reaction', "plan de reacción"),
    )

    def _sgi_cp_missing(self):
        """{punto: [columnas AIAG vacías]} para lo que ni se capturó ni sale del punto."""
        self.ensure_one()
        out = {}
        for point in self._sgi_cp_points():
            row = point._sgi_cp_row()
            empty = [label for key, label in self._SGI_CP_REQUIRED if not row[key]]
            if empty:
                out[point] = empty
        return out

    def action_sgi_print_aiag(self):
        return self.env.ref('quimibond_sgi.action_report_control_plan').report_action(self)


    @api.depends('point_ids')
    def _compute_point_count(self):
        for plan in self:
            plan.point_count = len(plan.point_ids)

    @api.depends('fmea_ids')
    def _compute_fmea_count(self):
        for plan in self:
            plan.fmea_count = len(plan.fmea_ids)

    def action_view_fmeas(self):
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window',
            'name': "AMEF — %s" % (self.folio or self.name),
            'res_model': 'sgi.fmea',
            'view_mode': 'list,form',
            'domain': [('control_plan_id', '=', self.id)],
            'context': {'default_control_plan_id': self.id},
        }

    def _sgi_decision_processes(self):
        """El plan de control no tiene proceso propio: el de sus AMEF."""
        self.ensure_one()
        return self.sudo().fmea_ids.process_id

    def action_set_vigente(self):
        for plan in self:
            if not plan.point_ids:
                raise UserError(
                    "El plan de control %s no puede pasar a Vigente sin al menos "
                    "un punto de control." % (plan.folio or plan.name))
            plan.state = 'vigente'
        return True

    def action_set_borrador(self):
        self.write({'state': 'borrador'})
        return True

    def action_set_obsoleto(self):
        Cron = self.env['sgi.cron']
        manager_id = Cron._sgi_manager_user_id()
        for plan in self:
            plan.state = 'obsoleto'
            # No se desactivan los quality.point automáticamente (pueden vivir en
            # otro plan): se agenda una revisión al Jefe MAST.
            if plan.point_ids and manager_id:
                Cron._sgi_schedule(
                    plan,
                    "Revisar puntos del plan obsoleto %s" % (plan.folio or plan.name),
                    "El plan de control pasó a obsoleto. Revise si sus %d punto(s) de "
                    "control deben desactivarse o reasignarse a otro plan vigente." % len(plan.point_ids),
                    manager_id)
        return True

    def action_view_points(self):
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window',
            'name': "Puntos de control",
            'res_model': 'quality.point',
            'view_mode': 'list,form',
            'domain': [('sgi_control_plan_id', '=', self.id)],
            'context': {'default_sgi_control_plan_id': self.id},
        }

    def action_open_orphan_points(self):
        """Puntos de calidad reales del piso que no pertenecen a ningún plan.

        En producción la retro-vinculación por nombre de equipo puede no
        encontrar nada (los equipos se renombran): este botón abre los puntos
        sueltos con el plan actual como default para ligarlos en un paso —
        sin un punto ligado no hay CoA ni cadena IATF."""
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window',
            'name': "Puntos sin plan — ligar a %s" % (self.folio or self.name),
            'res_model': 'quality.point',
            'view_mode': 'list,form',
            'domain': [('sgi_control_plan_id', '=', False)],
            'context': {'default_sgi_control_plan_id': self.id},
        }


class StockLot(models.Model):
    _inherit = 'stock.lot'

    def _sgi_coa_checks(self):
        """Devuelve los quality.check del lote ligados a puntos con sgi_in_coa."""
        self.ensure_one()
        return self.env['quality.check'].search([
            ('lot_ids', 'in', self.ids),
            ('point_id.sgi_in_coa', '=', True),
        ])

    def action_sgi_print_coa(self):
        self.ensure_one()
        if not self._sgi_coa_checks():
            raise UserError(
                "El lote %s no tiene inspecciones de calidad ligadas a puntos "
                "marcados para el Certificado de Calidad. Capture los quality.check "
                "correspondientes antes de emitir el CoA." % self.name)
        return self.env.ref('quimibond_sgi.action_report_coa').report_action(self)

    def _sgi_delivery_pickings(self):
        """Entregas (salidas) en las que participó este lote."""
        self.ensure_one()
        move_lines = self.env['stock.move.line'].search([
            ('lot_id', '=', self.id),
            ('picking_id.picking_type_id.code', '=', 'outgoing'),
        ])
        return move_lines.mapped('picking_id')

    def action_sgi_publish_coa(self):
        """Publica el CoA en el portal del cliente: adjunta el PDF a la(s)
        entrega(s) del lote (message_post), sin automatismo (botón explícito)."""
        self.ensure_one()
        if not self._sgi_coa_checks():
            raise UserError(
                "El lote %s no tiene inspecciones para el Certificado de Calidad." % self.name)
        pickings = self._sgi_delivery_pickings()
        if not pickings:
            raise UserError(
                "El lote %s no está en ninguna entrega; no hay dónde publicar el CoA." % self.name)
        report = self.env.ref('quimibond_sgi.action_report_coa')
        pdf_content, _ = self.env['ir.actions.report']._render_qweb_pdf(
            report.report_name, self.ids)
        for picking in pickings:
            attachment = self.env['ir.attachment'].create({
                'name': "CoA-%s.pdf" % self.name,
                'type': 'binary',
                'datas': base64.b64encode(pdf_content),
                'res_model': 'stock.picking',
                'res_id': picking.id,
                'mimetype': 'application/pdf',
            })
            picking.message_post(
                body="Certificado de Calidad (CoA) del lote %s publicado para el "
                     "cliente." % self.name,
                attachment_ids=[attachment.id])
        return True
