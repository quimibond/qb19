# -*- coding: utf-8 -*-
"""57.204.0 (Jose, 2026-12-09: «quiero que se empiece a hacer automático»): el PPAP se llena solo
con lo que ya está en Odoo y emite su PSW y su paquete.

- **Llenado** (al crear el PPAP y con «Actualizar desde Odoo»): cada elemento AIAG busca su evidencia
  en Odoo y la deja ligada (``source_ref``) con una nota que dice de dónde sale (``source_note``). Solo
  un elemento **Pendiente** cambia de estado, y solo a **Listo** cuando la evidencia está en su estado
  final (vigente, emitida, cerrada, enviada); nunca se rebaja un estado que alguien puso a mano.
  Lo que Odoo no tiene (laboratorio, muestra maestra, ayudas de verificación, CSR) queda Pendiente con
  la nota de qué falta.
- **Datos del PSW** (si están vacíos): número de parte y PO del cliente del catálogo de partes
  (``qb.customer.part`` confirmado, si está instalado Ventas); peso del producto (``weight`` de Odoo);
  revisión del desarrollo o de la ficha de acabado.
- **Emitir PSW**: exige que los elementos a presentar (S) estén Listos, Aprobados o N/A, guarda quién
  firma y el PDF, y deja Listo el elemento 18.
- **Paquete PPAP**: PSW, índice de los 18 elementos con su evidencia, ruta, resultados dimensionales y
  de material, Cpk del pilotaje y MSA; «Generar paquete» además adjunta los PDF de cada evidencia
  (AMEF, diagrama de flujo, certificados, pilotaje, especificaciones).
- **Creación sola**: al pasar un desarrollo a **Liberado**, si el cliente tiene «Exige PPAP» se crea el
  PPAP (motivo Nuevo producto, nivel del cliente) ya llenado. Los PPAP de cambio de ingeniería ya los
  crea el ECO (``quimibond_sgi_plm``).
"""
import base64

from dateutil.relativedelta import relativedelta
from markupsafe import Markup

from odoo import api, fields, models
from odoo.exceptions import UserError

from .sgi_capability import capacidad

# Claves del catálogo de características (ficha técnica) que cuentan como resultados dimensionales
# (elemento 9); las demás características medidas van a material y desempeño (elemento 10). Se cambia
# con el parámetro del sistema ``quimibond_sgi.ppap_codigos_dimensionales`` (claves separadas por coma).
PARAM_DIMENSIONAL = 'quimibond_sgi.ppap_codigos_dimensionales'
DEFAULT_DIMENSIONAL = 'masa,ancho,espesor,densidad_mallas,densidad_columnas,hilos_pulgada,rendimiento'

LEVELS = [('1', "Nivel 1"), ('2', "Nivel 2"), ('3', "Nivel 3"), ('4', "Nivel 4"), ('5', "Nivel 5")]

# Elementos que Odoo no tiene dónde guardar: queda la nota de qué falta.
MANUAL_NOTES = {
    12: "Odoo no guarda el alcance del laboratorio: adjunte su acreditación o la lista de métodos y equipos.",
    13: "Solo aplica si la parte tiene requisitos de apariencia (color, textura) en el registro de diseño; "
        "si no, márquelo N/A.",
    15: "Se retiene en planta: anote dónde está la muestra maestra y quién la aprobó.",
    16: "Solo si el cliente usa ayudas de verificación propias; si no, márquelo N/A.",
    17: "Adjunte en «Anexos» lo que el cliente pide además del AIAG (hoja de empaque F-P-C14-02, MSDS, "
        "certificado del sistema de calidad, según el cliente).",
    18: "Se emite con «Emitir PSW» cuando los elementos a presentar estén listos.",
}


# Motivo del expediente → casilla de «Reason for submission» del PSW (AIAG 4a ed.).
PROD_MONTHS = 6       # ventana de mediciones de producción para una revalidación (parámetro PARAM_PROD_MONTHS)
PARAM_PROD_MONTHS = 'quimibond_sgi.ppap_meses_produccion'
SPC_MIN_N = 25        # mínimo de mediciones para reportar Cpk de producción
SPC_MIN_CPK = 1.33    # Cpk mínimo de los estudios iniciales (AIAG PPAP 4a ed.)

AIAG_REASON = {
    'nuevo_producto': "Initial submission",
    'cambio_ingenieria': "Engineering Change(s)",
    'cambio_proceso': "Change in Part Processing",
    'recertificacion': "Other - annual revalidation",
    'solicitud_cliente': "Other - customer request",
}
AIAG_REASONS = [
    "Initial submission", "Change to Optional Construction or Material", "Engineering Change(s)",
    "Sub-Supplier or Material Source Change", "Tooling: Transfer, Replacement, Refurbishment, or additional",
    "Change in Part Processing", "Correction of Discrepancy", "Parts produced at Additional Location",
    "Tooling Inactive > than 1 year", "Other",
]


def _fmt_date(value):
    return value.strftime('%d/%m/%Y') if value else ''


class SgiPpapAuto(models.Model):
    _inherit = 'sgi.ppap'

    project_id = fields.Many2one(
        'project.project', string="Desarrollo", index=True, ondelete='set null', tracking=True,
        domain="[('sgi_is_ft', '=', True)]",
        help="Proyecto de desarrollo (FT-…) del producto. Si está vacío, «Actualizar desde Odoo» lo busca por "
             "el artículo del desarrollo.")
    customer_part_number = fields.Char(
        string="Número de parte del cliente",
        help="Sale del catálogo de partes del cliente (Ventas → Partes del cliente, confirmada) si está vacío.")
    customer_po = fields.Char(string="PO del cliente",
                              help="Sale del catálogo de partes del cliente si está vacío.")
    design_revision = fields.Char(
        string="Revisión del registro de diseño",
        help="Revisión del desarrollo o, sin desarrollo, de la ficha de acabado. Se llena si está vacía.")
    part_weight = fields.Float(
        string="Peso (kg por unidad)", digits=(16, 4),
        help="Peso del producto en Odoo (kg por unidad de venta). Se llena si está vacío.")
    safety_regulatory = fields.Boolean(string="Requisito de seguridad o regulatorio",
                                       help="La parte tiene requisitos de seguridad o regulatorios del cliente.")
    imds = fields.Selection([('si', "Sí"), ('no', "No"), ('na', "No aplica")],
                            string="Sustancias reportadas (IMDS)",
                            help="Si se reportó la composición del material (IMDS u otro formato del cliente).")
    imds_number = fields.Char(string="Número de IMDS")
    psw_explanation = fields.Text(string="Explicación / comentarios del PSW",
                                  help="Obligatorio si algún resultado no cumple el registro de diseño.")
    psw_signed_by_id = fields.Many2one('res.users', string="Firmó el PSW", readonly=True, copy=False)
    psw_signed_title = fields.Char(string="Puesto de quien firma", readonly=True, copy=False)
    psw_date = fields.Date(string="Fecha del PSW", readonly=True, copy=False)
    psw_attachment_id = fields.Many2one('ir.attachment', string="PSW emitido", readonly=True, copy=False)
    # 57.206.0: campos del formato de PSW de Calidad (F-P-C14-06, AIAG 4a ed. con encabezado Quimibond).
    psw_supplier_code = fields.Char(
        string="Código de proveedor", help="El código que el cliente le dio a Quimibond. Sale del cliente si "
                                           "está vacío.")
    psw_drawing_number = fields.Char(string="Número de dibujo / ficha",
                                     help="«Shown on Drawing Number» del PSW: la ficha técnica o el dibujo del "
                                          "cliente (p. ej. FT 232/2019).")
    psw_customer_contact = fields.Char(string="Contacto de compras del cliente")
    psw_application = fields.Char(string="Aplicación", help="Vehículo o uso de la parte, si el cliente lo da.")
    psw_production_rate = fields.Char(
        string="Tasa de producción", help="«Production rate» de la declaración del PSW, calculada con el proceso "
                                          "cuello de botella (la escribe Calidad).")
    psw_process = fields.Char(string="Proceso (Mold / Cavity / Production Process)", default="Production process")
    sgi_process_confidential = fields.Boolean(
        string="Proceso confidencial", default=True,
        help="Como en los PPAP que hoy manda Calidad: el diagrama de flujo, el AMEF de proceso y el plan de control "
             "no se mandan completos; el paquete trae su resumen y la nota de confidencialidad.")
    sgi_filled_at = fields.Datetime(string="Actualizado desde Odoo el", readonly=True, copy=False)
    sgi_pending_submit_count = fields.Integer(
        string="Por presentar pendientes", compute='_compute_sgi_pending_submit_count',
        help="Elementos a presentar (S) que siguen pendientes.")

    @api.depends('element_ids.state', 'element_ids.submission')
    def _compute_sgi_pending_submit_count(self):
        for ppap in self:
            ppap.sgi_pending_submit_count = len(ppap.element_ids.filtered(
                lambda e: e.state == 'pendiente' and e.submission == 'submit'))

    @api.model_create_multi
    def create(self, vals_list):
        ppaps = super().create(vals_list)
        if not self.env.context.get('sgi_ppap_no_fill'):
            ppaps._sgi_fill_from_odoo()
        return ppaps

    # ------------------------------------------------------------------
    # Llenado desde Odoo
    # ------------------------------------------------------------------
    def action_sgi_fill(self):
        if self.filtered(lambda p: p.state != 'preparacion'):
            raise UserError("Solo un PPAP en preparación se actualiza desde Odoo.")
        self._sgi_fill_from_odoo(post=True)
        return True

    def _sgi_variants(self):
        self.ensure_one()
        return self.product_tmpl_id.with_context(active_test=False).product_variant_ids

    def _sgi_find_project(self):
        """El desarrollo del producto: el de la tarea ligada o el más reciente cuyo artículo es una
        variante del producto (prefiere el del mismo cliente)."""
        self.ensure_one()
        task_project = self.sgi_dyd_task_id.project_id
        if task_project and task_project.sgi_is_ft:
            return task_project
        variants = self._sgi_variants()
        if not variants:
            return self.env['project.project']
        Project = self.env['project.project'].with_context(active_test=False)
        domain = [('sgi_is_ft', '=', True), '|', ('sgi_dev_product_id', 'in', variants.ids),
                  ('sgi_dev_product_proceso_id', 'in', variants.ids)]
        projects = Project.search(domain, order='id desc')
        customer = self.partner_id.commercial_partner_id
        same = projects.filtered(lambda p: p.partner_id.commercial_partner_id == customer)
        return (same or projects)[:1]

    def _sgi_find_finish_sheet(self):
        self.ensure_one()
        variants = self._sgi_variants()
        Sheet = self.env['ficha.tecnica.acabado'].with_context(active_test=False)
        sheet = Sheet.search([('product_acabado_id', 'in', variants.ids)], order='id desc', limit=1) \
            if variants else Sheet
        codes = [c for c in variants.mapped('default_code') if c]
        if not sheet and codes:
            sheet = Sheet.search([('articulo', 'in', codes)], order='id desc', limit=1)
        return sheet

    def _sgi_find_customer_part(self):
        """Parte del cliente confirmada para este producto (catálogo de Ventas, si está instalado)."""
        self.ensure_one()
        if 'qb.customer.part' not in self.env:
            return None
        variants = self._sgi_variants()
        if not variants:
            return None
        return self.env['qb.customer.part'].sudo().search([
            ('partner_id', '=', self.partner_id.commercial_partner_id.id),
            ('product_id', 'in', variants.ids), ('state', '=', 'confirmado')], order='id desc', limit=1)

    def _sgi_header_vals(self, project):
        """Datos del PSW que faltan, con lo que hay en Odoo."""
        self.ensure_one()
        vals = {}
        if project and not self.project_id:
            vals['project_id'] = project.id
        part = self._sgi_find_customer_part()
        if part:
            if not self.customer_part_number and part.customer_part:
                vals['customer_part_number'] = part.customer_part
            if not self.customer_po and part.customer_po:
                vals['customer_po'] = part.customer_po
        if not self.design_revision:
            if project:
                vals['design_revision'] = "%s rev. %s" % (project.sgi_ft_folio or project.name,
                                                          project.sgi_dev_revision or 0)
            else:
                sheet = self._sgi_find_finish_sheet()
                if sheet:
                    vals['design_revision'] = "Ficha %s rev. %s" % (sheet.articulo or '', sheet.revision or '0')
        if not self.part_weight:
            variant = self._sgi_variants()[:1]
            if variant and variant.weight:
                vals['part_weight'] = variant.weight
        partner = self.partner_id.commercial_partner_id
        if not self.psw_supplier_code and (partner.sgi_supplier_code or self.partner_id.sgi_supplier_code):
            vals['psw_supplier_code'] = self.partner_id.sgi_supplier_code or partner.sgi_supplier_code
        return vals

    def _sgi_fill_from_odoo(self, post=False):
        now = fields.Datetime.now()
        for ppap in self.filtered(lambda p: p.state == 'preparacion'):
            # La evidencia se busca con sudo (fichas, partes del cliente, MSA pueden ser de otras áreas);
            # se escribe como el usuario.
            reader = ppap.sudo()
            project = reader.project_id or reader._sgi_find_project()
            header = reader._sgi_header_vals(project)
            header['sgi_filled_at'] = now
            ppap.write(header)
            # 57.205.0: sin AMEF de proceso, se arma uno en borrador desde Odoo (ruta, plan, NC).
            has_pfmea = ppap.element_ids.filtered(lambda e: e.template_id.sequence == 6 and e.fmea_id)
            if not has_pfmea and not reader._sgi_find_fmea('proceso'):
                self.env['sgi.fmea'].sudo()._sgi_create_from_odoo(reader.product_tmpl_id)
            sources = reader._sgi_ppap_sources(project)
            done = []
            for element in ppap.element_ids.filtered('template_id'):
                seq = element.template_id.sequence
                found = sources.get(seq)
                if not found:
                    continue
                record, state, note = found
                vals = {'source_note': note}
                if record and not element.source_ref:
                    vals['source_ref'] = '%s,%d' % (record._name, record.id)
                if record and record._name == 'sgi.fmea' and not element.fmea_id:
                    vals['fmea_id'] = record.id
                if record and record._name == 'sgi.control.plan' and not element.control_plan_id:
                    vals['control_plan_id'] = record.id
                if state and element.state == 'pendiente':
                    vals['state'] = state
                    done.append("%d. %s" % (seq, element.name))
                element.write(vals)
            if post:
                body = Markup("Actualizado desde Odoo.")
                if done:
                    body += Markup(" Quedaron listos: %s.") % ", ".join(done)
                ppap.message_post(body=body)
        return True

    def _sgi_ppap_sources(self, project):
        """{secuencia AIAG: (registro o None, estado propuesto o False, nota)}. Otros módulos agregan
        (``quimibond_sgi_plm`` liga el ECO al elemento 2)."""
        self.ensure_one()
        sources = {}
        for seq in range(1, 19):
            method = getattr(self, '_sgi_source_%02d' % seq, None)
            found = method(project) if method else None
            if not found and seq in MANUAL_NOTES:
                found = (None, False, MANUAL_NOTES[seq])
            if found:
                sources[seq] = found
        return sources

    # 1. Registros de diseño
    def _sgi_source_01(self, project):
        specs = project.sgi_dev_customer_spec_ids.filtered(lambda s: s.state == 'vigente') if project else None
        if specs:
            spec = specs.sorted('id')[-1]
            return (spec, 'listo', "Especificaciones del producto vigentes %s (desarrollo %s)." % (
                spec.name, project.sgi_ft_folio or project.name))
        sheet = self._sgi_find_finish_sheet()
        if sheet:
            n = len(sheet.spec_line_ids.filtered('in_customer_spec'))
            if 'estado' not in sheet._fields:
                # 57.210.2: la ficha tiene estado desde quimibond_ficha_tecnica_tela 2.33.0; en una base con una
                # versión anterior no se sabe si está activa y el equipo lo confirma.
                return (sheet, False, "Ficha de acabado %s con %d característica(s) del cliente: esta versión de "
                                      "las fichas no tiene estado; confirme que está vigente y márquelo." % (
                                          sheet.articulo, n))
            if sheet.estado == 'activa' and n:
                return (sheet, 'listo', "Ficha de acabado %s activa con %d característica(s) del cliente." % (
                    sheet.articulo, n))
            return (sheet, False, "Ficha de acabado %s en estado «%s» con %d característica(s) del cliente: "
                                  "debe estar activa y con características." % (
                                      sheet.articulo, dict(sheet._fields['estado'].selection).get(sheet.estado), n))
        return (None, False, "No hay especificaciones del producto ni ficha de acabado del artículo.")

    # 2. Documentos de cambio de ingeniería
    def _sgi_source_02(self, project):
        if self.reason == 'nuevo_producto':
            return (None, 'na', "Producto nuevo: los cambios del desarrollo ya están en el registro de diseño.")
        if self.reason == 'recertificacion':
            return (None, False, "Revalidación: si no hubo cambios desde el último PPAP, márquelo N/A; si hubo, "
                                 "ligue el cambio de ingeniería (ECO).")
        return (None, False, "Ligue el cambio de ingeniería (ECO) que origina el PPAP.")

    # 3. Aprobación de ingeniería del cliente
    def _sgi_source_03(self, project):
        if project and project.sgi_dev_customer_approval_date:
            medium = dict(project._fields['sgi_dev_customer_approval_medium'].selection).get(
                project.sgi_dev_customer_approval_medium) or "sin medio"
            note = "El cliente aprobó el %s por %s" % (_fmt_date(project.sgi_dev_customer_approval_date), medium)
            if project.sgi_dev_customer_approval_contact_id:
                note += " (%s)" % project.sgi_dev_customer_approval_contact_id.name
            if project.sgi_dev_customer_approval_ref:
                note += ", referencia %s" % project.sgi_dev_customer_approval_ref
            return (project, 'listo', note + " — desarrollo %s." % (project.sgi_ft_folio or project.name))
        if project:
            return (project, False, "El desarrollo %s no tiene registrada la aprobación del cliente." % (
                project.sgi_ft_folio or project.name))
        if self.reason == 'recertificacion':
            return (None, False, "Revalidación sin desarrollo ligado: la aprobación de ingeniería del cliente "
                                 "aplica a partes nuevas o con cambio de diseño; si no aplica, márquelo N/A.")
        return (None, False, "Sin desarrollo ligado: registre la aprobación de ingeniería del cliente.")

    def _sgi_find_fmea(self, fmea_type):
        Fmea = self.env['sgi.fmea']
        fmeas = Fmea.search([('product_tmpl_id', '=', self.product_tmpl_id.id), ('fmea_type', '=', fmea_type),
                             ('state', '!=', 'obsoleto')], order='id desc')
        if not fmeas:
            # 57.206.0: el AMEF de familia (p. ej. «tela 100 % poliéster») llega por el plan de control del
            # producto, como el de diseño DFMEA-HW-01 y el de proceso AMEFP-01 que hoy usa Calidad.
            plan = self.product_tmpl_id.sgi_control_plan_id
            fmeas = plan.fmea_ids.filtered(lambda f: f.fmea_type == fmea_type and f.state != 'obsoleto')
        return fmeas.sorted(lambda f: (f.state == 'vigente', f.id), reverse=True)[:1]

    def _sgi_fmea_found(self, fmea_type, label):
        fmea = self._sgi_find_fmea(fmea_type)
        if not fmea:
            return (None, False, "No hay %s del producto en el SGI." % label)
        if fmea.state == 'vigente':
            return (fmea, 'listo', "%s %s vigente, NPR máximo %d." % (label, fmea.display_name, fmea.max_npr))
        unrated = fmea.sgi_unrated_count
        return (fmea, False, "%s %s en borrador%s: márquelo vigente." % (
            label, fmea.display_name,
            ", %d modo(s) de falla sin calificar S/O/D" % unrated if unrated else ""))

    # 4. AMEF de diseño
    def _sgi_source_04(self, project):
        return self._sgi_fmea_found('diseno', "AMEF de diseño")

    def _sgi_route_bom(self):
        """La lista de materiales del producto con operaciones (la ruta)."""
        self.ensure_one()
        Bom = self.env['mrp.bom']
        for variant in self._sgi_variants():
            bom = Bom._bom_find(variant).get(variant)
            if bom:
                return bom
        return Bom

    # 5. Diagrama de flujo del proceso
    def _sgi_source_05(self, project):
        if project and project.sgi_dev_route_count:
            return (project, 'listo', "Diagrama de flujo del desarrollo %s: %d operación(es) de la ruta." % (
                project.sgi_ft_folio or project.name, project.sgi_dev_route_count))
        bom = self._sgi_route_bom()
        variants = self._sgi_variants()
        route, sin_ops = self.env['sgi.fmea']._sgi_bom_route(variants[:1]) if variants else ([], bom)
        if not bom:
            return (None, False, "El producto no tiene lista de materiales con ruta.")
        if not route:
            return (bom, False, "La lista de materiales %s no tiene operaciones: capture la ruta." % bom.display_name)
        pasos = {}
        for product, _op in route:
            pasos[product] = pasos.get(product, 0) + 1
        detalle = ", ".join("%s (%d)" % (p.default_code or p.display_name, n) for p, n in pasos.items())
        if sin_ops:
            return (bom, False, "Ruta incompleta: %d operación(es) en %s; sin operaciones: %s. Capture la ruta que falta." % (
                len(route), detalle, ", ".join(b.display_name for b in sin_ops)))
        return (bom, 'listo', "Ruta de la materia prima al terminado: %d operación(es) en %s." % (len(route), detalle))

    # 17. Requisitos específicos del cliente
    def _sgi_source_17(self, project):
        """57.206.0: lo que el cliente pide además del AIAG va como anexos del elemento (hoja de empaque,
        MSDS, certificado ISO). Listo cuando hay anexos; la nota recuerda lo que pide el cliente."""
        partner = self.partner_id
        pide = (partner.sgi_ppap_csr or partner.commercial_partner_id.sgi_ppap_csr or '').strip()
        element = self.element_ids.filtered(lambda e: e.template_id.sequence == 17)[:1]
        anexos = element.attachment_ids
        if anexos:
            return (None, 'listo', "Anexos: %s.%s" % (", ".join(anexos.mapped('name')),
                                                       (" El cliente pide: %s" % pide) if pide else ""))
        if pide:
            return (None, False, "El cliente pide: %s. Adjúntelo en «Anexos»." % pide)
        return None

    # 6. AMEF de proceso
    def _sgi_source_06(self, project):
        return self._sgi_fmea_found('proceso', "AMEF de proceso")

    # 7. Plan de control
    def _sgi_source_07(self, project):
        plan = self.product_tmpl_id.sgi_control_plan_id
        if not plan:
            return (None, False, "El producto no tiene plan de control.")
        # 57.213.0: avisa qué columnas del formato AIAG quedan vacías (no detiene el elemento).
        missing = plan._sgi_cp_missing()
        aiag = (" Columnas AIAG vacías en %d de %d punto(s): %s." % (
            len(missing), len(plan.point_ids),
            ", ".join(sorted({label for labels in missing.values() for label in labels})))) if missing else ""
        if plan.state == 'vigente':
            return (plan, 'listo', "Plan de control %s vigente, %d punto(s) de control.%s" % (
                plan.display_name, len(plan.point_ids), aiag))
        return (plan, False, "Plan de control %s en estado «%s»: márquelo vigente.%s" % (
            plan.display_name, dict(plan._fields['state'].selection).get(plan.state), aiag))

    # 8. MSA
    def _sgi_source_08(self, project):
        plan = self.product_tmpl_id.sgi_control_plan_id
        equipment = plan.point_ids.sgi_equipment_id
        if not equipment:
            return (None, False, "El plan de control no liga equipos de medición: sin equipos no hay MSA que jalar.")
        Study = self.env['sgi.msa.study']
        studies = Study
        missing = []
        for eq in equipment:
            last = Study.search([('equipment_id', '=', eq.id)], order='date desc, id desc', limit=1)
            if last:
                studies |= last
            if not last or last.verdict != 'aceptable':
                missing.append(eq.name)
        if not missing:
            return (studies[:1], 'listo', "%d equipo(s) del plan de control con MSA aceptable." % len(equipment))
        return (studies[:1] or None, False, "Sin MSA aceptable: %s." % ", ".join(missing))

    def _sgi_dimensional_codes(self):
        raw = self.env['ir.config_parameter'].sudo().get_param(PARAM_DIMENSIONAL, DEFAULT_DIMENSIONAL)
        return {c.strip() for c in (raw or '').split(',') if c.strip()}

    def _sgi_result_lines(self, project, dimensional):
        """Renglones de la tabla del desarrollo con resultado de la corrida, dimensionales o no."""
        if not project:
            return self.env['sgi.dev.characteristic']
        codes = self._sgi_dimensional_codes()
        lines = project.sgi_dev_line_ids.filtered(lambda l: l.run_result or (l.run_text or '').strip())
        return lines.filtered(lambda l: (l.caracteristica_code in codes) == dimensional)

    def _sgi_results_found(self, project, dimensional, label):
        lines = self._sgi_result_lines(project, dimensional)
        if not project:
            return (None, False, "Sin desarrollo ligado: no hay resultados de %s que jalar." % label)
        if not lines:
            return (project, False, "El desarrollo %s no tiene resultados de %s capturados en la corrida." % (
                project.sgi_ft_folio or project.name, label))
        bad = lines.filtered(lambda l: l.run_result == 'no_conforme')
        if bad:
            return (project, False, "%d de %d resultado(s) de %s no conformes: %s." % (
                len(bad), len(lines), label, ", ".join(bad.mapped('name'))))
        return (project, 'listo', "%d resultado(s) de %s de la corrida del desarrollo %s dentro de la "
                                  "especificación del cliente." % (len(lines), label,
                                                                   project.sgi_ft_folio or project.name))

    # 9. Resultados dimensionales
    def _sgi_source_09(self, project):
        return self._sgi_prod_fallback(self._sgi_results_found(project, True, "dimensiones"), True, project)

    # 10. Material y desempeño
    def _sgi_source_10(self, project):
        found = self._sgi_prod_fallback(self._sgi_results_found(project, False, "material y desempeño"), False,
                                        project)
        coas = project.sgi_dev_coa_ids.filtered(lambda c: c.state == 'emitido') if project else None
        if coas and found[1]:
            coa = coas.sorted('id')[-1]
            return (coa, found[1], found[2] + " Certificado %s emitido." % coa.name)
        return found

    # 11. Estudios iniciales del proceso
    def _sgi_source_11(self, project):
        pilots = project.sgi_dev_pilot_ids if project else None
        if not pilots:
            # 57.208.0: el dictamen va con Ppk (AIAG PPAP 4a ed., estudios iniciales); se reportan Ppk y Cpk
            # como en el estudio de habilidad de Calidad.
            todas = self._sgi_production_stats()
            stats = [st for st in todas if st['n'] >= SPC_MIN_N and st['ppk'] is not None]
            if stats:
                low = [st for st in stats if st['ppk'] < SPC_MIN_CPK]
                note = "Producción de los últimos %d meses: %s." % (self._sgi_prod_months(), ", ".join(
                    "%s Ppk %.2f, Cpk %s (n=%d)" % (
                        st['name'], st['ppk'], '%.2f' % st['cpk'] if st['cpk'] is not None else '—', st['n'])
                    for st in stats))
                return (None, False if low else 'listo', note + (" Debajo de %.2f: %s." % (
                    SPC_MIN_CPK, ", ".join(st['name'] for st in low)) if low else ""))
            if todas:
                # 57.208.1: hay mediciones pero pocas en la ventana; decirlo, no «no hay».
                return (None, False, "Producción de los últimos %d meses: %s. Menos de %d mediciones: no alcanza "
                                     "para Cpk (amplíe la ventana con el parámetro %s o mida más rollos)." % (
                                         self._sgi_prod_months(), ", ".join(
                                             "%s n=%d" % (st['name'], st['n']) for st in todas),
                                         SPC_MIN_N, PARAM_PROD_MONTHS))
            return (None, False, "Sin pilotaje del desarrollo ni mediciones de producción en Odoo (puntos de "
                                 "control con medida): no hay Cpk que jalar.")
        pilot = pilots.sorted(lambda p: (p.state == 'cerrado', p.id))[-1]
        if pilot.state != 'cerrado' or not pilot.study_ids:
            return (pilot, False, "El pilotaje %s sigue abierto o sin estudio de habilidad." % pilot.name)
        low = pilot.study_ids.filtered(lambda s: s.verdict != 'cumple')
        if low:
            return (pilot, False, "Pilotaje %s: %d característica(s) debajo del Cpk mínimo." % (pilot.name, len(low)))
        return (pilot, 'listo', "Pilotaje %s cerrado: %d característica(s) con Cpk ≥ %.2f." % (
            pilot.name, len(pilot.study_ids), pilot.cpk_min))

    # 57.206.0: en una revalidación los resultados salen de producción, no del desarrollo: las mediciones
    # de los puntos de control (quality.check con medida) de los lotes del producto.
    @api.model
    def _sgi_prod_months(self):
        """57.208.1: meses de producción que lee una revalidación (parámetro, 6 si no hay o no es número)."""
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_PROD_MONTHS, str(PROD_MONTHS))
        try:
            return max(1, int(valor))
        except (TypeError, ValueError):
            return PROD_MONTHS

    def _sgi_production_stats(self):
        """[{name, unit, dimensional, n, mean, sd, sd_within, min, max, lsl, usl, fails, pp, ppk, cp, cpk,
        lots}] por punto de control con medida, de los últimos meses (``_sgi_prod_months``) por fecha de control
        (sin ella, de alta).
        57.208.0: como el estudio de habilidad de Calidad (``sgi_capability``): Pp/Ppk con la desviación
        total y Cp/Cpk con la desviación dentro (rango móvil ÷ d2, en el orden en que se midió).
        Sin mediciones, lista vacía."""
        self.ensure_one()
        variants = self._sgi_variants()
        if not variants:
            return []
        since = fields.Datetime.now() - relativedelta(months=self._sgi_prod_months())
        checks = self.env['quality.check'].search([
            ('product_id', 'in', variants.ids), ('test_type', '=', 'measure'),
            ('quality_state', 'in', ('pass', 'fail')), ('control_date', '>=', since)],
            order='control_date, create_date, id')
        words = [w.strip().lower() for w in self.env['ir.config_parameter'].sudo().get_param(
            'quimibond_sgi.ppap_palabras_dimensionales',
            'masa,peso,gramaje,ancho,espesor,densidad,hilos,rendimiento').split(',') if w.strip()]
        out = []
        for point in checks.point_id:
            mine = checks.filtered(lambda c: c.point_id == point)
            values = mine.mapped('measure')
            lsl, usl = point.tolerance_min, point.tolerance_max
            cap = capacidad(values, lsl or None, usl or None)
            name = point.sgi_characteristic or point.title or point.name
            out.append({'name': name, 'unit': point.norm_unit or '',
                        'dimensional': any(w in (name or '').lower() for w in words),
                        'n': cap['n'], 'mean': cap['media'], 'sd': cap['sd'] or 0.0,
                        'sd_within': cap['sd_dentro'] or 0.0, 'min': min(values), 'max': max(values),
                        'lsl': lsl, 'usl': usl, 'fails': len(mine.filtered(lambda c: c.quality_state == 'fail')),
                        'pp': cap['pp'], 'ppk': cap['ppk'], 'cp': cap['cp'], 'cpk': cap['cpk'],
                        'lots': ", ".join(mine.lot_ids.mapped('name')[:10])})
        return out

    @api.model
    def _sgi_quality_precision(self):
        """57.208.0: las mediciones de Calidad con 4 decimales. «Quality Tests» viene con 2 y redondeaba el
        espesor (0.3975 mm → 0.40) y el estudio de habilidad salía mal. Solo sube, nunca baja."""
        prec = self.env.ref('quality.decimal_quality', raise_if_not_found=False)
        if prec and prec.digits < 4:
            prec.sudo().digits = 4

    def _sgi_dev_no_conforme(self, project, dimensional):
        """¿La corrida del desarrollo tiene resultados no conformes que producción no debe tapar?"""
        return bool(self.reason != 'recertificacion' and self._sgi_result_lines(project, dimensional).filtered(
            lambda l: l.run_result == 'no_conforme'))

    def _sgi_prod_fallback(self, found, dimensional, project=None):
        """Si el desarrollo no da resultados, los de producción (mediciones de los puntos de control)."""
        if found and found[1]:
            return found
        # 57.214.0: un resultado no conforme de la corrida del desarrollo no se tapa con las mediciones de
        # producción (salía «Listo» con la nota de producción). Solo la revalidación se dictamina con producción.
        if self._sgi_dev_no_conforme(project, dimensional):
            return found
        stats = [st for st in self._sgi_production_stats() if st['dimensional'] == dimensional]
        if not stats:
            return found
        fails = sum(st['fails'] for st in stats)
        note = "Producción de los últimos %d meses: %s." % (self._sgi_prod_months(), ", ".join(
            "%s %d mediciones" % (st['name'], st['n']) for st in stats))
        if fails:
            return (None, False, note + " %d medición(es) fuera de tolerancia: explíquelas en el PSW." % fails)
        return (None, 'listo', note + " Todas dentro de tolerancia.")

    # 14. Muestras de producto
    def _sgi_source_14(self, project):
        ships = project.sgi_dev_shipment_ids.filtered(lambda s: s.state in ('enviada', 'respondida')) \
            if project else None
        if not ships:
            return (None, False, "No hay muestra enviada al cliente registrada en el desarrollo.")
        ship = ships.sorted(lambda s: (s.date_shipped or fields.Date.today(), s.id))[-1]
        return (ship, 'listo', "Muestra enviada el %s: %d rollo(s), %.2f m." % (
            _fmt_date(ship.date_shipped), ship.roll_count, ship.total_m))

    # ------------------------------------------------------------------
    # PSW y paquete
    # ------------------------------------------------------------------
    def _sgi_psw_results(self):
        """Resultados para el PSW: {clave: (aplica, cumple)} por tipo de resultado, de sus elementos."""
        self.ensure_one()
        by_seq = {e.template_id.sequence: e for e in self.element_ids if e.template_id}

        def res(seq):
            el = by_seq.get(seq)
            if not el or el.state == 'na':
                return (False, False)
            return (True, el.state in ('listo', 'aprobado'))
        return {'dimensional': res(9), 'material': res(10), 'appearance': res(13), 'statistical': res(11)}

    def _sgi_package_data(self):
        """Lo que imprime el paquete además del índice: ruta, resultados, Cpk y MSA. Con sudo: el
        reporte lo imprime quien ve el PPAP aunque no vea las fichas o el MSA."""
        self.ensure_one()
        return self.sudo()._sgi_package_data_read()

    def _sgi_package_data_read(self):
        self.ensure_one()
        project = self.project_id
        route = []
        if project and project.sgi_dev_route_count:
            route = [(p.default_code or p.display_name, op.name, op.workcenter_id.name or '')
                     for p, op in project._sgi_dev_route_operations()]
        else:
            variants = self._sgi_variants()
            steps = self.env['sgi.fmea']._sgi_bom_route(variants[:1])[0] if variants else []
            route = [(p.default_code or p.display_name, op.name, op.workcenter_id.name or '') for p, op in steps]
        pilot = project.sgi_dev_pilot_ids.sorted(lambda p: (p.state == 'cerrado', p.id))[-1:] if project \
            else self.env['sgi.dev.pilot']
        plan = self.product_tmpl_id.sgi_control_plan_id
        msa = self.env['sgi.msa.study'].search([('equipment_id', 'in', plan.point_ids.sgi_equipment_id.ids)],
                                               order='equipment_id, date desc') if plan else []
        result_labels = dict(self.env['sgi.dev.characteristic']._fields['run_result'].selection)
        sub_labels = dict(self.env['sgi.ppap.element']._fields['submission'].selection)
        state_labels = dict(self.env['sgi.ppap.element']._fields['state'].selection)
        return {
            'route': route,
            'dimensional': self._sgi_result_lines(project, True),
            'material': self._sgi_result_lines(project, False),
            'pilot': pilot,
            'production': self._sgi_production_stats() if not pilot else [],
            'samples': self.sample_ids if 'sample_ids' in self._fields else [],
            'msa': msa,
            'result_labels': result_labels,
            'sub_labels': sub_labels,
            'state_labels': state_labels,
            'psw_results': self._sgi_psw_results(),
            'meets': self._sgi_psw_meets(),
            'level_label': dict(self._fields['level'].selection).get(self.level),
            'reason_label': dict(self._fields['reason'].selection).get(self.reason),
            'aiag_reason': AIAG_REASON.get(self.reason),
            'aiag_reasons': AIAG_REASONS,
            'form': self._sgi_psw_form(),
            'signer': self.psw_signed_by_id,
            'confidential': self._sgi_confidential_summary() if self.sgi_process_confidential else {},
        }

    def _sgi_psw_form(self):
        """Clave, revisión y fecha del formato de PSW de Calidad (parámetros del sistema, editables)."""
        get = self.env['ir.config_parameter'].sudo().get_param
        return {'clave': get('quimibond_sgi.ppap_psw_clave', 'F-P-C14-06'),
                'fecha': get('quimibond_sgi.ppap_psw_fecha', 'Dic 2026'),
                'area': get('quimibond_sgi.ppap_psw_area', 'Calidad'),
                'rev': get('quimibond_sgi.ppap_psw_rev', '00')}

    def _sgi_confidential_summary(self):
        """Resumen de los elementos 5, 6 y 7 cuando el proceso es confidencial (no se manda el documento)."""
        out = {}
        for seq in (5, 6, 7):
            el = self.element_ids.filtered(lambda e: e.template_id.sequence == seq)[:1]
            if el and el.source_ref:
                out[seq] = el.source_ref.display_name
        return out

    def _sgi_psw_meets(self):
        self.ensure_one()
        return all(ok for applies, ok in self._sgi_psw_results().values() if applies)

    def action_sgi_issue_psw(self):
        report = self.env.ref('quimibond_sgi.action_report_sgi_ppap_psw')
        for ppap in self:
            if ppap.state != 'preparacion':
                raise UserError("El PSW se emite con el PPAP en preparación.")
            pending = ppap.element_ids.filtered(
                lambda e: e.submission == 'submit' and e.state == 'pendiente' and not e.template_id.is_psw)
            if pending:
                raise UserError("No se puede emitir el PSW de %s: faltan elementos a presentar:\n%s" % (
                    ppap.folio, "\n".join("· %d. %s" % (e.sequence, e.name) for e in pending)))
            if not ppap._sgi_psw_meets() and not (ppap.psw_explanation or '').strip():
                raise UserError("Algún resultado no cumple el registro de diseño: escriba la explicación del PSW.")
            employee = self.env.user.employee_id
            ppap.write({'psw_signed_by_id': self.env.uid, 'psw_date': fields.Date.context_today(ppap),
                        'psw_signed_title': employee.job_id.name or employee.job_title or ''})
            pdf, _kind = self.env['ir.actions.report'].sudo()._render_qweb_pdf(report.report_name, res_ids=ppap.ids)
            att = self.env['ir.attachment'].create({
                'name': "PSW %s.pdf" % ppap.folio, 'type': 'binary', 'datas': base64.b64encode(pdf),
                'res_model': 'sgi.ppap', 'res_id': ppap.id, 'mimetype': 'application/pdf'})
            ppap.psw_attachment_id = att
            psw = ppap.element_ids.filtered(lambda e: e.template_id.is_psw)
            psw.write({'state': 'listo', 'source_note': "PSW emitido el %s por %s." % (
                _fmt_date(ppap.psw_date), self.env.user.name)})
            ppap.message_post(body="PSW emitido.", attachment_ids=att.ids)
        return True

    def _sgi_evidence_pdfs(self):
        """[(nombre, pdf)] de la evidencia ligada que tiene PDF: el emitido o su reporte (con sudo)."""
        self.ensure_one()
        Report = self.env['ir.actions.report'].sudo()
        reports = {
            'sgi.fmea': 'quimibond_sgi.report_fmea_document',
            'project.project': 'quimibond_sgi.report_dev_flow_document',
            'sgi.dev.coa': 'quimibond_sgi.report_dev_coa_document',
            'sgi.control.plan': 'quimibond_sgi.report_control_plan_document',  # 57.213.0
        }
        out, seen = [], set()
        for element in self.sudo().element_ids.sorted('sequence'):
            for anexo in element.attachment_ids.filtered(lambda a: a.mimetype == 'application/pdf' and a.datas):
                out.append(("%02d %s - %s" % (element.sequence, element.name, anexo.name), base64.b64decode(anexo.datas)))
            rec = element.source_ref
            if self.sgi_process_confidential and element.template_id.sequence in (5, 6, 7):
                continue
            if not rec or (rec._name, rec.id) in seen:
                continue
            seen.add((rec._name, rec.id))
            att = rec.attachment_id if 'attachment_id' in rec._fields else None
            name = "%02d %s - %s.pdf" % (element.sequence, element.name, rec.display_name)
            if att:
                out.append((name, base64.b64decode(att.datas)))
            elif rec._name in reports:
                pdf, _kind = Report._render_qweb_pdf(reports[rec._name], res_ids=rec.ids)
                out.append((name, pdf))
        return out

    def action_sgi_build_package(self):
        """Adjunta al PPAP el paquete (PSW + índice + resultados) y el PDF de cada evidencia."""
        self.ensure_one()
        Report = self.env['ir.actions.report'].sudo()
        pdf, _kind = Report._render_qweb_pdf('quimibond_sgi.report_sgi_ppap_package_document', res_ids=self.ids)
        files = [("Paquete PPAP %s.pdf" % self.folio, pdf)] + self._sgi_evidence_pdfs()
        atts = self.env['ir.attachment'].create([{
            'name': name.replace('/', '-'), 'type': 'binary', 'datas': base64.b64encode(data),
            'res_model': 'sgi.ppap', 'res_id': self.id, 'mimetype': 'application/pdf'} for name, data in files])
        self.message_post(body="Paquete PPAP generado: %d archivo(s)." % len(atts), attachment_ids=atts.ids)
        return True


class SgiPpapElementAuto(models.Model):
    _inherit = 'sgi.ppap.element'

    attachment_ids = fields.Many2many(
        'ir.attachment', 'sgi_ppap_element_attachment_rel', 'element_id', 'attachment_id', string="Anexos",
        help="Archivos que se agregan al paquete en este elemento (p. ej. en el 17: hoja de empaque, MSDS, "
             "certificado ISO). Los PDF se adjuntan tal cual al generar el paquete.")

    @api.model
    def _selection_source_ref(self):
        models_ = [
            ('sgi.dev.customer.spec', "Especificaciones del producto"),
            ('ficha.tecnica.acabado', "Ficha de acabado"),
            ('project.project', "Desarrollo"),
            ('sgi.fmea', "AMEF"),
            ('mrp.bom', "Lista de materiales"),
            ('sgi.control.plan', "Plan de control"),
            ('sgi.msa.study', "Estudio MSA"),
            ('sgi.dev.coa', "Reporte de conformidad"),
            ('sgi.dev.pilot', "Pilotaje"),
            ('sgi.dev.shipment', "Envío de muestra"),
            ('mrp.eco', "Cambio de ingeniería"),
        ]
        return [(m, label) for m, label in models_ if m in self.env]

    source_ref = fields.Reference(
        selection='_selection_source_ref', string="Evidencia en Odoo",
        help="Registro de Odoo que respalda el elemento. Lo llena «Actualizar desde Odoo»; se puede cambiar.")
    source_note = fields.Char(string="De dónde sale",
                              help="Qué encontró Odoo para este elemento y por qué quedó listo o pendiente.")

class ResPartnerPpapLevel(models.Model):
    _inherit = 'res.partner'

    sgi_ppap_level = fields.Selection(
        LEVELS, string="Nivel de PPAP que pide", company_dependent=True,
        help="Nivel AIAG con el que se crean solos los PPAP de este cliente. Vacío: nivel 3.")

    # 57.206.0: lo que va en el PSW y en el elemento 17 del cliente.
    sgi_supplier_code = fields.Char(
        string="Código de proveedor en el cliente", company_dependent=True,
        help="El número de proveedor que el cliente le dio a Quimibond (va en el PSW).")
    sgi_ppap_csr = fields.Text(
        string="Qué pide en el PPAP además del AIAG", company_dependent=True,
        help="Requisitos específicos del cliente para el PPAP, con la fuente (correo o manual del cliente). "
             "Ej.: hoja de empaque F-P-C14-02, MSDS, certificado del sistema de calidad.")

    # 57.207.0: el nivel salió del listado de Calidad y el cliente tiene niveles distintos ahí.
    sgi_ppap_level_to_confirm = fields.Boolean(
        string="Nivel por confirmar", company_dependent=True,
        help="El nivel se tomó del PPAP más reciente del listado F-P-C14-01, pero el listado trae niveles "
             "distintos para este cliente: confírmelo con el cliente y desmarque.")

    _SGI_AUTOMOTIVE_FIELDS = ('sgi_requires_ppap', 'sgi_requires_contingency', 'sgi_ppap_level',
                              'sgi_supplier_code', 'sgi_ppap_csr', 'sgi_ppap_level_to_confirm')


class ProjectProjectPpap(models.Model):
    _inherit = 'project.project'

    sgi_ppap_ids = fields.One2many('sgi.ppap', 'project_id', string="PPAP")
    sgi_ppap_count = fields.Integer(string="PPAP del desarrollo", compute='_compute_sgi_ppap_count')

    def _compute_sgi_ppap_count(self):
        data = self.env['sgi.ppap']._read_group([('project_id', 'in', self.ids)], ['project_id'], ['__count'])
        mapped = {project.id: count for project, count in data}
        for project in self:
            project.sgi_ppap_count = mapped.get(project.id, 0)

    def action_sgi_view_ppap(self):
        self.ensure_one()
        return {'type': 'ir.actions.act_window', 'name': "PPAP", 'res_model': 'sgi.ppap',
                'view_mode': 'list,form', 'domain': [('project_id', '=', self.id)],
                'context': {'default_project_id': self.id, 'default_partner_id': self.partner_id.commercial_partner_id.id,
                            'default_product_tmpl_id': self.sgi_dev_product_id.product_tmpl_id.id}}

    def _sgi_create_release_ppap(self):
        """Al liberar: un PPAP de producto nuevo si el cliente exige PPAP y aún no hay uno del producto."""
        Ppap = self.env['sgi.ppap'].sudo()
        for project in self.filtered(lambda p: p.sgi_is_ft and p.sgi_dev_product_id):
            customer = project.partner_id.commercial_partner_id
            if not customer or not customer.sgi_requires_ppap:
                continue
            tmpl = project.sgi_dev_product_id.product_tmpl_id
            if Ppap.search_count([('partner_id', '=', customer.id), ('product_tmpl_id', '=', tmpl.id),
                                  ('state', '!=', 'rechazado')]):
                continue
            ppap = Ppap.create({
                'partner_id': customer.id, 'product_tmpl_id': tmpl.id, 'project_id': project.id,
                'reason': 'nuevo_producto', 'level': customer.sgi_ppap_level or '3',
                'notes': "Creado solo al liberar el desarrollo %s (el cliente exige PPAP)." % (
                    project.sgi_ft_folio or project.name)})
            project.message_post(body=Markup("Se creó el PPAP <b>%s</b> para %s.") % (ppap.folio or '', customer.name))

    def write(self, vals):
        res = super().write(vals)
        if 'stage_id' in vals and not self.env.context.get('sgi_dev_migration'):
            released = self.filtered(lambda p: p.sgi_is_ft and p.sgi_dev_stage_key == 'liberado')
            if released:
                released._sgi_create_release_ppap()
        return res
