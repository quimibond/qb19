# -*- coding: utf-8 -*-
"""57.214.0: AMEF con las columnas del manual AIAG-VDA (2019).

La Prioridad de Acción (AP) sale de una tabla que llena Calidad con el manual:
el módulo no trae los valores (las plantillas que se recibieron la traen rota, #REF!)
y no se calcula nada si ningún renglón de la tabla aplica.
"""
from odoo import api, fields, models
from odoo.exceptions import UserError, ValidationError

AP_LEVELS = [('H', "Alta (H)"), ('M', "Media (M)"), ('L', "Baja (L)")]


class SgiFmeaApRule(models.Model):
    """Renglón de la tabla de Prioridad de Acción AIAG-VDA: rangos de S, O y D → H, M o L."""
    _name = 'sgi.fmea.ap.rule'
    _description = "Prioridad de Acción del AMEF (tabla AIAG-VDA)"
    _order = 'sequence, id'

    sequence = fields.Integer(string="Secuencia", default=10)
    severity_min = fields.Integer(string="Severidad desde", required=True, default=1)
    severity_max = fields.Integer(string="Severidad hasta", required=True, default=10)
    occurrence_min = fields.Integer(string="Ocurrencia desde", required=True, default=1)
    occurrence_max = fields.Integer(string="Ocurrencia hasta", required=True, default=10)
    detection_min = fields.Integer(string="Detección desde", required=True, default=1)
    detection_max = fields.Integer(string="Detección hasta", required=True, default=10)
    action_priority = fields.Selection(AP_LEVELS, string="Prioridad de acción", required=True)
    source = fields.Char(string="Fuente", help="Manual y página de donde se tomó el renglón.")
    active = fields.Boolean(string="Activo", default=True)

    @api.constrains('severity_min', 'severity_max', 'occurrence_min', 'occurrence_max',
                    'detection_min', 'detection_max')
    def _check_ranges(self):
        for rule in self:
            for low, high in ((rule.severity_min, rule.severity_max),
                              (rule.occurrence_min, rule.occurrence_max),
                              (rule.detection_min, rule.detection_max)):
                if not (1 <= low <= high <= 10):
                    raise ValidationError("Cada rango va de 1 a 10 y el «desde» no puede ser mayor que el «hasta».")

    @api.depends('severity_min', 'severity_max', 'occurrence_min', 'occurrence_max',
                 'detection_min', 'detection_max', 'action_priority')
    def _compute_display_name(self):
        for rule in self:
            rule.display_name = "S %s-%s · O %s-%s · D %s-%s → %s" % (
                rule.severity_min, rule.severity_max, rule.occurrence_min, rule.occurrence_max,
                rule.detection_min, rule.detection_max, rule.action_priority or '')

    @api.model
    def _sgi_recompute_lines(self, lines=None):
        """La AP está guardada en el renglón: al cambiar la tabla se vuelve a calcular."""
        Line = self.env['sgi.fmea.line']
        lines = Line.search([]) if lines is None else lines
        for fname in ('action_priority', 'action_priority_post'):
            self.env.add_to_compute(Line._fields[fname], lines)
        Line.flush_model(['action_priority', 'action_priority_post'])

    @api.model_create_multi
    def create(self, vals_list):
        rules = super().create(vals_list)
        self._sgi_recompute_lines()
        return rules

    def write(self, vals):
        res = super().write(vals)
        self._sgi_recompute_lines()
        return res

    def unlink(self):
        res = super().unlink()
        self._sgi_recompute_lines()
        return res

    @api.model
    def _sgi_ap(self, severity, occurrence, detection):
        """H, M o L del primer renglón que aplica; False si falta una calificación o ningún renglón aplica."""
        if not (severity and occurrence and detection):
            return False
        s, o, d = int(severity), int(occurrence), int(detection)
        for rule in self.sudo().search([]):
            if (rule.severity_min <= s <= rule.severity_max and rule.occurrence_min <= o <= rule.occurrence_max
                    and rule.detection_min <= d <= rule.detection_max):
                return rule.action_priority
        return False


class SgiFmeaLineAiagVda(models.Model):
    _inherit = 'sgi.fmea.line'

    # Paso 2 y 3: estructura y funciones.
    process_item = fields.Char(
        string="Elemento del proceso", help="Sistema, subsistema o producto que se analiza (AIAG-VDA paso 2).")
    work_element_type = fields.Selection([
        ('maquina', "Máquina"),
        ('mano_obra', "Mano de obra"),
        ('material', "Material indirecto"),
        ('medio_ambiente', "Medio ambiente"),
    ], string="Tipo 4M", help="Tipo del elemento de trabajo (4M de AIAG-VDA).")
    work_element = fields.Char(string="Elemento de trabajo",
                               help="Máquina, persona, material o condición del paso que puede causar la falla.")
    function_item = fields.Char(string="Función del elemento del proceso")
    function_step = fields.Char(string="Función del paso y característica del producto")
    function_work = fields.Char(string="Función del elemento de trabajo y característica del proceso")
    # Paso 5: controles separados.
    prevention_controls = fields.Char(
        string="Controles de prevención (PC)", help="Lo que evita que ocurra la causa. Califica la ocurrencia.")
    detection_controls = fields.Char(
        string="Controles de detección (DC)",
        help="Lo que detecta la causa o el modo de falla antes de que salga. Califica la detección. "
             "Vacío: el formato impreso usa «Controles actuales».")
    special_characteristic = fields.Char(
        string="Característica especial",
        help="Símbolo del cliente o de Quimibond para una característica especial (p. ej. F, R, S, CC, SC).")
    action_priority = fields.Selection(
        AP_LEVELS, string="Prioridad de acción (AP)", compute='_compute_action_priority', store=True,
        help="Sale de la tabla de Prioridad de Acción (SGI → Configuración). Vacía si la tabla no tiene "
             "un renglón para esta severidad, ocurrencia y detección.")
    action_priority_post = fields.Selection(
        AP_LEVELS, string="AP post", compute='_compute_action_priority', store=True)

    @api.depends('severity', 'occurrence', 'detection', 'severity_post', 'occurrence_post', 'detection_post')
    def _compute_action_priority(self):
        Rule = self.env['sgi.fmea.ap.rule']
        for line in self:
            line.action_priority = Rule._sgi_ap(line.severity, line.occurrence, line.detection)
            line.action_priority_post = Rule._sgi_ap(line.severity_post, line.occurrence_post, line.detection_post)

    def _sgi_detection_text(self):
        self.ensure_one()
        return self.detection_controls or self.current_controls or ''


class SgiFmeaAiagVda(models.Model):
    _inherit = 'sgi.fmea'

    # Paso 1: encabezado.
    partner_id = fields.Many2one('res.partner', string="Cliente", domain="[('is_company', '=', True)]")
    model_platform = fields.Char(string="Modelo / plataforma", help="Vehículo o programa del cliente, si aplica.")
    date_revision = fields.Date(string="Fecha de revisión", tracking=True)
    responsible_id = fields.Many2one('res.users', string="Responsable del proceso",
                                     help="Responsable del AMEF (AIAG-VDA: Process Responsibility).")
    confidentiality = fields.Selection([
        ('negocio', "Uso del negocio"),
        ('propietario', "Propietario"),
        ('confidencial', "Confidencial"),
    ], string="Nivel de confidencialidad")
    ap_high_count = fields.Integer(string="AP alta", compute='_compute_ap_high_count', store=True,
                                   help="Modos de falla con Prioridad de Acción alta.")

    @api.depends('line_ids.action_priority')
    def _compute_ap_high_count(self):
        for fmea in self:
            fmea.ap_high_count = len(fmea.line_ids.filtered(lambda l: l.action_priority == 'H'))

    def _sgi_check_can_publish(self):
        """AIAG-VDA: con AP alta el equipo pone una acción o escribe por qué los controles bastan."""
        super()._sgi_check_can_publish()
        for fmea in self:
            open_high = fmea.line_ids.filtered(
                lambda l: l.action_priority == 'H' and not l.action_line_ids and not (l.post_note or '').strip())
            if open_high:
                raise UserError(
                    "El AMEF %s no puede pasar a Vigente: hay %d modo(s) de falla con Prioridad de Acción "
                    "alta sin acción ni justificación escrita (campo «Justificación NPR post»)."
                    % (fmea.folio or fmea.name, len(open_high)))
