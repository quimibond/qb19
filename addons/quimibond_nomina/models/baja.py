# -*- coding: utf-8 -*-
"""Bajas de personal y negociaciones de salida (1.51.0).

Pedido de Jose (8-dic-2026): «un lugar en nómina para las bajas de personal y las negociaciones
de salida, para que haga los cálculos automáticamente». Diseño aprobado por Jose el mismo día:

* Una **baja** por trabajador: fecha, causa y los datos del contrato. Odoo propone los días
  (sueldo pendiente, vacaciones restando las tomadas, prima, aguinaldo), la prima de antigüedad,
  la indemnización según la causa, el fondo de ahorro acumulado y los préstamos con su saldo;
  todo se puede corregir a mano antes de calcular.
* **Tres escenarios**, calculados con el recibo de finiquito real (estructura 11, «Finiquito y
  liquidación», ``MX_SEPARATION``), para que el ISR, el IMSS y el Infonavit a la baja salgan de
  las mismas reglas que se van a timbrar:

  - **Irrenunciable**: el finiquito (lo que se paga siempre).
  - **Legal completo**: el finiquito más la indemnización que marca la causa.
  - **Negociado**: se captura el **neto** acordado y Odoo busca la indemnización/gratificación
    que lo da, ya con ISR; muestra el porcentaje contra lo legal.

* El recibo queda **en borrador** con el escenario elegido. Este módulo nunca valida ni timbra.
* El convenio (renuncia o terminación por mutuo consentimiento) se imprime desde la baja, y la
  baja lleva sus pendientes: aviso de baja al IMSS (IDSE, 5 días hábiles), baja en el contrato,
  ratificación y cierre de préstamos al pagar."""
import logging
from datetime import date, timedelta

from odoo import _, api, fields, models
from odoo.exceptions import UserError

from . import baja_calculo as calc
from .isr_mensual import ESTADOS_CERRADOS

_logger = logging.getLogger(__name__)

ESTRUCTURA_FINIQUITO = 'MX_SEPARATION'
ESTRUCTURA_REGULAR = 'MX_REGULAR'
CODIGO_VACACIONES = 'LEAVE120'      # tipo de entrada de trabajo de las vacaciones
TASA_PRIMA_REGLAS = 0.25            # las reglas 480/481 de la estructura 11 pagan prima al 25 %
TOLERANCIA_NETO = 0.01

ESCENARIOS = [
    ('irrenunciable', "Irrenunciable (finiquito)"),
    ('legal', "Legal completo"),
    ('negociado', "Negociado"),
]
FORMAS_PAGO_ADICIONAL = [
    ('gratificacion', "Gratificación"),
    ('indemnizacion', "Indemnización"),
]
BASES_INDEMNIZACION = [
    ('integrado', "Salario integrado (con prestaciones y premios)"),
    ('sdi_imss', "SDI del IMSS"),
]

# Entradas del recibo de finiquito que llena la baja (las demás se respetan).
ENTRADAS = {
    'FIN_SUELDO': "Finiquito: días de sueldo pendientes",
    'FIN_VAC': "Finiquito: días de vacaciones pendientes",
    'FIN_PVAC': "Finiquito: días base de la prima vacacional",
    'FIN_AGUI': "Finiquito: días de aguinaldo proporcional",
    'FIN_PANT': "Finiquito: prima de antigüedad (importe)",
    'FIN_INDEM': "Finiquito: indemnización (importe)",
    'FIN_GRATIF': "Finiquito: gratificación (importe)",
    'FIN_FONDO': "Finiquito: fondo de ahorro acumulado a devolver (importe)",
    'DEDUCTION': "Deducción",
}

# Reglas que le faltan a la estructura 11 para cuadrar con el finiquito de NOI (Oscar, 8-dic-2026):
# premios sobre el sueldo pendiente y el fondo de ahorro. Se copian de «Paga regular» (mismo
# concepto de CFDI y misma fórmula: premios = sueldo × porcentaje del contrato; fondo = sueldo ×
# 5 % / 6.5 %) y una regla nueva devuelve el fondo acumulado. Solo se crean si faltan.
REGLAS_COPIADAS = (('PA', 15), ('PP', 16), ('FAP', 17), ('FAE', 18), ('FA_EMPRESA', 107))
FORMULA_FONDO = """# Devolución del fondo de ahorro al terminar la relación (quimibond_nomina 1.51.0, bajas).
# Lo acumulado hasta el periodo anterior viene en la entrada FIN_FONDO (la baja lo calcula de los
# recibos y RH lo corrige con el de NOI); se le suman las aportaciones de este recibo (FAP del
# patrón y FAE del trabajador), que también se devuelven. Exento (art. 93 fracc. XI LISR).
acumulado = sum(l.amount for l in payslip.input_line_ids if l.input_type_id.code == 'FIN_FONDO')
fap = result_rules['FAP']['total'] if 'FAP' in result_rules else 0
fae = -result_rules['FAE']['total'] if 'FAE' in result_rules else 0
result = round(acumulado + fap + fae, 2)
"""
# Pago adicional negociado como gratificación (Jose, 9-dic-2026, por recomendación del abogado:
# así lo paga NOI y evita problemas en una demanda o revisión de la STPS). Ingreso ordinario
# gravado: entra a la regla ISR del recibo, no a ISR_SEP ni a la exención de 90 UMA.
FORMULA_GRATIF = """# Gratificación por terminación (pago adicional negociado), quimibond_nomina 1.55.0.
result = round(sum(l.amount for l in payslip.input_line_ids if l.input_type_id.code == 'FIN_GRATIF'), 2)
"""

CONDICION_FONDO = """result = any(l.input_type_id.code == 'FIN_FONDO' for l in payslip.input_line_ids) or \\
    'SIN FONDO DE AHORRO' not in employee.category_ids.mapped('name')
"""


class NominaBaja(models.Model):
    _name = 'qb.nomina.baja'
    _description = "Baja de personal y negociación de salida"
    _inherit = ['mail.thread', 'mail.activity.mixin']
    _order = 'fecha_baja desc, id desc'

    name = fields.Char(string="Baja", compute='_compute_name', store=True)
    employee_id = fields.Many2one('hr.employee', string="Trabajador", required=True, index=True,
                                  ondelete='restrict', tracking=True)
    version_id = fields.Many2one(
        'hr.version', string="Contrato", required=True, ondelete='restrict',
        compute='_compute_version_id', store=True, readonly=False, precompute=True,
        domain="[('employee_id', '=', employee_id)]",
        help="Versión del contrato con la que se calcula (la vigente del trabajador).")
    company_id = fields.Many2one(related='employee_id.company_id', store=True)
    currency_id = fields.Many2one(related='company_id.currency_id')
    puesto = fields.Char(related='version_id.job_title', string="Puesto")
    referencia = fields.Char(related='employee_id.registration_number', string="Referencia")
    state = fields.Selection([
        ('borrador', "Borrador"),
        ('negociacion', "En negociación"),
        ('acordado', "Acordado"),
        ('pagado', "Pagado"),
        ('cancelado', "Cancelado"),
    ], string="Estado", required=True, default='borrador', tracking=True)

    # ---- Baja -------------------------------------------------------------------------------
    fecha_alta = fields.Date(string="Fecha de ingreso", compute='_compute_datos_contrato', store=True,
                             readonly=False, tracking=True,
                             help="Primer día de la relación de trabajo (la primera versión del contrato). "
                                  "De aquí sale la antigüedad.")
    fecha_baja = fields.Date(string="Fecha de baja", required=True, tracking=True,
                             default=fields.Date.context_today, help="Último día de la relación de trabajo.")
    causa = fields.Selection(calc.CAUSAS, string="Causa", required=True, default='renuncia', tracking=True)
    motivo = fields.Text(string="Motivo (interno)")
    anios_completos = fields.Integer(string="Años completos", compute='_compute_antiguedad')
    anios_servicio = fields.Float(string="Antigüedad (años)", digits=(16, 4), compute='_compute_antiguedad')

    # ---- Datos del contrato -------------------------------------------------------------------
    periodicidad = fields.Selection(related='version_id.schedule_pay', string="Periodicidad")
    salario_diario = fields.Monetary(string="Salario diario", compute='_compute_datos_contrato', store=True,
                                     readonly=False, help="Sueldo del periodo ÷ 7 (semanal) o ÷ 15.2083 (quincenal).")
    sdi_imss = fields.Monetary(string="SDI del IMSS", compute='_compute_datos_contrato', store=True, readonly=False)
    pct_premios = fields.Float(string="Premios (% del sueldo)", digits=(16, 2), compute='_compute_datos_contrato',
                               store=True, readonly=False,
                               help="Premio de asistencia + puntualidad del contrato. Entran al salario integrado "
                                    "de la indemnización y se pagan sobre el sueldo pendiente.")
    dias_aguinaldo = fields.Float(string="Días de aguinaldo al año", digits=(16, 2),
                                  compute='_compute_datos_contrato', store=True, readonly=False)
    tasa_prima_vacacional = fields.Float(string="Prima vacacional (%)", digits=(16, 2),
                                         compute='_compute_datos_contrato', store=True, readonly=False)
    salario_minimo = fields.Monetary(string="Salario mínimo", compute='_compute_salario_minimo', store=True,
                                     readonly=False, help="Vigente a la fecha de baja; topa la prima de antigüedad "
                                                          "a dos veces.")

    # ---- Días y bases (propuestos, editables) -------------------------------------------------
    ultimo_recibo_id = fields.Many2one('hr.payslip', string="Último recibo normal",
                                       compute='_compute_sueldo_pendiente', store=True)
    dias_sueldo = fields.Float(string="Días de sueldo pendientes", digits=(16, 4), compute='_compute_sueldo_pendiente',
                               store=True, readonly=False,
                               help="Del día siguiente al último recibo normal a la baja. En cero si el sueldo de "
                                    "estos días va en el recibo normal del periodo.")
    vac_proporcionales = fields.Float(string="Vacaciones del año en curso", digits=(16, 4),
                                      compute='_compute_vacaciones', store=True, readonly=False,
                                      help="Días LFT del año de servicio en curso × días desde el último "
                                           "aniversario ÷ 365.")
    vac_anteriores = fields.Float(string="Vacaciones de años anteriores", digits=(16, 4), default=0.0,
                                  help="Días de años de servicio ya cumplidos que no se disfrutaron.")
    vac_tomadas = fields.Float(string="Vacaciones tomadas en el año", digits=(16, 4),
                               compute='_compute_vacaciones', store=True, readonly=False,
                               help="Ausencias de vacaciones aprobadas desde el último aniversario.")
    prima_pagada_dias = fields.Float(string="Días con prima ya pagada", digits=(16, 4), default=0.0,
                                     help="Días de vacaciones del año en curso cuya prima ya se pagó (planta "
                                          "semanal, si se capturó al tomarlas).")
    dias_vacaciones = fields.Float(string="Vacaciones a pagar (días)", digits=(16, 4), compute='_compute_dias')
    dias_prima = fields.Float(string="Días base de la prima", digits=(16, 4), compute='_compute_dias')
    dias_aguinaldo_prop = fields.Float(string="Aguinaldo proporcional (días)", digits=(16, 4),
                                       compute='_compute_aguinaldo', store=True, readonly=False)
    prima_antiguedad = fields.Monetary(string="Prima de antigüedad", compute='_compute_prima_antiguedad', store=True,
                                       readonly=False)
    base_indemnizacion = fields.Selection(BASES_INDEMNIZACION, string="Base de la indemnización", required=True,
                                          default='integrado')
    salario_integrado = fields.Monetary(string="Salario integrado (LFT)", compute='_compute_indemnizacion')
    base_diaria_indemnizacion = fields.Monetary(string="Base diaria", compute='_compute_indemnizacion')
    incluir_20_dias = fields.Boolean(string="Incluir 20 días por año", default=True,
                                     help="Proporcionales a la antigüedad (Jose, 8-dic-2026). La ley los pide cuando "
                                          "el patrón no reinstala al trabajador (arts. 49 y 50 LFT).")
    indem_tres_meses = fields.Monetary(string="Indemnización: 3 meses", compute='_compute_indemnizacion')
    indem_20_dias = fields.Monetary(string="Indemnización: 20 días por año", compute='_compute_indemnizacion')
    indem_legal = fields.Monetary(string="Indemnización legal", compute='_compute_indemnizacion')
    fondo_acumulado = fields.Monetary(string="Fondo de ahorro acumulado", compute='_compute_fondo_prestamos',
                                      store=True, readonly=False,
                                      help="Aportaciones del trabajador y de la empresa en los recibos normales desde el "
                                           "1-ene (o el alta) hasta el último recibo. Las de este finiquito se suman "
                                           "solas. Lo pagado en NOI antes de Odoo no está: corríjalo con el de NOI.")
    prestamo_ids = fields.Many2many('qb.nomina.prestamo', string="Préstamos", compute='_compute_fondo_prestamos',
                                    store=True, readonly=False,
                                    domain="[('employee_id', '=', employee_id), ('state', '!=', 'cerrado')]")
    saldo_prestamos = fields.Monetary(string="Saldo de préstamos", compute='_compute_saldo_prestamos')
    otros_descuentos = fields.Monetary(string="Otros descuentos", default=0.0,
                                       help="FONACOT u otros saldos que se descuentan del finiquito.")

    # ---- Negociación y resultado -------------------------------------------------------------
    neto_negociado = fields.Monetary(string="Neto acordado", tracking=True,
                                     help="Lo que recibe el trabajador en mano, ya con impuestos, fondo de ahorro "
                                          "y préstamos descontados. Odoo busca el pago adicional que lo da.")
    forma_pago_adicional = fields.Selection(
        FORMAS_PAGO_ADICIONAL, string="Pago adicional como", required=True, default='gratificacion',
        tracking=True,
        help="Cómo va en el recibo lo que se paga arriba del finiquito en una salida negociada. "
             "Gratificación (recomendación del abogado, como NOI): ingreso gravado con el ISR del recibo. "
             "Indemnización: exenta hasta 90 UMA por año de servicio y con ISR de separación; paga menos "
             "ISR pero el abogado no la recomienda para salidas negociadas.")
    escenario_recibo = fields.Selection(ESCENARIOS, string="Escenario del recibo", required=True,
                                        default='irrenunciable', tracking=True,
                                        help="Con qué escenario queda el recibo en borrador.")
    payslip_id = fields.Many2one('hr.payslip', string="Recibo de finiquito", readonly=True, copy=False,
                                 ondelete='set null')
    payslip_state = fields.Selection(related='payslip_id.state', string="Estado del recibo")
    linea_ids = fields.One2many('qb.nomina.baja.linea', 'baja_id', string="Desglose", readonly=True)
    calculado = fields.Datetime(string="Calculado", readonly=True, copy=False)
    irr_percepciones = fields.Monetary(string="Percepciones (irrenunciable)", readonly=True, copy=False)
    irr_deducciones = fields.Monetary(string="Deducciones (irrenunciable)", readonly=True, copy=False)
    irr_neto = fields.Monetary(string="Neto (irrenunciable)", readonly=True, copy=False)
    legal_percepciones = fields.Monetary(string="Percepciones (legal)", readonly=True, copy=False)
    legal_deducciones = fields.Monetary(string="Deducciones (legal)", readonly=True, copy=False)
    legal_neto = fields.Monetary(string="Neto (legal)", readonly=True, copy=False)
    neg_percepciones = fields.Monetary(string="Percepciones (negociado)", readonly=True, copy=False)
    neg_deducciones = fields.Monetary(string="Deducciones (negociado)", readonly=True, copy=False)
    neg_neto = fields.Monetary(string="Neto (negociado)", readonly=True, copy=False)
    neg_pago_adicional = fields.Monetary(string="Pago adicional negociado", readonly=True, copy=False,
                                         help="Gratificación o indemnización (según «Pago adicional como») que da el neto acordado.")
    neg_pct_legal = fields.Float(string="Negociado contra legal (%)", digits=(16, 1), readonly=True, copy=False,
                                 help="Neto negociado ÷ neto legal completo.")

    # ---- Pendientes ---------------------------------------------------------------------------
    fecha_limite_idse = fields.Date(string="Aviso de baja al IMSS a más tardar", compute='_compute_idse',
                                    help="5 días hábiles contando el día de la baja (LSS art. 15 fracc. I).")
    aviso_idse = fields.Boolean(string="Aviso de baja presentado (IDSE)", tracking=True)
    baja_en_contrato = fields.Boolean(string="Baja capturada en el contrato", compute='_compute_baja_en_contrato')
    convenio_ratificado = fields.Boolean(string="Convenio ratificado", tracking=True,
                                         help="Ante el Centro de Conciliación (o firmado, en renuncia).")
    fecha_pago = fields.Date(string="Fecha de pago", tracking=True)

    # ------------------------------------------------------------------------------------------
    @api.depends('employee_id', 'fecha_baja')
    def _compute_name(self):
        for rec in self:
            rec.name = _("Baja de %(emp)s (%(f)s)", emp=rec.employee_id.name or '?',
                         f=rec.fecha_baja.strftime('%d/%m/%Y') if rec.fecha_baja else '')

    @api.depends('employee_id')
    def _compute_version_id(self):
        for rec in self:
            if rec.employee_id and rec.version_id.employee_id != rec.employee_id:
                rec.version_id = rec.employee_id.version_id

    def _parametro(self, codigo, fecha):
        try:
            return self.env['hr.rule.parameter'].sudo()._get_parameter_from_code(codigo, fecha)
        except Exception:  # noqa: BLE001 — sin parámetro a esa fecha
            return None

    @api.depends('version_id')
    def _compute_datos_contrato(self):
        for rec in self:
            v = rec.version_id
            if not v:
                rec.update({'fecha_alta': False, 'salario_diario': 0.0, 'sdi_imss': 0.0, 'pct_premios': 0.0,
                            'dias_aguinaldo': 0.0, 'tasa_prima_vacacional': 0.0})
                continue
            props = v.payroll_properties or {}
            dias_agui, tasa = v._qb_imss_prestaciones()
            rec.fecha_alta = rec.employee_id._get_first_version_date() or v.contract_date_start
            rec.salario_diario = v._qb_imss_salario_diario()
            rec.sdi_imss = v._qb_imss_sdi()
            rec.pct_premios = float(props.get('pct_premio_asistencia') or 0) + \
                float(props.get('pct_premio_puntualidad') or 0)
            rec.dias_aguinaldo = dias_agui
            rec.tasa_prima_vacacional = tasa * 100

    @api.depends('fecha_baja')
    def _compute_salario_minimo(self):
        for rec in self:
            minimo = rec._parametro('l10n_mx_daily_min_wage', rec.fecha_baja or fields.Date.today())
            rec.salario_minimo = float(minimo or 0.0)

    @api.depends('fecha_alta', 'fecha_baja')
    def _compute_antiguedad(self):
        for rec in self:
            completos, _d, anios = calc.antiguedad(rec.fecha_alta, rec.fecha_baja)
            rec.anios_completos = completos
            rec.anios_servicio = anios

    def _recibos_regulares(self):
        """Recibos normales del trabajador que cuentan: validados o pagados y, con el interruptor de
        la piloto (``quimibond_nomina.isr_mensual_incluye_borrador``), también borradores; uno por
        periodo (el más reciente)."""
        self.ensure_one()
        estados = list(ESTADOS_CERRADOS)
        param = self.env['ir.config_parameter'].sudo().get_param('quimibond_nomina.isr_mensual_incluye_borrador')
        if (param or '').strip().lower() not in ('', '0', 'false', 'no'):
            estados.append('draft')
        recibos = self.env['hr.payslip'].sudo().search([
            ('employee_id', '=', self.employee_id.id), ('struct_id.code', '=', ESTRUCTURA_REGULAR),
            ('state', 'in', estados), ('credit_note', '=', False),
        ], order='id desc')
        por_periodo = {}
        for r in recibos:
            por_periodo.setdefault((r.date_from, r.date_to), r)
        return self.env['hr.payslip'].browse([r.id for r in por_periodo.values()])

    def _vacaciones_tomadas(self, desde, hasta):
        if not desde or not hasta:
            return 0.0
        ausencias = self.env['hr.leave'].sudo().search([
            ('employee_id', '=', self.employee_id.id), ('state', '=', 'validate'),
            ('holiday_status_id.work_entry_type_id.code', '=', CODIGO_VACACIONES),
            ('request_date_from', '>=', desde), ('request_date_from', '<=', hasta),
        ])
        return sum(ausencias.mapped('number_of_days'))

    @api.depends('employee_id', 'version_id', 'fecha_alta', 'fecha_baja')
    def _compute_sueldo_pendiente(self):
        for rec in self:
            if not rec.employee_id or not rec.fecha_baja:
                rec.ultimo_recibo_id = False
                rec.dias_sueldo = 0.0
                continue
            baja = rec.fecha_baja
            anteriores = rec._recibos_regulares().filtered(lambda r: r.date_from <= baja)
            ultimo = anteriores.sorted('date_to')[-1:]
            rec.ultimo_recibo_id = ultimo
            if ultimo and ultimo.date_to >= baja:
                rec.dias_sueldo = 0.0        # el sueldo de estos días va en el recibo normal
                continue
            if ultimo:
                inicio = ultimo.date_to + timedelta(days=1)
            elif rec.periodicidad == 'bi-weekly':
                inicio = calc.inicio_de_quincena(baja)
            else:
                inicio = baja - timedelta(days=baja.weekday())
            if rec.fecha_alta and rec.fecha_alta > inicio:
                inicio = rec.fecha_alta
            rec.dias_sueldo = calc.dias_sueldo_pendiente(rec.periodicidad, inicio, baja)

    @api.depends('employee_id', 'fecha_alta', 'fecha_baja')
    def _compute_vacaciones(self):
        for rec in self:
            alta, baja = rec.fecha_alta, rec.fecha_baja
            rec.vac_proporcionales = round(calc.vacaciones_proporcionales(alta, baja), 4)
            rec.vac_tomadas = rec._vacaciones_tomadas(calc.ultimo_aniversario(alta, baja), baja) \
                if rec.employee_id and alta and baja else 0.0

    @api.depends('dias_aguinaldo', 'fecha_alta', 'fecha_baja')
    def _compute_aguinaldo(self):
        for rec in self:
            rec.dias_aguinaldo_prop = round(calc.aguinaldo_proporcional(rec.dias_aguinaldo, rec.fecha_alta,
                                                                        rec.fecha_baja), 4)

    @api.depends('causa', 'fecha_alta', 'fecha_baja', 'salario_diario', 'salario_minimo')
    def _compute_prima_antiguedad(self):
        for rec in self:
            completos, _d, anios = calc.antiguedad(rec.fecha_alta, rec.fecha_baja)
            rec.prima_antiguedad = calc.prima_antiguedad(rec.causa, completos, anios, rec.salario_diario,
                                                         rec.salario_minimo)

    @api.depends('employee_id', 'fecha_alta', 'fecha_baja')
    def _compute_fondo_prestamos(self):
        for rec in self:
            if not rec.employee_id or not rec.fecha_baja:
                rec.fondo_acumulado = 0.0
                rec.prestamo_ids = False
                continue
            baja = rec.fecha_baja
            inicio_fondo = max(date(baja.year, 1, 1), rec.fecha_alta or date(baja.year, 1, 1))
            fondo = 0.0
            for r in rec._recibos_regulares().filtered(lambda r: inicio_fondo <= r.date_to <= baja):
                fondo += sum(l.total for l in r.line_ids if l.code == 'FAP')
                fondo -= sum(l.total for l in r.line_ids if l.code == 'FAE')
            rec.fondo_acumulado = round(fondo, 2)
            rec.prestamo_ids = self.env['qb.nomina.prestamo'].sudo().search([
                ('employee_id', '=', rec.employee_id.id), ('state', '!=', 'cerrado'), ('saldo', '>', 0)])

    @api.depends('vac_proporcionales', 'vac_anteriores', 'vac_tomadas', 'prima_pagada_dias')
    def _compute_dias(self):
        for rec in self:
            total = (rec.vac_proporcionales or 0.0) + (rec.vac_anteriores or 0.0)
            rec.dias_vacaciones = round(max(total - (rec.vac_tomadas or 0.0), 0.0), 4)
            rec.dias_prima = round(max(total - (rec.prima_pagada_dias or 0.0), 0.0), 4)

    @api.depends('causa', 'salario_diario', 'dias_aguinaldo', 'tasa_prima_vacacional', 'pct_premios', 'sdi_imss',
                 'base_indemnizacion', 'incluir_20_dias', 'fecha_alta', 'fecha_baja')
    def _compute_indemnizacion(self):
        for rec in self:
            completos, _d, anios = calc.antiguedad(rec.fecha_alta, rec.fecha_baja)
            vac = calc.dias_vacaciones_lft(completos + 1)
            rec.salario_integrado = round(calc.salario_integrado(
                rec.salario_diario, rec.dias_aguinaldo, vac, (rec.tasa_prima_vacacional or 0.0) / 100,
                rec.pct_premios), 2)
            base = rec.sdi_imss if rec.base_indemnizacion == 'sdi_imss' else rec.salario_integrado
            rec.base_diaria_indemnizacion = base
            tres, veinte = calc.indemnizacion(rec.causa, base, anios, rec.incluir_20_dias)
            rec.indem_tres_meses = tres
            rec.indem_20_dias = veinte
            rec.indem_legal = round(tres + veinte, 2)

    @api.depends('prestamo_ids.saldo')
    def _compute_saldo_prestamos(self):
        for rec in self:
            rec.saldo_prestamos = round(sum(rec.prestamo_ids.mapped('saldo')), 2)

    @api.onchange('neto_negociado')
    def _onchange_neto_negociado(self):
        if self.neto_negociado:
            self.escenario_recibo = 'negociado'

    @api.depends('fecha_baja')
    def _compute_idse(self):
        for rec in self:
            rec.fecha_limite_idse = calc.limite_aviso_imss(rec.fecha_baja) if rec.fecha_baja else False

    @api.depends('version_id.contract_date_end', 'fecha_baja')
    def _compute_baja_en_contrato(self):
        for rec in self:
            rec.baja_en_contrato = bool(rec.fecha_baja and rec.version_id.contract_date_end == rec.fecha_baja)

    # ------------------------------------------------------------------------------------------
    # Recibo de finiquito
    # ------------------------------------------------------------------------------------------
    def _estructura_finiquito(self):
        struct = self.env['hr.payroll.structure'].sudo().search([('code', '=', ESTRUCTURA_FINIQUITO)], limit=1)
        if not struct:
            raise UserError(_("No existe la estructura de nómina «Finiquito y liquidación» (código %s).",
                              ESTRUCTURA_FINIQUITO))
        return struct

    def _tipos_entrada(self):
        self.env['hr.payslip'].qb_nomina_asegurar_estructura_finiquito()
        tipos = self.env['hr.payslip.input.type'].sudo().search([('code', 'in', list(ENTRADAS))])
        por_codigo = {}
        for t in tipos:
            por_codigo.setdefault(t.code, t)
        faltan = [c for c in ENTRADAS if c not in por_codigo]
        if faltan:
            raise UserError(_("Faltan tipos de entrada del finiquito: %s.", ', '.join(faltan)))
        return por_codigo

    def _periodo_recibo(self):
        """``(desde, hasta)`` del recibo: del día siguiente al último recibo normal (o del inicio
        de la quincena/semana de la baja) a la baja."""
        self.ensure_one()
        baja = self.fecha_baja
        ultimo = self.ultimo_recibo_id
        if ultimo and ultimo.date_to < baja:
            desde = ultimo.date_to + timedelta(days=1)
        elif self.periodicidad == 'bi-weekly':
            desde = calc.inicio_de_quincena(baja)
        else:
            desde = baja - timedelta(days=baja.weekday())
        if self.fecha_alta and self.fecha_alta > desde:
            desde = self.fecha_alta
        return desde, baja

    def _recibo(self):
        """El recibo de finiquito en borrador de la baja (lo crea si no hay)."""
        self.ensure_one()
        slip = self.payslip_id
        if slip and slip.state not in ('draft', 'verify'):
            raise UserError(_("El recibo %s ya no está en borrador: la baja ya no lo recalcula.", slip.display_name))
        desde, hasta = self._periodo_recibo()
        nombre = _("Finiquito - %s", self.employee_id.name)
        struct = self._estructura_finiquito()
        if not slip:
            slip = self.env['hr.payslip'].create({
                'name': nombre, 'employee_id': self.employee_id.id, 'version_id': self.version_id.id,
                'struct_id': struct.id, 'date_from': desde, 'date_to': hasta,
                'company_id': self.company_id.id,
            })
            self.payslip_id = slip
            self.message_post(body=_("Recibo de finiquito %s creado en borrador.", slip._get_html_link()))
        else:
            slip.write({'version_id': self.version_id.id, 'struct_id': struct.id,
                        'date_from': desde, 'date_to': hasta})
        slip.name = nombre
        return slip

    def _entradas_base(self):
        """Entradas del recibo que no dependen del escenario."""
        self.ensure_one()
        # Las reglas 480/481 pagan la prima al 25 %; con otra tasa (planta, 41 %) se ajustan los
        # días base para que el importe sea días × diario × tasa del contrato.
        tasa = (self.tasa_prima_vacacional or 25.0) / 100.0
        dias_prima = self.dias_prima * tasa / TASA_PRIMA_REGLAS
        entradas = {
            'FIN_SUELDO': self.dias_sueldo,
            'FIN_VAC': self.dias_vacaciones,
            'FIN_PVAC': round(dias_prima, 4),
            'FIN_AGUI': self.dias_aguinaldo_prop,
            'FIN_PANT': self.prima_antiguedad,
            'FIN_FONDO': self.fondo_acumulado,
            'DEDUCTION': round(self.saldo_prestamos + (self.otros_descuentos or 0.0), 2),
        }
        return entradas

    def _poner_entradas(self, slip, tipos, entradas):
        """Reemplaza en el recibo las entradas que maneja la baja (las demás, como FIN_IMSS o
        FIN_INFONAVIT capturadas a mano, se quedan)."""
        codigos = set(ENTRADAS)
        slip.input_line_ids.filtered(lambda l: l.input_type_id.code in codigos).unlink()
        nuevas = []
        for codigo, valor in entradas.items():
            # FIN_PVAC va siempre, aunque sea 0: sin ella las reglas toman la prima sobre FIN_VAC.
            if codigo == 'FIN_PVAC' or (valor and abs(valor) > calc.CENTAVO):
                vals = {'payslip_id': slip.id, 'input_type_id': tipos[codigo].id, 'amount': round(valor or 0.0, 4)}
                if codigo == 'DEDUCTION':
                    vals['name'] = _("Préstamos y descuentos")
                nuevas.append(vals)
        if nuevas:
            self.env['hr.payslip.input'].create(nuevas)

    def _calcular_recibo(self, slip, tipos, indemnizacion, adicional=0.0):
        """``indemnizacion``: la legal (FIN_INDEM). ``adicional``: el pago negociado, como
        gratificación (FIN_GRATIF) o sumado a la indemnización según ``forma_pago_adicional``."""
        entradas = dict(self._entradas_base(), FIN_INDEM=indemnizacion)
        if self.forma_pago_adicional == 'indemnizacion':
            entradas['FIN_INDEM'] = indemnizacion + adicional
        else:
            entradas['FIN_GRATIF'] = adicional
        self._poner_entradas(slip, tipos, entradas)
        slip.compute_sheet()
        return self._resumen(slip)

    @staticmethod
    def _resumen(slip):
        lineas = []
        percepciones = deducciones = 0.0
        neto = 0.0
        for l in slip.line_ids.sorted('sequence'):
            categoria = l.category_id.code or ''
            if l.code == 'NET':
                neto = l.total
                continue
            if categoria == 'GROSS' or not l.salary_rule_id.appears_on_payslip or not l.total:
                continue
            raiz = l.category_id
            while raiz.parent_id:
                raiz = raiz.parent_id
            if raiz.code == 'DED':
                deducciones += -l.total
                tipo = 'deduccion'
            elif raiz.code in ('BASIC', 'ALW'):
                percepciones += l.total
                tipo = 'percepcion'
            else:
                continue
            lineas.append({'codigo': l.code, 'concepto': l.name, 'importe': abs(l.total), 'tipo': tipo,
                           'secuencia': l.sequence})
        return {'percepciones': round(percepciones, 2), 'deducciones': round(deducciones, 2),
                'neto': round(neto, 2), 'lineas': lineas}

    def action_calcular(self):
        """Calcula los tres escenarios con el recibo de finiquito y lo deja en borrador con el
        escenario elegido. Nunca valida ni timbra."""
        for rec in self:
            if rec.state in ('pagado', 'cancelado'):
                raise UserError(_("La baja está %s: ya no se recalcula.", dict(rec._fields['state'].selection)[rec.state]))
            if rec.fecha_alta and rec.fecha_baja < rec.fecha_alta:
                raise UserError(_("La fecha de baja es anterior al ingreso."))
            tipos = rec._tipos_entrada()
            slip = rec._recibo()
            resultados = {
                'irrenunciable': rec._calcular_recibo(slip, tipos, 0.0),
                'legal': rec._calcular_recibo(slip, tipos, rec.indem_legal),
            }
            pago_negociado = 0.0
            if rec.neto_negociado:
                irr = resultados['irrenunciable']['neto']
                if rec.neto_negociado + TOLERANCIA_NETO < irr:
                    raise UserError(_(
                        "El neto acordado (%(acordado)s) es menor que el finiquito irrenunciable (%(irr)s): "
                        "lo irrenunciable no se puede negociar a la baja.",
                        acordado=rec.neto_negociado, irr=irr))
                def neto_de(x):
                    return rec._calcular_recibo(slip, tipos, 0.0, round(max(x, 0.0), 2))['neto']
                x0 = rec.indem_legal or 0.0
                x, _neto = calc.resolver_monto(neto_de, rec.neto_negociado, x0=0.0,
                                               x1=x0 or rec.neto_negociado - irr, tolerancia=TOLERANCIA_NETO)
                pago_negociado = round(max(x, 0.0), 2)
                resultados['negociado'] = rec._calcular_recibo(slip, tipos, 0.0, pago_negociado)
            # El recibo queda con el escenario elegido.
            escenario = rec.escenario_recibo
            if escenario == 'negociado' and 'negociado' not in resultados:
                escenario = 'legal' if rec.indem_legal else 'irrenunciable'
            indem = {'irrenunciable': 0.0, 'legal': rec.indem_legal, 'negociado': 0.0}[escenario]
            adicional = pago_negociado if escenario == 'negociado' else 0.0
            rec._calcular_recibo(slip, tipos, indem, adicional)
            rec._guardar(resultados, pago_negociado, escenario)
        return True

    def _guardar(self, resultados, pago_negociado, escenario):
        self.ensure_one()
        vals = {'calculado': fields.Datetime.now(), 'escenario_recibo': escenario,
                'neg_pago_adicional': pago_negociado}
        for clave, prefijo in (('irrenunciable', 'irr'), ('legal', 'legal'), ('negociado', 'neg')):
            r = resultados.get(clave) or {'percepciones': 0.0, 'deducciones': 0.0, 'neto': 0.0}
            vals.update({prefijo + '_percepciones': r['percepciones'], prefijo + '_deducciones': r['deducciones'],
                         prefijo + '_neto': r['neto']})
        legal = (resultados.get('legal') or {}).get('neto')
        neg = (resultados.get('negociado') or {}).get('neto')
        vals['neg_pct_legal'] = round(neg / legal * 100, 1) if neg and legal else 0.0
        lineas = [(5, 0, 0)]
        for clave, _nombre in ESCENARIOS:
            for l in (resultados.get(clave) or {}).get('lineas', []):
                lineas.append((0, 0, dict(l, escenario=clave)))
        vals['linea_ids'] = lineas
        self.write(vals)
        resumen = ' · '.join(_("%(esc)s: neto %(neto)s", esc=dict(ESCENARIOS)[k], neto='{:,.2f}'.format(v['neto']))
                             for k, v in resultados.items())
        self.message_post(body=_("Calculado. %(res)s. El recibo quedó en borrador con el escenario «%(esc)s».",
                                 res=resumen, esc=dict(ESCENARIOS)[escenario]))

    # ------------------------------------------------------------------------------------------
    # Botones de estado y pendientes
    # ------------------------------------------------------------------------------------------
    def action_negociacion(self):
        self.write({'state': 'negociacion'})

    def action_acordado(self):
        for rec in self:
            if not rec.payslip_id:
                raise UserError(_("Calcule la baja antes de marcarla como acordada."))
        self.write({'state': 'acordado'})

    def action_cancelar(self):
        self.write({'state': 'cancelado'})

    def action_borrador(self):
        self.write({'state': 'borrador'})

    def action_aplicar_baja_contrato(self):
        """Pone la fecha de baja en el contrato (de ahí la toman IMSS, Infonavit y el SUA/IDSE) y
        deja una actividad para el aviso de baja al IMSS."""
        for rec in self:
            v = rec.version_id
            anterior = v.contract_date_end
            v.contract_date_end = rec.fecha_baja
            rec.message_post(body=_("Baja capturada en el contrato %(v)s: fin %(f)s (antes: %(a)s).",
                                    v=v.display_name, f=rec.fecha_baja, a=anterior or _("sin fecha")))
            if not rec.aviso_idse:
                rec.activity_schedule(
                    'mail.mail_activity_data_todo', date_deadline=rec.fecha_limite_idse,
                    summary=_("Aviso de baja al IMSS (IDSE)"),
                    note=_("Presentar la baja de %s en el IDSE a más tardar el %s (5 días hábiles).",
                           rec.employee_id.name, rec.fecha_limite_idse))
        return True

    def action_pagado(self):
        """Marca la baja como pagada cuando el recibo ya se validó (eso lo hace una persona, con OK
        de Jose) y abona a los préstamos lo que el finiquito descontó, para que se cierren solos."""
        Abono = self.env['qb.nomina.prestamo.abono'].sudo()
        for rec in self:
            if rec.payslip_id.state not in ('validated', 'paid'):
                raise UserError(_("El recibo de finiquito todavía no está validado. La baja se marca pagada "
                                  "después de validar y pagar el recibo."))
            fecha = rec.fecha_pago or fields.Date.context_today(rec)
            abonos = []
            for prestamo in rec.prestamo_ids.filtered(lambda p: p.saldo > calc.CENTAVO):
                if Abono.search_count([('prestamo_id', '=', prestamo.id), ('payslip_id', '=', rec.payslip_id.id)]):
                    continue
                abonos.append({'prestamo_id': prestamo.id, 'importe': prestamo.saldo, 'fecha': fecha,
                               'payslip_id': rec.payslip_id.id, 'notas': _("Descontado en el finiquito")})
            if abonos:
                Abono.create(abonos)
            rec.write({'state': 'pagado', 'fecha_pago': fecha})
        return True

    def action_ver_recibo(self):
        self.ensure_one()
        return {'type': 'ir.actions.act_window', 'res_model': 'hr.payslip', 'res_id': self.payslip_id.id,
                'view_mode': 'form', 'target': 'current'}

    def action_imprimir_convenio(self):
        self.ensure_one()
        if not self.payslip_id:
            raise UserError(_("Calcule la baja antes de imprimir el convenio."))
        return self.env.ref('quimibond_nomina.action_report_qb_nomina_baja_convenio').report_action(self)

    # ---- Para el convenio ---------------------------------------------------------------------
    def _convenio_lineas(self):
        """Percepciones y deducciones del escenario del recibo, para el convenio."""
        self.ensure_one()
        lineas = self.linea_ids.filtered(lambda l: l.escenario == self.escenario_recibo)
        return lineas.filtered(lambda l: l.tipo == 'percepcion'), lineas.filtered(lambda l: l.tipo == 'deduccion')

    def _convenio_neto(self):
        self.ensure_one()
        return {'irrenunciable': self.irr_neto, 'legal': self.legal_neto, 'negociado': self.neg_neto}[
            self.escenario_recibo]

    def _convenio_titulo(self):
        self.ensure_one()
        if self.causa == 'renuncia':
            return _("RENUNCIA VOLUNTARIA Y RECIBO DE FINIQUITO")
        return _("CONVENIO DE TERMINACIÓN DE LA RELACIÓN DE TRABAJO")

    @staticmethod
    def _fecha_txt(fecha):
        return fecha.strftime('%d/%m/%Y') if fecha else ''

    def _importe_con_letra(self, importe):
        self.ensure_one()
        try:
            return self.currency_id.with_context(lang='es_MX').amount_to_text(importe)
        except Exception:  # noqa: BLE001 — sin num2words
            return ''


class NominaBajaLinea(models.Model):
    _name = 'qb.nomina.baja.linea'
    _description = "Desglose de un escenario de la baja"
    _order = 'baja_id, escenario, secuencia, id'

    baja_id = fields.Many2one('qb.nomina.baja', required=True, ondelete='cascade', index=True)
    currency_id = fields.Many2one(related='baja_id.currency_id')
    escenario = fields.Selection(ESCENARIOS, string="Escenario", required=True)
    tipo = fields.Selection([('percepcion', "Percepción"), ('deduccion', "Deducción")], string="Tipo", required=True)
    secuencia = fields.Integer(string="Orden")
    codigo = fields.Char(string="Código")
    concepto = fields.Char(string="Concepto")
    importe = fields.Monetary(string="Importe")


class HrPayslip(models.Model):
    _inherit = 'hr.payslip'

    @api.model
    def qb_nomina_asegurar_estructura_finiquito(self):
        """Deja la estructura «Finiquito y liquidación» lista para las bajas (1.51.0). Solo crea lo
        que falta, nunca cambia una regla existente:

        * Entradas ``FIN_FONDO`` (nueva) y ``DEDUCTION``, ``PA``, ``PP`` disponibles en la estructura.
        * Copias de ``PA``, ``PP``, ``FAP``, ``FAE`` y ``FA_EMPRESA`` de «Paga regular» (premios y
          fondo de ahorro sobre el sueldo pendiente, como el finiquito de NOI).
        * Regla ``FONDO_FIN``: devuelve el fondo acumulado (copia de ``FAP`` con otra fórmula, para
          conservar el concepto de CFDI del fondo de ahorro, exento).

        Corre al instalar/actualizar el módulo y antes de cada cálculo de una baja."""
        Struct = self.env['hr.payroll.structure'].sudo().with_context(active_test=False)
        fin = Struct.search([('code', '=', ESTRUCTURA_FINIQUITO)], limit=1)
        regular = Struct.search([('code', '=', ESTRUCTURA_REGULAR)], limit=1)
        if not fin:
            _logger.warning('quimibond_nomina: no hay estructura %s; las bajas no pueden calcular.',
                            ESTRUCTURA_FINIQUITO)
            return False
        Tipo = self.env['hr.payslip.input.type'].sudo().with_context(active_test=False)
        mx = self.env.ref('base.mx', raise_if_not_found=False)
        # FIN_FONDO es nueva; las demás FIN_* existen en producción pero pueden faltar en otra base
        # (main no tenía FIN_PVAC): se crean para que la baja no se detenga.
        for codigo, nombre in ENTRADAS.items():
            if codigo.startswith('FIN_') and not Tipo.search([('code', '=', codigo)], limit=1):
                Tipo.create({'name': nombre, 'code': codigo, 'country_id': mx.id if mx else False,
                             'struct_ids': [(4, fin.id)]})
        for codigo in ('FIN_FONDO', 'DEDUCTION', 'PA', 'PP') + tuple(c for c in ENTRADAS if c.startswith('FIN_')):
            tipo = Tipo.search([('code', '=', codigo)], limit=1)
            if tipo and tipo.struct_ids and fin not in tipo.struct_ids:
                tipo.write({'struct_ids': [(4, fin.id)]})
        Rule = self.env['hr.salary.rule'].sudo().with_context(active_test=False)
        existentes = set(Rule.search([('struct_id', '=', fin.id)]).mapped('code'))
        if regular:
            for codigo, secuencia in REGLAS_COPIADAS:
                if codigo in existentes:
                    continue
                origen = Rule.search([('struct_id', '=', regular.id), ('code', '=', codigo), ('active', '=', True)],
                                     limit=1)
                if not origen:
                    continue
                origen.copy({'struct_id': fin.id, 'sequence': secuencia, 'name': origen.name})
                existentes.add(codigo)
                _logger.info('quimibond_nomina: regla %s copiada a %s', codigo, ESTRUCTURA_FINIQUITO)
            if 'FONDO_FIN' not in existentes:
                origen = Rule.search([('struct_id', '=', regular.id), ('code', '=', 'FAP'), ('active', '=', True)],
                                     limit=1)
                if origen:
                    origen.copy({'struct_id': fin.id, 'code': 'FONDO_FIN', 'sequence': 19,
                                 'name': "Fondo de ahorro acumulado (devolución)",
                                 'condition_select': 'python', 'condition_python': CONDICION_FONDO,
                                 'amount_select': 'code', 'amount_python_compute': FORMULA_FONDO})
                    _logger.info('quimibond_nomina: regla FONDO_FIN creada en %s', ESTRUCTURA_FINIQUITO)
        if 'GRATIF_FIN' not in existentes:
            # Copia de INDEM_TAX (prestación gravada) con otra fórmula, concepto P038 «Otros ingresos
            # por salarios» y la cuenta 501.06.28 «Gratificación / bono» si existen (1.55.0).
            origen = Rule.search([('struct_id', '=', fin.id), ('code', '=', 'INDEM_TAX')], limit=1)
            if origen:
                vals = {'code': 'GRATIF_FIN', 'sequence': 25, 'name': "Gratificación por terminación",
                        'condition_select': 'none', 'amount_select': 'code',
                        'amount_python_compute': FORMULA_GRATIF}
                concepto = False
                if 'l10n.mx.concept' in self.env:
                    concepto = self.env['l10n.mx.concept'].sudo().search(
                        [('name', 'ilike', 'Otros ingresos por salarios'), ('name', 'not ilike', 'Ajuste')], limit=1)
                if concepto:
                    vals['l10n_mx_concept'] = concepto.id
                cuenta = self.env['account.account'].sudo().search([('code', '=', '501.06.28')], limit=1)
                if cuenta:
                    vals['account_debit'] = cuenta.id
                origen.copy(vals)
                _logger.info('quimibond_nomina: regla GRATIF_FIN creada en %s', ESTRUCTURA_FINIQUITO)
        return True
