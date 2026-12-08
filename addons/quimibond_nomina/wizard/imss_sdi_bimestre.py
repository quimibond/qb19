# -*- coding: utf-8 -*-
"""Modificación bimestral del salario base de cotización por percepciones
variables (LSS art. 30 fracción II), como la hace NOI cada dos meses.

Desde 1.50.0 es un registro que se guarda (antes una ventana que se perdía al
cerrarla) y **se calcula solo**: el día 5 de enero, marzo, mayo, julio,
septiembre y noviembre la tarea «SDI del bimestre» calcula el bimestre que
acaba de cerrar y le deja a RH una actividad para revisarlo. **No se aplica
solo**: RH revisa la lista, desmarca lo que no proceda y oprime «Aplicar», que
escribe el SDI en el contrato y crea la modificación ``07`` con fecha del primer
día del bimestre siguiente, solo para quien cambia en un centavo o más.

El cálculo (``models/sdi_bimestral.py``, puro y con pruebas contra la hoja de RH
del 5.º bimestre de 2026):

    SDI = min( SD × factor + (variables + excedentes) / días ,  25 UMA )

* **SD**: salario diario del contrato como NOI (semanal ÷ 7, quincenal ÷ 15.2083).
* **Factor**: por contrato, sin redondear: días de aguinaldo del tipo de
  estructura (25 planta semanal, 16 quincenales) y prima vacacional del
  contrato (41 % / 25 %), por año de servicio en la fecha de aplicación.
* **Variables**: líneas de los recibos del bimestre con código en
  ``quimibond_nomina.sdi_variables_codigos`` (logro de objetivos, otras
  percepciones = horas sencillas arriba de 9, prima dominical, retroactivo,
  comisiones, bonos, ayuda de transporte).
* **Excedentes** (LSS art. 27): premios de asistencia y puntualidad
  (``quimibond_nomina.sdi_premios_codigos``, ``PA,PP``) arriba del 10 % del SDI
  vigente por los días del bimestre, y despensa
  (``quimibond_nomina.sdi_despensa_codigos``) arriba del 40 % de la UMA por día.
* **Recibos**: los que tienen más de la mitad de sus días en el bimestre, no
  cancelados (en las pilotos están en borrador y también cuentan).
* **Días**: naturales del bimestre dentro del contrato menos incapacidades
  del IMSS (61 en septiembre-octubre)."""
from datetime import timedelta

from odoo import _, api, fields, models
from odoo.exceptions import UserError

from ..models import sdi_bimestral as calc
from ..models.imss import (CODIGOS_VARIABLES_DEFAULT, PARAM_CODIGOS_VARIABLES, PARAM_UMA_DIARIA,
                           bimestre_rango, registro_patronal_plano)
from ..models.incapacidad import CODIGOS_INCAPACIDAD

PARAM_CODIGOS_PREMIOS = 'quimibond_nomina.sdi_premios_codigos'
CODIGOS_PREMIOS_DEFAULT = 'PA,PP'
PARAM_CODIGOS_DESPENSA = 'quimibond_nomina.sdi_despensa_codigos'
CODIGOS_DESPENSA_DEFAULT = 'TAX_MEAL_VOUCH,NO_TAX_MEAL_VOUCHER'
PARAM_RESPONSABLES = 'quimibond_nomina.sdi_bimestre_responsables'
DIA_CALCULO = 5

BIMESTRES = [('1', "1.º (enero-febrero)"), ('2', "2.º (marzo-abril)"), ('3', "3.º (mayo-junio)"),
             ('4', "4.º (julio-agosto)"), ('5', "5.º (septiembre-octubre)"), ('6', "6.º (noviembre-diciembre)")]


class ImssSdiBimestre(models.Model):
    _name = 'qb.nomina.imss.sdi.bimestre'
    _description = "SDI del bimestre (salario variable)"
    _inherit = ['mail.thread', 'mail.activity.mixin']
    _order = 'anio desc, bimestre desc, id desc'

    name = fields.Char(string="Periodo", compute='_compute_name', store=True)
    anio = fields.Integer(string="Año", required=True, default=lambda self: calc.bimestre_de(
        fields.Date.context_today(self))[0])
    bimestre = fields.Selection(BIMESTRES, string="Bimestre", required=True,
                                default=lambda self: str(calc.bimestre_de(fields.Date.context_today(self))[1]))
    registro_patronal = fields.Char(string="Registro patronal", size=11, help="Vacío: todos.")
    company_id = fields.Many2one('res.company', default=lambda self: self.env.company, required=True)
    state = fields.Selection([('nuevo', "Nuevo"), ('calculado', "Por revisar"), ('aplicado', "Aplicado")],
                             string="Estado", default='nuevo', tracking=True)
    fecha_aplica = fields.Date(string="Fecha de aplicación", readonly=True)
    tope = fields.Float(string="Tope (25 UMA)", digits=(16, 2), readonly=True)
    uma = fields.Float(string="UMA diaria", digits=(16, 2), readonly=True)
    linea_ids = fields.One2many('qb.nomina.imss.sdi.bimestre.linea', 'wizard_id', string="Trabajadores")
    cambian = fields.Integer(string="Cambian", compute='_compute_cambian')
    resumen = fields.Char(readonly=True)

    @api.depends('anio', 'bimestre', 'registro_patronal')
    def _compute_name(self):
        etiquetas = dict(BIMESTRES)
        for w in self:
            w.name = "%s %s%s" % (etiquetas.get(w.bimestre, ''), w.anio or '',
                                  (" · %s" % w.registro_patronal) if w.registro_patronal else '')

    @api.depends('linea_ids.aplicar')
    def _compute_cambian(self):
        for w in self:
            w.cambian = len(w.linea_ids.filtered('aplicar'))

    @api.onchange('registro_patronal')
    def _onchange_registro_patronal(self):
        for w in self:
            rp = registro_patronal_plano(w.registro_patronal)
            if rp != (w.registro_patronal or ''):
                w.registro_patronal = rp

    # --- parámetros --------------------------------------------------
    def _param(self, clave, default):
        valor = self.env['ir.config_parameter'].sudo().get_param(clave)
        return valor if valor not in (None, False, '') else default

    def _uma_diaria(self, fecha):
        try:
            uma = self.env['hr.rule.parameter']._get_parameter_from_code('l10n_mx_uma', fecha)
            if isinstance(uma, dict) and uma.get('daily'):
                return float(uma['daily'])
            if isinstance(uma, (int, float)) and uma:
                return float(uma)
        except Exception:  # noqa: BLE001 — sin parámetro de la localización se usa el propio
            pass
        valor = self._param(PARAM_UMA_DIARIA, '')
        if not valor:
            raise UserError(_("No encuentro la UMA diaria: cargue el parámetro de nómina l10n_mx_uma "
                              "o ponga %s en Parámetros del sistema.") % PARAM_UMA_DIARIA)
        return float(valor)

    def _codigos(self, clave, default):
        return {c.strip().upper() for c in self._param(clave, default).split(',') if c.strip()}

    def _codigos_variables(self):
        return self._codigos(PARAM_CODIGOS_VARIABLES, CODIGOS_VARIABLES_DEFAULT)

    def _dias_incapacidad(self, emp, inicio, fin):
        leaves = self.env['hr.leave'].sudo().search([
            ('employee_id', '=', emp.id), ('state', '=', 'validate'),
            ('holiday_status_id.work_entry_type_id.code', 'in', list(CODIGOS_INCAPACIDAD)),
            ('request_date_from', '<=', fin), ('request_date_to', '>=', inicio)])
        dias = set()
        for leave in leaves:
            dia = max(leave.request_date_from, inicio)
            hasta = min(leave.request_date_to or leave.request_date_from, fin)
            while dia <= hasta:
                dias.add(dia)
                dia += timedelta(days=1)
        return len(dias)

    @api.model
    def _un_recibo_por_periodo(self, recibos):
        """Un recibo por periodo y estructura: el más reciente. En las pilotos hay
        recibos repetidos del mismo periodo en dos lotes (Quincena 18 Toluca) y
        sumarlos duplicaba variables y premios."""
        ultimo = {}
        for r in recibos:
            clave = (r.date_from, r.date_to, r.struct_id.id)
            if clave not in ultimo or r.id > ultimo[clave].id:
                ultimo[clave] = r
        return self.env['hr.payslip'].browse(sorted(x.id for x in ultimo.values()))

    # --- cálculo -----------------------------------------------------
    def action_calcular(self):
        self.ensure_one()
        if self.state == 'aplicado':
            raise UserError(_("Este bimestre ya se aplicó. Cree otro si necesita recalcular."))
        inicio, fin, aplica = bimestre_rango(self.anio, self.bimestre)
        uma = self._uma_diaria(aplica)
        variables_cod = self._codigos_variables()
        premios_cod = self._codigos(PARAM_CODIGOS_PREMIOS, CODIGOS_PREMIOS_DEFAULT)
        despensa_cod = self._codigos(PARAM_CODIGOS_DESPENSA, CODIGOS_DESPENSA_DEFAULT)
        rp_filtro = registro_patronal_plano(self.registro_patronal)

        self.linea_ids.unlink()
        empleados = self.env['hr.employee'].with_context(active_test=False).search(
            [('company_id', '=', self.company_id.id)])
        lineas = []
        for emp in empleados:
            v = emp.version_id
            if not v or not v.contract_date_start or v.contract_date_start > fin:
                continue
            if v.contract_date_end and v.contract_date_end < inicio:
                continue
            if not emp.active and not v.contract_date_end:
                continue
            if rp_filtro and v._qb_imss_registro_patronal() != rp_filtro:
                continue
            dias = calc.dias_bimestre(inicio, fin, v.contract_date_start, v.contract_date_end,
                                      self._dias_incapacidad(emp, inicio, fin))
            if not dias:
                continue
            candidatos = self.env['hr.payslip'].search([
                ('employee_id', '=', emp.id), ('state', '!=', 'cancel'),
                ('date_from', '<=', fin), ('date_to', '>=', inicio)])
            recibos = self._un_recibo_por_periodo(candidatos.filtered(
                lambda r: calc.recibo_en_bimestre(r.date_from, r.date_to, inicio, fin)))
            totales = {}
            for linea in recibos.mapped('line_ids'):
                codigo = (linea.code or '').upper()
                totales[codigo] = totales.get(codigo, 0.0) + linea.total
            variables = round(sum(totales.get(c, 0.0) for c in variables_cod), 2)
            premios = {c: totales[c] for c in premios_cod if totales.get(c)}
            despensa = round(sum(totales.get(c, 0.0) for c in despensa_cod), 2)
            sd = v._qb_imss_salario_diario()
            factor = v._qb_imss_factor(aplica, decimales=None)
            sdi_actual = v._qb_imss_sdi()
            r = calc.calcular(sd, factor, dias, variables, premios, despensa, sdi_actual, uma)
            dif = round(r['sdi_nuevo'] - sdi_actual, 2)
            lineas.append({
                'wizard_id': self.id, 'employee_id': emp.id, 'version_id': v.id,
                'registro_patronal': v._qb_imss_registro_patronal(), 'recibos': len(recibos), 'sd': sd,
                'factor': factor, 'variables': variables, 'premios': round(sum(premios.values()), 2),
                'excedente_premios': r['excedente_premios'], 'despensa': despensa,
                'excedente_despensa': r['excedente_despensa'], 'dias': dias, 'sdv': r['sdv'],
                'sdi_calculado': r['sdi_calculado'], 'sdi_nuevo': r['sdi_nuevo'], 'sdi_actual': sdi_actual,
                'diferencia': dif, 'topado': r['topado'], 'aplicar': abs(dif) >= 0.01,
            })
        self.env['qb.nomina.imss.sdi.bimestre.linea'].create(lineas)
        cambian = sum(1 for l in lineas if l['aplicar'])
        con_excedente = sum(1 for l in lineas if l['excedente_premios'] or l['excedente_despensa'])
        self.write({
            'state': 'calculado', 'fecha_aplica': aplica, 'uma': uma, 'tope': round(calc.UMA_TOPE_VECES * uma, 2),
            'resumen': _("%(n)d trabajadores con días en el bimestre %(i)s a %(f)s; %(c)d cambian de SDI "
                         "(aplica el %(a)s), %(e)d con excedentes de premios o despensa. Nada se ha aplicado.") % {
                'n': len(lineas), 'i': inicio, 'f': fin, 'c': cambian, 'a': aplica, 'e': con_excedente},
        })
        return True

    def action_aplicar(self):
        """Escribe el SDI nuevo en el contrato y crea el movimiento 07 de quien cambia."""
        self.ensure_one()
        if self.state != 'calculado':
            raise UserError(_("Primero calcule el bimestre."))
        Mov = self.env['qb.nomina.imss.movimiento']
        creados = Mov
        for linea in self.linea_ids.filtered('aplicar'):
            if abs(linea.diferencia) < 0.01:
                continue
            existente = Mov.search([('employee_id', '=', linea.employee_id.id), ('tipo', '=', '07'),
                                    ('fecha', '=', self.fecha_aplica)], limit=1)
            if existente and existente.state == 'exportado':
                raise UserError(_("%s ya tiene una modificación exportada con fecha %s.")
                                % (linea.employee_id.name, self.fecha_aplica))
            linea.version_id._qb_imss_escribir_sdi(linea.sdi_nuevo)
            vals = {
                'employee_id': linea.employee_id.id, 'version_id': linea.version_id.id,
                'company_id': self.company_id.id, 'registro_patronal': linea.registro_patronal,
                'tipo': '07', 'fecha': self.fecha_aplica, 'sdi': linea.sdi_nuevo, 'origen': 'bimestre',
                'nota': _("Bimestre %(b)s/%(a)s: SD %(sd).2f × %(f).4f + (variables %(v).2f + excedentes "
                          "%(e).2f) / %(d).0f días = %(c).2f%(t)s; antes %(ant).2f") % {
                    'b': self.bimestre, 'a': self.anio, 'sd': linea.sd, 'f': linea.factor, 'v': linea.variables,
                    'e': linea.excedente_premios + linea.excedente_despensa, 'd': linea.dias,
                    'c': linea.sdi_calculado,
                    't': _(" (topado a %.2f)") % self.tope if linea.topado else '', 'ant': linea.sdi_actual},
            }
            if existente:
                existente.write(vals)
                creados |= existente
            else:
                creados |= Mov.create(vals)
        self.state = 'aplicado'
        self.activity_ids.action_feedback(feedback=_("Aplicado: %d modificaciones.") % len(creados))
        self.message_post(body=_("Se aplicó el SDI a %d trabajadores con fecha %s.") % (len(creados), self.fecha_aplica))
        return {
            'type': 'ir.actions.act_window', 'name': _("Modificaciones del bimestre"),
            'res_model': 'qb.nomina.imss.movimiento', 'view_mode': 'list,form',
            'domain': [('id', 'in', creados.ids)],
        }

    # --- tarea automática --------------------------------------------
    def _responsables(self):
        ids = [int(x) for x in self._param(PARAM_RESPONSABLES, '').replace(' ', '').split(',') if x.isdigit()]
        usuarios = self.env['res.users'].browse(ids).exists().filtered('active')
        if not usuarios:
            grupo = self.env.ref('hr_payroll.group_hr_payroll_manager', raise_if_not_found=False)
            usuarios = grupo.user_ids.filtered(lambda u: u.active and not u.share) if grupo else usuarios
        return usuarios

    @api.model
    def _cron_calcular(self, hoy=None):
        """Día 5 de los meses nones: calcula el bimestre que cerró y deja la actividad a RH."""
        hoy = hoy or fields.Date.context_today(self)
        if hoy.month % 2 == 0 or hoy.day < DIA_CALCULO:
            return False
        anio, bimestre = calc.bimestre_de(hoy)
        creados = self.browse()
        for company in self.env['res.company'].search([]):
            if self.search_count([('company_id', '=', company.id), ('anio', '=', anio),
                                  ('bimestre', '=', str(bimestre)), ('registro_patronal', 'in', (False, ''))]):
                continue
            tiene_contratos = self.env['hr.employee'].search_count(
                [('company_id', '=', company.id), ('version_id.contract_date_start', '!=', False)])
            if not tiene_contratos:
                continue
            w = self.with_company(company).create({'anio': anio, 'bimestre': str(bimestre),
                                                   'company_id': company.id})
            try:
                w.action_calcular()
            except UserError as e:
                w.message_post(body=_("No se pudo calcular: %s") % e.args[0])
            for usuario in w._responsables():
                w.activity_schedule(
                    'mail.mail_activity_data_todo', date_deadline=hoy + timedelta(days=5), user_id=usuario.id,
                    summary=_("Revisar el SDI del %s") % w.name,
                    note=_("Odoo calculó el SDI del bimestre. Revise la lista, desmarque lo que no proceda y "
                           "oprima «Aplicar»; después genere el lote del SUA e IDSE. Nada se ha aplicado."))
            creados |= w
        return creados


class ImssSdiBimestreLinea(models.Model):
    _name = 'qb.nomina.imss.sdi.bimestre.linea'
    _description = "SDI del bimestre: trabajador"
    _order = 'employee_id'

    wizard_id = fields.Many2one('qb.nomina.imss.sdi.bimestre', required=True, ondelete='cascade', index=True)
    employee_id = fields.Many2one('hr.employee', string="Trabajador", required=True)
    referencia = fields.Char(related='employee_id.registration_number', string="Referencia")
    version_id = fields.Many2one('hr.version', string="Contrato")
    registro_patronal = fields.Char(string="Reg. patronal")
    recibos = fields.Integer(string="Recibos")
    sd = fields.Float(string="SD", digits=(16, 2))
    factor = fields.Float(string="Factor", digits=(16, 6))
    variables = fields.Float(string="Variables del bimestre", digits=(16, 2))
    premios = fields.Float(string="Premios asist./punt.", digits=(16, 2))
    excedente_premios = fields.Float(string="Excedente premios", digits=(16, 2))
    despensa = fields.Float(string="Despensa", digits=(16, 2))
    excedente_despensa = fields.Float(string="Excedente despensa", digits=(16, 2))
    dias = fields.Float(string="Días", digits=(16, 0))
    sdv = fields.Float(string="SDI variable", digits=(16, 4))
    sdi_calculado = fields.Float(string="SDI calculado", digits=(16, 2))
    sdi_nuevo = fields.Float(string="SDI nuevo", digits=(16, 2))
    sdi_actual = fields.Float(string="SDI actual", digits=(16, 2))
    diferencia = fields.Float(string="Diferencia", digits=(16, 2))
    topado = fields.Boolean(string="Topado a 25 UMA")
    aplicar = fields.Boolean(string="Aplicar")
