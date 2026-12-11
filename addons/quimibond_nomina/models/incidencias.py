# -*- coding: utf-8 -*-
"""Lista de incidencias semanal (la F-P-A01-49 de RH) armada desde el checador.

Una lista por semana de nómina (lunes a domingo) con un renglón por persona de
la nómina semanal. «Generar» lee las checadas del reloj (``qb.checada``, no las
asistencias emparejadas), el horario del contrato y las ausencias aprobadas, y
llena los días, faltas, incapacidades, retardos, salidas antes, tiempo extra
según checador y prima dominical (reglas en ``incidencias_calculo.py``).

El supervisor o RH revisan y capturan lo que no sale del reloj: las horas extra
**autorizadas** (Odoo propone las del checador) y las sencillas a mano (bono
rama, pendientes de la nómina anterior). «Pasar a recibos» escribe las
incidencias en los recibos en borrador de la corrida elegida: ``FALTAS``,
``HE_DOBLE``, ``H_SENCILLA``, ``DOM``, ``HE_DIAS`` y ``FESTIVO`` (días festivos trabajados, 1.26.0).
Nunca valida ni timbra.

Las ausencias aprobadas en Odoo (incapacidad, permiso sin goce) se ven en la
lista pero **no** van al recibo como incidencia: el recibo ya las descuenta por
su entrada de trabajo (``IMSS_DISABLE``, ``DIS_ABSENCE``) y se descontarían dos
veces. Por eso ``INCAP`` no se escribe ni se borra.

El turno de cada semana sale de las checadas (``calc.inferir_turno``) con el
turno de RH de la ficha del empleado (``qb_turno``) como confirmación; si el
reloj dice otro, se usa el del reloj y se anota. Sin checadas ni turno de RH,
se mide contra el horario del contrato como antes.

Mientras la nómina siga saliendo del Excel de RH, la lista sirve para comparar
persona por persona antes de cambiar."""
import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from odoo import _, api, fields, models
from odoo.exceptions import UserError

from . import incidencias_calculo as calc
from . import movimientos_noi
from .reporte_calculo import nomina_del_recibo
from .turno_catalogo import seleccion_turnos

_logger = logging.getLogger(__name__)

PARAM_ENTRADAS = 'quimibond_nomina.incidencias_entradas'
PARAM_COMIDA_MAX = 'quimibond_nomina.incidencias_comida_max'
PARAM_PREMIO_UN_RETARDO = 'quimibond_nomina.premio_asistencia_un_retardo'   # % con un solo retardo
PARAM_CORTE = 'quimibond_nomina.incidencias_corte'     # último día que cuenta la lista: 0 lunes … 6 domingo
CORTE_DEFAULT = 2                                        # miércoles, como NOI (1.27.0)
# Quincenal desfasada (1.53.0, RH 10-dic-2026): la quincena del 1 al 15 cuenta las incidencias del 23 del mes
# anterior al 7, y la del 16 a fin de mes del 8 al 22. El parámetro es el día de corte de la primera quincena
# (1 a 15); el de la segunda es 15 días después. 15 = sin desfase (del 1 al 15 y del 16 a fin de mes).
PARAM_CORTE_QUINCENAL = 'quimibond_nomina.incidencias_corte_quincenal'
CORTE_QUINCENAL_DEFAULT = 7
# Lo que se calcula de nuevo de la semana anterior: de su corte al domingo.
CAMPOS_PENDIENTES = ('faltas', 'falta_horas', 'retardos', 'retardo_min', 'extra_horas', 'he_propuestas',
                     'dias_con_extra', 'dom_horas', 'festivos_trabajados')
TZ_DEFAULT = 'America/Mexico_City'
NOMINAS = [('semanal', "Semanal"), ('quincenal', "Quincenal Toluca"), ('cdmx', "Quincenal CDMX")]
# Lo que suman las semanas de un periodo quincenal (1.45.0).
CAMPOS_SUMA = ('horas_base', 'faltas', 'falta_horas', 'incap_dias', 'horas_sin_goce', 'retardos', 'retardo_min',
               'salidas_antes', 'salida_min', 'extra_horas', 'he_propuestas', 'dias_con_extra', 'dom_horas',
               'comida_min', 'comidas_largas', 'festivos_trabajados')
ESTADOS_CHECADA_FUERA = ('ignorada', 'sin_empleado', 'error')
MINUTOS_MARCA_REPETIDA = 2      # una asistencia a mano a menos de esto de una checada es la misma
CODIGOS_INCAPACIDAD = ('LEAVE1000', 'LEAVE1100', 'LEAVE1200')
CODIGO_SIN_GOCE = 'LEAVE90'
CODIGO_VACACIONES = 'LEAVE120'
# Incidencia del recibo → campo del renglón.
ENTRADAS_RECIBO = (
    ('FALTAS', 'faltas_dias'),
    ('HE_DOBLE', 'he_dobles'),
    ('H_SENCILLA', 'he_sencillas'),
    ('DOM', 'dom_horas'),
    ('HE_DIAS', 'he_dias'),
    ('FESTIVO', 'festivos_trabajados'),
)


class QbNominaIncidencias(models.Model):
    _name = 'qb.nomina.incidencias'
    _description = 'Lista de incidencias'
    _inherit = ['mail.thread']
    _order = 'fecha_inicio desc, id desc'

    name = fields.Char(string="Lista", compute='_compute_name', store=True)
    nomina = fields.Selection(
        NOMINAS, string="Nómina", required=True, default='semanal', tracking=True,
        help="Semanal: lunes a domingo, con corte y pendientes de la semana anterior. Quincenal Toluca (Q-) y "
             "Quincenal CDMX (C-): paga del 1 al 15 o del 16 al fin de mes y cuenta las incidencias desfasadas "
             "(del 23 del mes anterior al 7, o del 8 al 22), con las mismas reglas del checador semana por semana.")
    fecha_inicio = fields.Date(string="Desde", required=True, tracking=True,
                               default=lambda self: self._lunes(fields.Date.context_today(self)),
                               help="Semanal: el lunes. Quincenal: el 1 o el 16 (se ajusta solo).")
    fecha_fin = fields.Date(string="Hasta", compute='_compute_fecha_fin', store=True)
    company_id = fields.Many2one('res.company', string="Empresa", required=True,
                                 default=lambda self: self.env.company)
    payslip_run_id = fields.Many2one(
        'hr.payslip.run', string="Corrida de nómina", tracking=True,
        help="Corrida de la semana. Si se deja vacía, «Pasar a recibos» la crea con los recibos de la lista.")
    state = fields.Selection([('borrador', "Borrador"), ('revisada', "Revisada"), ('pasada', "Pasada a recibos")],
                             string="Estado", default='borrador', required=True, tracking=True)
    linea_ids = fields.One2many('qb.nomina.incidencias.linea', 'incidencias_id', string="Personas")
    generada_en = fields.Datetime(string="Generada el", readonly=True)
    corte = fields.Date(
        string="Corte", tracking=True,
        default=lambda self: self._corte_default(self._lunes(fields.Date.context_today(self))),
        help="Último día de la semana que paga esta lista, como el corte de NOI (miércoles). Lo que pasa del "
             "día siguiente al domingo (faltas, tiempo extra, prima dominical) se paga en la lista de la "
             "semana siguiente como «Semana anterior». Si se pone el domingo, la lista cubre la semana "
             "completa. Se ajusta solo a los días ya terminados al generar.")
    desde = fields.Date(
        string="Incidencias desde", tracking=True,
        help="Quincenal: primer día que cuentan las incidencias (faltas, retardos, tiempo extra, prima "
             "dominical), el día después del corte de la quincena anterior. Como en NOI, la quincena del 1 al 15 "
             "cuenta del 23 del mes anterior al 7 y la del 16 a fin de mes del 8 al 22. Semanal: el lunes.")
    corte_aplicado = fields.Date(
        string="Contado hasta", readonly=True,
        help="Último día que de verdad contó la lista al generarla: el corte, o ayer si se generó antes de "
             "que terminara el corte. La lista siguiente toma de nuevo lo que pasó después de este día.")
    pendientes_desde = fields.Date(
        string="Semana anterior desde", readonly=True,
        help="Primer día de la semana anterior que esta lista pagó como pendiente (el día después del corte "
             "de la lista anterior). Vacío: no hubo pendientes.")
    n_lineas = fields.Integer(string="Renglones", compute='_compute_resumen')
    n_faltas = fields.Integer(string="Faltas del periodo", compute='_compute_resumen')
    n_sin_checadas = fields.Integer(string="Personas sin checadas", compute='_compute_resumen')

    @staticmethod
    def _lunes(dia):
        return dia - timedelta(days=dia.weekday()) if dia else dia

    @classmethod
    def _inicio_periodo(cls, dia, nomina):
        """Semanal: el lunes. Quincenal: el 1 o el 16."""
        if not dia or nomina == 'semanal':
            return cls._lunes(dia)
        return dia.replace(day=1 if dia.day <= 15 else 16)

    @staticmethod
    def _fin_periodo(inicio, nomina):
        """Semanal: el domingo. Quincenal: el 15 o el último del mes."""
        if not inicio:
            return inicio
        if nomina == 'semanal':
            return inicio + timedelta(days=6)
        if inicio.day <= 15:
            return inicio.replace(day=15)
        return (inicio.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)

    @api.model
    def _dia_corte_quincenal(self):
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_CORTE_QUINCENAL)
        try:
            dia = int(valor) if valor not in (None, False, '') else CORTE_QUINCENAL_DEFAULT
        except (TypeError, ValueError):
            dia = CORTE_QUINCENAL_DEFAULT
        return min(max(dia, 1), 15)

    @api.model
    def _corte_quincena(self, inicio, nomina):
        """Último día de incidencias de la quincena que empieza en ``inicio`` (el 1 o el 16)."""
        dia = self._dia_corte_quincenal()
        if inicio.day <= 15:
            return inicio.replace(day=dia)
        if dia >= 15:
            return self._fin_periodo(inicio, nomina)
        return inicio.replace(day=dia + 15)

    @api.model
    def _desde_default(self, inicio, nomina='semanal'):
        """Primer día de incidencias: semanal, el lunes; quincenal, el día después del corte de la quincena
        anterior (23 del mes anterior o el 8)."""
        if not inicio or nomina == 'semanal':
            return inicio
        anterior = (inicio - timedelta(days=1)).replace(day=16) if inicio.day <= 15 else inicio.replace(day=1)
        return self._corte_quincena(anterior, nomina) + timedelta(days=1)

    @api.model
    def _corte_default(self, lunes, nomina='semanal'):
        if nomina != 'semanal':
            # La quincenal cuenta del corte anterior a su corte (desfasada, 1.53.0), sin pendientes.
            return lunes and self._corte_quincena(lunes, nomina)
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_CORTE)
        try:
            dia = int(valor) if valor not in (None, False, '') else CORTE_DEFAULT
        except (TypeError, ValueError):
            dia = CORTE_DEFAULT
        return lunes and lunes + timedelta(days=min(max(dia, 0), 6))

    @api.depends('fecha_inicio', 'nomina')
    def _compute_fecha_fin(self):
        for rec in self:
            rec.fecha_fin = self._fin_periodo(rec.fecha_inicio, rec.nomina or 'semanal')

    @api.depends('fecha_inicio', 'fecha_fin', 'nomina')
    def _compute_name(self):
        for rec in self:
            if not rec.fecha_inicio:
                rec.name = False
            elif rec.nomina and rec.nomina != 'semanal':
                rec.name = _("Incidencias %(n)s del %(ini)s al %(fin)s", n=dict(NOMINAS)[rec.nomina],
                             ini=rec.fecha_inicio.strftime('%d/%m'), fin=rec.fecha_fin.strftime('%d/%m/%Y'))
            else:
                rec.name = _("Incidencias del %(ini)s al %(fin)s", ini=rec.fecha_inicio.strftime('%d/%m'),
                             fin=rec.fecha_fin.strftime('%d/%m/%Y'))

    @api.depends('linea_ids.faltas', 'linea_ids.sin_checadas')
    def _compute_resumen(self):
        for rec in self:
            rec.n_lineas = len(rec.linea_ids)
            rec.n_faltas = sum(rec.linea_ids.mapped('faltas'))
            rec.n_sin_checadas = len(rec.linea_ids.filtered('sin_checadas'))

    @api.onchange('fecha_inicio', 'nomina')
    def _onchange_fecha_inicio(self):
        nomina = self.nomina or 'semanal'
        if self.fecha_inicio:
            inicio = self._inicio_periodo(self.fecha_inicio, nomina)
            if inicio != self.fecha_inicio:
                self.fecha_inicio = inicio
            self.corte = self._corte_default(self.fecha_inicio, nomina)
            self.desde = self._desde_default(self.fecha_inicio, nomina)

    @api.model_create_multi
    def create(self, vals_list):
        hoy = fields.Date.context_today(self)
        for vals in vals_list:
            nomina = vals.get('nomina') or self.env.context.get('default_nomina') or 'semanal'
            vals['nomina'] = nomina
            inicio = fields.Date.to_date(vals.get('fecha_inicio')) or hoy
            vals['fecha_inicio'] = self._inicio_periodo(inicio, nomina)
            if 'corte' not in vals or (nomina != 'semanal' and not vals.get('corte')):
                vals['corte'] = self._corte_default(vals['fecha_inicio'], nomina)
            if nomina == 'semanal' or not vals.get('desde'):
                vals['desde'] = self._desde_default(vals['fecha_inicio'], nomina)
        return super().create(vals_list)

    @api.constrains('corte', 'desde', 'fecha_inicio', 'nomina')
    def _check_corte(self):
        for rec in self:
            if not (rec.corte and rec.fecha_inicio):
                continue
            if (rec.nomina or 'semanal') == 'semanal':
                if not rec.fecha_inicio <= rec.corte <= rec.fecha_fin:
                    raise UserError(_("El corte tiene que caer entre el primero y el último día del periodo."))
                continue
            desde = rec._desde()
            if not (desde <= rec.corte <= rec.fecha_fin and rec.fecha_inicio - timedelta(days=31) <= desde):
                raise UserError(_("Quincenal: «Incidencias desde» tiene que ir antes del corte, y el corte a más "
                                  "tardar el último día de la quincena."))

    def _desde(self):
        """Primer día de incidencias de la lista (lo capturado o, si falta, el de omisión)."""
        self.ensure_one()
        return self.desde or self._desde_default(self.fecha_inicio, self.nomina or 'semanal')

    # ------------------------------------------------------------------
    # Generar
    # ------------------------------------------------------------------
    def _entradas(self):
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_ENTRADAS)
        return calc.leer_entradas(valor)

    def _comida_max(self):
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_COMIDA_MAX)
        try:
            return int(valor) if valor not in (None, False, '') else calc.COMIDA_MAX_DEFAULT
        except (TypeError, ValueError):
            return calc.COMIDA_MAX_DEFAULT

    @staticmethod
    def _sindicalizado(empleado):
        """Nómina semanal de planta: referencia ``S-`` (los empleados son ``Q-`` y ``C-``)."""
        return (empleado.sudo().registration_number or '').upper().startswith('S-')

    def _contratos(self, lunes=None):
        """Semanal: los de la semana del ``lunes``. Quincenal: los del periodo de la lista (1.45.0)."""
        self.ensure_one()
        if self.nomina and self.nomina != 'semanal' and not lunes:
            return self._contratos_periodo(self.fecha_inicio, self.fecha_fin)
        return self._contratos_semana(lunes)

    def _contratos_periodo(self, desde, hasta):
        """Un contrato vigente por persona de la nómina de la lista (quincenal Toluca o CDMX) en el periodo:
        la versión vigente al último día, de periodicidad no semanal y con la nómina de su referencia
        (``Q-`` Toluca, ``C-`` CDMX; sin prefijo, la periodicidad del contrato)."""
        self.ensure_one()
        Version = self.env['hr.version'].with_context(active_test=False)
        versiones = Version.search([
            ('company_id', '=', self.company_id.id),
            ('employee_id', '!=', False),
            ('contract_date_start', '!=', False),
            ('contract_date_start', '<=', hasta),
            '|', ('contract_date_end', '=', False), ('contract_date_end', '>=', desde),
        ], order='employee_id, date_version desc, id desc')
        por_empleado = {}
        for v in versiones:
            if v.employee_id.id in por_empleado or (v.date_version and v.date_version > hasta):
                continue
            por_empleado[v.employee_id.id] = v
        return [v for v in por_empleado.values()
                if v.schedule_pay != 'weekly'
                and nomina_del_recibo(v.employee_id.registration_number, v.schedule_pay) == self.nomina
                and (v.employee_id.active or (v.contract_date_end and v.contract_date_end >= desde))]

    def _contratos_semana(self, lunes=None):
        """Un contrato vigente por persona de la nómina semanal en la semana.

        Se toma la versión vigente al domingo de cada persona, sea cual sea su periodicidad, y solo después
        se deja fuera a quien no es semanal: quien pasó de la semanal a la quincenal (una versión quincenal
        más nueva) ya no sale en la lista aunque su versión semanal vieja siga abierta (Q-129, 25-nov-2026)."""
        self.ensure_one()
        lunes = lunes or self.fecha_inicio
        domingo = lunes + timedelta(days=6)
        Version = self.env['hr.version'].with_context(active_test=False)
        versiones = Version.search([
            ('company_id', '=', self.company_id.id),
            ('employee_id', '!=', False),
            ('contract_date_start', '!=', False),
            ('contract_date_start', '<=', domingo),
            '|', ('contract_date_end', '=', False), ('contract_date_end', '>=', lunes),
        ], order='employee_id, date_version desc, id desc')
        por_empleado = {}
        for v in versiones:
            if v.employee_id.id in por_empleado:
                continue
            if v.date_version and v.date_version > domingo:
                continue
            por_empleado[v.employee_id.id] = v
        return [v for v in por_empleado.values()
                if v.schedule_pay == 'weekly'
                and (v.employee_id.active or (v.contract_date_end and v.contract_date_end >= lunes))]

    @staticmethod
    def _programado(version):
        horas = defaultdict(float)
        for att in version.resource_calendar_id.attendance_ids:
            if att.display_type or att.day_period == 'lunch':
                continue
            horas[int(att.dayofweek)] += att.hour_to - att.hour_from
        return dict(horas)

    def _zona(self, version):
        return ZoneInfo(version.resource_calendar_id.tz or self.env.user.tz or TZ_DEFAULT)

    def _marcas(self, empleados, zona, lunes=None):
        """Checadas locales por empleado, con un día de margen a cada lado (el
        turno de noche del domingo termina el lunes)."""
        lunes = lunes or self.fecha_inicio
        desde = datetime.combine(lunes - timedelta(days=1), datetime.min.time())
        hasta = datetime.combine(lunes + timedelta(days=8), datetime.min.time())
        checadas = self.env['qb.checada'].sudo().search([
            ('employee_id', 'in', empleados.ids),
            ('state', 'not in', ESTADOS_CHECADA_FUERA),
            ('timestamp', '>=', desde), ('timestamp', '<', hasta),
        ], order='timestamp')
        marcas = defaultdict(list)
        for ch in checadas:
            local = ch.timestamp.replace(tzinfo=timezone.utc).astimezone(zona).replace(tzinfo=None)
            marcas[ch.employee_id.id].append(local)
        # Lo que RH captura a mano en Asistencias (olvidó checar) también cuenta (1.56.0, RH 11-dic-2026: la
        # asistencia del 23-nov de Q-126 no le quitaba la falta): la entrada que no puso el checador y la salida
        # que no puso el checador ni el cierre en cero.
        for emp_id, hora in self._marcas_capturadas(empleados, desde, hasta):
            local = hora.replace(tzinfo=timezone.utc).astimezone(zona).replace(tzinfo=None)
            if not any(abs((m - local).total_seconds()) < MINUTOS_MARCA_REPETIDA * 60 for m in marcas[emp_id]):
                marcas[emp_id].append(local)
        for emp_id in marcas:
            marcas[emp_id].sort()
        return marcas

    def _marcas_capturadas(self, empleados, desde, hasta):
        """``[(employee_id, hora UTC)]`` de las asistencias capturadas a mano entre ``desde`` y ``hasta``."""
        asistencias = self.env['hr.attendance'].sudo().search([
            ('employee_id', 'in', empleados.ids),
            ('check_in', '>=', desde), ('check_in', '<', hasta),
            '|', ('in_mode', '!=', 'checador'), ('out_mode', 'not in', ('checador', 'technical')),
        ])
        horas = []
        for a in asistencias:
            if a.in_mode != 'checador':
                horas.append((a.employee_id.id, a.check_in))
            # Una asistencia cerrada en cero (salida = entrada) no es salida: es una checada que quedó sola.
            if (a.check_out and a.out_mode not in ('checador', 'technical')
                    and (a.check_out - a.check_in).total_seconds() >= 60):
                horas.append((a.employee_id.id, a.check_out))
        return horas

    def _ausencias(self, empleados, programado_por_empleado, lunes=None):
        """``{employee_id: {date: (código, horas_sin_goce)}}`` de las ausencias aprobadas."""
        lunes = lunes or self.fecha_inicio
        domingo = lunes + timedelta(days=6)
        ausencias = defaultdict(dict)
        leaves = self.env['hr.leave'].sudo().search([
            ('employee_id', 'in', empleados.ids),
            ('state', '=', 'validate'),
            ('request_date_from', '<=', domingo),
            ('request_date_to', '>=', lunes),
        ])
        for leave in leaves:
            codigo_entrada = leave.holiday_status_id.work_entry_type_id.code or ''
            if codigo_entrada in CODIGOS_INCAPACIDAD:
                codigo = 'I'
            elif codigo_entrada == CODIGO_SIN_GOCE or leave.holiday_status_id.unpaid:
                codigo = calc.CODIGO_SIN_GOCE
            elif codigo_entrada == CODIGO_VACACIONES:
                codigo = 'V'
            else:
                codigo = 'P'
            dia = max(leave.request_date_from, lunes)
            fin = min(leave.request_date_to or leave.request_date_from, domingo)
            while dia <= fin:
                horas = 0.0
                if codigo == calc.CODIGO_SIN_GOCE:
                    if leave.request_unit_hours:
                        horas = leave.number_of_hours or 0.0
                    else:
                        horas = programado_por_empleado.get(leave.employee_id.id, {}).get(dia.weekday(), 0.0)
                ausencias[leave.employee_id.id][dia] = (codigo, horas)
                dia += timedelta(days=1)
        return ausencias

    def _turno_semana(self, empleado, version, marcas, ausencias, hoy, lunes=None):
        """``(código, nota)``: el turno con que se mide la semana. El del checador, con el de RH como
        confirmación; si no coinciden gana el del checador y queda la nota, salvo que RH lo tenga en «Turno
        fijo»: entonces manda el de RH. Sin checadas, el de RH."""
        rh = empleado.sudo().qb_turno or None
        codigo, _puntajes = calc.inferir_turno(
            lunes or self.fecha_inicio, marcas, ausencias, version.contract_date_start, version.contract_date_end,
            hoy, preferido=rh)
        if not codigo:
            return rh, None
        if rh and codigo != rh and empleado.sudo().qb_turno_fijo:
            # Turno fijo (1.56.0, Jose 11-dic-2026): manda el de RH. Q-91 checó dos jornadas de 12 h la semana
            # del 23-nov, el checador lo midió en el 3 (4 de 5 días) y de sus dos faltas solo contaba una.
            return rh, _("Turno %(r)s (fijo, de RH); el checador lo veía en el %(c)s", r=rh, c=codigo)
        if rh and codigo != rh:
            return codigo, _("Turno %(c)s según checador; RH lo tiene en el %(r)s", c=codigo, r=rh)
        if not rh:
            return codigo, _("Turno %(c)s según checador; RH no le tiene turno", c=codigo)
        return codigo, None

    def action_generar(self):
        for rec in self:
            if rec.state == 'pasada':
                raise UserError(_("La lista ya se pasó a los recibos. Regrésela a borrador para volver a generarla."))
            rec._generar()
        return True

    def _calcular(self, lunes, contratos, hoys, desde=None, hasta=None):
        """Corre las reglas de la semana del ``lunes`` para cada contrato, una vez por cada fecha de ``hoys``
        (los días posteriores se proyectan). ``{employee_id: (version, turno, nota_turno, [r, …])}``; el
        turno se infiere con la primera fecha."""
        self.env['qb.nomina.turno']._cargar_en_reglas()
        empleados = self.env['hr.employee'].with_context(active_test=False).browse(
            [v.employee_id.id for v in contratos])
        programado = {v.employee_id.id: self._programado(v) for v in contratos}
        zona = self._zona(contratos[0]) if contratos else ZoneInfo(TZ_DEFAULT)
        marcas = self._marcas(empleados, zona, lunes)
        ausencias = self._ausencias(empleados, programado, lunes)
        entradas = self._entradas()
        comida_max = self._comida_max()
        festivos = self.env['qb.nomina.festivo'].qb_festivos(lunes, lunes + timedelta(days=6), self.company_id)
        resultado = {}
        for version in contratos:
            emp = version.employee_id
            modo = emp.sudo().qb_modo_checada
            marcas_emp = marcas.get(emp.id, [])
            if modo == 'no_checa':
                marcas_emp = []
            elif modo == 'solo_entrada':
                marcas_emp = self._con_salida_de_jornada(emp, marcas_emp)
            turno, nota_turno = self._turno_semana(emp, version, marcas_emp,
                                                   ausencias.get(emp.id, {}), hoys[0], lunes)
            rs = [calc.calcular_semana(
                lunes, programado[emp.id], calc.marcas_hasta(marcas_emp, hoy, turno=calc.TURNOS.get(turno)),
                ausencias.get(emp.id, {}), max(filter(None, (version.contract_date_start, desde))),
                min(filter(None, (version.contract_date_end, hasta)), default=None),
                hoy, entradas, turno=turno if turno in calc.TURNOS else None,
                comida_max=comida_max, sindicalizado=self._sindicalizado(emp), festivos=festivos,
                he_fijas=bool(emp.sudo().qb_cuadrilla_id.he_fijas)) for hoy in hoys]
            for r in rs:
                self._ajustar_modo_checada(r, modo, programado[emp.id])
            resultado[emp.id] = (version, turno, nota_turno, rs)
        return resultado

    @staticmethod
    def _con_salida_de_jornada(empleado, marcas):
        """Quien solo checa entrada: su primera checada de cada día más una salida al cumplir su jornada
        (``hr.employee._qb_horas_jornada``), para que el día cuente trabajado."""
        primeras = {}
        for m in sorted(marcas):
            primeras.setdefault(m.date(), m)
        salida = []
        for dia, m in sorted(primeras.items()):
            salida += [m, m + timedelta(hours=empleado.sudo()._qb_horas_jornada(dia))]
        return salida

    @staticmethod
    def _ajustar_modo_checada(r, modo, programado):
        """«Cómo checa» de la ficha: quien no checa no tiene faltas, retardos ni extra por checador (las
        faltas van como ausencias); a quien solo checa entrada no se le mide la salida ni el tiempo extra."""
        if modo == 'no_checa':
            r['sin_checadas'] = False
            r['dias'] = [calc._fmt(programado.get(i, 0.0)) if d == '?' else d for i, d in enumerate(r['dias'])]
            r['notas'] = [n for n in r['notas'] if not n.startswith('Sin checadas')]
            r['notas'].insert(0, 'No checa (ficha del empleado): se paga su horario; faltas solo como ausencias')
        elif modo == 'solo_entrada':
            r.update({'salidas_antes': 0, 'salida_min': 0, 'extra_horas': 0.0, 'he_propuestas': 0,
                      'dias_con_extra': 0})
            r['notas'] = [n for n in r['notas']
                          if not any(t in n for t in ('extra', ' HE', 'salida antes'))]
            r['notas'].insert(0, 'Solo checa entrada (ficha del empleado): sin tiempo extra ni salidas antes')

    def _calcular_periodo(self, contratos, hoy):
        """Quincenal (1.45.0): las reglas de la semanal, semana por semana (lunes a domingo) de las que tocan
        el periodo de incidencias (desde 1.53.0 desfasado: de «Incidencias desde» al corte), contando solo esos
        días (el contrato se recorta a sus fechas), y sumadas. El
        tope de 9 HE dobles y el de prima dominical siguen siendo por semana. Mismo formato que
        ``_calcular``, con ``dias_periodo`` (los días con algo que anotar) en lugar de las columnas Lu–Do."""
        self.ensure_one()
        resultado = {}
        desde, hasta = self._desde(), self.corte or self._corte_default(self.fecha_inicio, self.nomina)
        lunes = self._lunes(desde)
        while lunes <= hasta:
            semana = self._calcular(lunes, contratos, [hoy], desde=desde, hasta=hasta)
            for emp_id, (version, turno, nota_turno, (r,)) in semana.items():
                if emp_id not in resultado:
                    total = {c: 0 for c in CAMPOS_SUMA}
                    total.update({'dias': [''] * 7, 'dias_periodo': [], 'notas': [], 'sin_checadas': True,
                                  'proyectado': False, 'turnos': []})
                    resultado[emp_id] = (version, turno, None, total)
                total = resultado[emp_id][3]
                for c in CAMPOS_SUMA:
                    total[c] += r[c]
                total['sin_checadas'] = total['sin_checadas'] and r['sin_checadas']
                total['proyectado'] = total['proyectado'] or r['proyectado']
                if turno and turno not in total['turnos']:
                    total['turnos'].append(turno)
                for i, codigo in enumerate(r['dias']):
                    dia = lunes + timedelta(days=i)
                    if not (desde <= dia <= hasta) or not codigo or codigo == '—':
                        continue
                    # Las horas trabajadas no se anotan; sí la falta («0») y las letras (I, V, P, SG, F, ?).
                    # Con el mes, porque el periodo desfasado cruza meses (23/11 … 07/12).
                    if codigo == '0':
                        total['dias_periodo'].append(_("%s falta", dia.strftime('%d/%m')))
                    elif not codigo.replace('.', '', 1).isdigit():
                        total['dias_periodo'].append('%s %s' % (dia.strftime('%d/%m'), codigo))
                prefijo = _("Sem. %s: ", lunes.strftime('%d/%m'))
                total['notas'] += [prefijo + n for n in ([nota_turno] if nota_turno else []) + r['notas']
                                   if not n.startswith('Sin checadas')]
            lunes += timedelta(days=7)
        salida = {}
        for emp_id, (version, turno, _nota, total) in resultado.items():
            total['extra_horas'] = round(total['extra_horas'], 2)
            total['dias_periodo'] = ', '.join(total['dias_periodo'])
            if total['sin_checadas']:
                total['notas'].insert(0, _("Sin checadas en el periodo: no se marcan faltas"))
            nota = None
            if len(total['turnos']) > 1:
                nota = _("Turnos del periodo: %s", ', '.join(total['turnos']))
            salida[emp_id] = (version, total['turnos'][-1] if total['turnos'] else turno, nota, (total,))
        return salida

    def _corte_anterior(self):
        """Último día de la semana anterior que ya pagó su lista: lo que contó de verdad la lista anterior
        (``corte_aplicado``) o, si no hay lista o es de antes de 1.27.0, el corte por omisión (miércoles)."""
        self.ensure_one()
        lunes_ant = self.fecha_inicio - timedelta(days=7)
        anteriores = self.search([('fecha_inicio', '=', lunes_ant), ('company_id', '=', self.company_id.id),
                                  ('nomina', '=', 'semanal'),
                                  ('id', '!=', self.id), ('corte_aplicado', '!=', False)], order='id desc')
        # Manda la que se pasó a recibos, luego la revisada, luego la más nueva.
        orden = {'pasada': 0, 'revisada': 1, 'borrador': 2}
        anterior = min(anteriores, key=lambda l: orden.get(l.state, 3), default=None)
        return anterior.corte_aplicado if anterior else self._corte_default(lunes_ant)

    def _pendientes(self, hoy):
        """Lo de la semana anterior que su lista no alcanzó a contar (del día después de su corte al domingo):
        las reglas de esa semana completa menos las de esa semana hasta su corte. ``(desde, {employee_id:
        {campo: valor, 'notas': [...]}})``."""
        lunes_ant = self.fecha_inicio - timedelta(days=7)
        domingo_ant = lunes_ant + timedelta(days=6)
        corte_ant = self._corte_anterior()
        if not corte_ant or corte_ant >= domingo_ant:
            return False, {}
        contratos = self._contratos(lunes_ant)
        completo = min(domingo_ant, hoy)
        calculos = self._calcular(lunes_ant, contratos, [completo, corte_ant])
        pendientes = {}
        for emp_id, (_version, _turno, _nota, (r_total, r_corte)) in calculos.items():
            p = {c: max(0, r_total[c] - r_corte[c]) for c in CAMPOS_PENDIENTES}
            vistas = set(r_corte['notas'])
            p['notas'] = [n for n in r_total['notas'] if n not in vistas and not n.startswith('Sin checadas')]
            if any(p[c] for c in CAMPOS_PENDIENTES) or p['notas']:
                pendientes[emp_id] = p
        return corte_ant + timedelta(days=1), pendientes

    def _generar(self):
        self.ensure_one()
        hoy = fields.Date.context_today(self)
        corte = self.corte or self._corte_default(self.fecha_inicio, self.nomina or 'semanal')
        desde = self._desde()
        # Solo cuentan los días ya terminados: un día en curso se proyecta y lo toma la lista siguiente.
        corte_aplicado = max(min(corte, hoy - timedelta(days=1)), desde - timedelta(days=1))
        contratos = self._contratos()
        if self.nomina and self.nomina != 'semanal':
            calculos = self._calcular_periodo(contratos, corte_aplicado)
            desde_ant, pendientes = False, {}
        else:
            calculos = self._calcular(self.fecha_inicio, contratos, [corte_aplicado])
            desde_ant, pendientes = self._pendientes(hoy)
        previas = {l.employee_id.id: l for l in self.linea_ids}
        vistos = set()
        Linea = self.env['qb.nomina.incidencias.linea']
        for version in contratos:
            emp = version.employee_id
            _v, turno, nota_turno, (r,) = calculos[emp.id]
            if nota_turno:
                r['notas'].insert(0, nota_turno)
            ant = pendientes.get(emp.id, {})
            if ant:
                partes = []
                if ant['faltas']:
                    partes.append(_("%s falta(s)", ant['faltas']))
                if ant['he_propuestas']:
                    partes.append(_("%s HE", ant['he_propuestas']))
                if ant['dom_horas']:
                    partes.append(_("%s h de prima dominical", calc._fmt(ant['dom_horas'])))
                if ant['festivos_trabajados']:
                    partes.append(_("%s festivo(s) trabajado(s)", ant['festivos_trabajados']))
                if ant['retardos']:
                    partes.append(_("%s retardo(s)", ant['retardos']))
                encabezado = _("Semana anterior (del %(d)s al domingo)%(p)s",
                               d=desde_ant.strftime('%d/%m'), p=(': ' + ', '.join(partes)) if partes else '')
                r['notas'] += [encabezado] + ['  ' + n for n in ant['notas']]
            vals = {
                'version_id': version.id, 'turno': turno or False, 'turno_rh': emp.sudo().qb_turno or False,
                'dia_0': r['dias'][0], 'dia_1': r['dias'][1], 'dia_2': r['dias'][2], 'dia_3': r['dias'][3],
                'dia_4': r['dias'][4], 'dia_5': r['dias'][5], 'dia_6': r['dias'][6],
                'dias_periodo': r.get('dias_periodo') or False,
                'horas_base': r['horas_base'],
                'faltas': r['faltas'] + ant.get('faltas', 0),
                'falta_horas': r['falta_horas'] + ant.get('falta_horas', 0.0),
                'incap_dias': r['incap_dias'], 'horas_sin_goce': r['horas_sin_goce'],
                'retardos': r['retardos'] + ant.get('retardos', 0),
                'retardo_min': r['retardo_min'] + ant.get('retardo_min', 0),
                'salidas_antes': r['salidas_antes'], 'salida_min': r['salida_min'],
                'extra_checador': round(r['extra_horas'] + ant.get('extra_horas', 0.0), 2),
                'he_propuestas': r['he_propuestas'] + ant.get('he_propuestas', 0),
                'dias_con_extra': r['dias_con_extra'] + ant.get('dias_con_extra', 0),
                'dom_horas': r['dom_horas'] + ant.get('dom_horas', 0.0),
                'comida_min': r['comida_min'], 'comidas_largas': r['comidas_largas'],
                'sin_checadas': r['sin_checadas'], 'proyectado': r['proyectado'],
                'festivos_trabajados': r['festivos_trabajados'] + ant.get('festivos_trabajados', 0),
                'ant_faltas': ant.get('faltas', 0), 'ant_he': ant.get('he_propuestas', 0),
                'ant_dom': ant.get('dom_horas', 0.0), 'ant_festivos': ant.get('festivos_trabajados', 0),
                'observaciones': '\n'.join(r['notas']) or False,
            }
            linea = previas.get(emp.id)
            if linea:
                # Lo que capturó el supervisor no se pisa; solo se propone si sigue igual a la propuesta anterior.
                if linea.he_autorizadas == linea.he_propuestas:
                    vals['he_autorizadas'] = vals['he_propuestas']
                linea.write(vals)
            else:
                vals.update({'incidencias_id': self.id, 'employee_id': emp.id,
                             'he_autorizadas': vals['he_propuestas']})
                Linea.create(vals)
            vistos.add(emp.id)
        (self.linea_ids.filtered(lambda l: l.employee_id.id not in vistos)).unlink()
        sin_renglon = [e for e in pendientes if e not in vistos]
        self.write({'generada_en': fields.Datetime.now(), 'corte_aplicado': corte_aplicado,
                    'pendientes_desde': desde_ant if pendientes else False})
        cuerpo = _("Generada desde el checador (%(nom)s): %(n)s personas, %(f)s faltas, %(s)s sin checadas. "
                   "Cuenta del %(i)s al %(c)s.",
                   nom=dict(NOMINAS).get(self.nomina or 'semanal'),
                   n=len(contratos), f=sum(self.linea_ids.mapped('faltas')),
                   s=len(self.linea_ids.filtered('sin_checadas')),
                   i=desde.strftime('%d/%m'), c=corte_aplicado.strftime('%d/%m'))
        if self.nomina != 'semanal' and corte_aplicado < corte:
            cuerpo += ' ' + _("Todavía no termina el %(c)s: los días que faltan salen proyectados, sin faltas. "
                              "Vuelva a generarla después del corte.", c=corte.strftime('%d/%m'))
        if pendientes:
            cuerpo += ' ' + _("Más lo de la semana anterior del %(d)s al domingo (%(n)s personas).",
                              d=desde_ant.strftime('%d/%m'), n=len(pendientes) - len(sin_renglon))
        if sin_renglon:
            nombres = self.env['hr.employee'].with_context(active_test=False).browse(sin_renglon).mapped('name')
            cuerpo += ' ' + _("Con pendientes de la semana anterior pero ya sin contrato semanal: %s.",
                              ', '.join(nombres))
        self.message_post(body=cuerpo)

    # ------------------------------------------------------------------
    # Estados y recibos
    # ------------------------------------------------------------------
    def action_importar_movimientos(self):
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window', 'name': _("Vales de despensa y movimientos"),
            'res_model': 'qb.nomina.incidencias.importar', 'view_mode': 'form', 'target': 'new',
            'context': {'default_incidencias_id': self.id},
        }

    def action_revisada(self):
        self.write({'state': 'revisada'})

    def action_borrador(self):
        self.write({'state': 'borrador'})

    def _preparar_recibos(self):
        """Deja la corrida lista antes de escribir las incidencias: la crea si la lista no tiene, crea el recibo
        de quien está en la lista y no lo tiene, y pone en cada recibo en borrador la versión del contrato
        vigente en la semana (un aumento capturado después de armar la corrida dejaba el recibo con la versión
        vieja, sin días trabajados y con básico en cero; semana 50, 2-dic-2026). Devuelve los recibos nuevos."""
        self.ensure_one()
        if not self.payslip_run_id:
            semanal = (self.nomina or 'semanal') == 'semanal'
            nombre = (_("Semana del %(ini)s al %(fin)s", ini=self.fecha_inicio.strftime('%d/%m'),
                        fin=self.fecha_fin.strftime('%d/%m/%Y')) if semanal else
                      _("%(n)s del %(ini)s al %(fin)s", n=dict(NOMINAS)[self.nomina],
                        ini=self.fecha_inicio.strftime('%d/%m'), fin=self.fecha_fin.strftime('%d/%m/%Y')))
            self.payslip_run_id = self.env['hr.payslip.run'].create({
                'name': nombre, 'date_start': self.fecha_inicio, 'date_end': self.fecha_fin,
                'company_id': self.company_id.id, 'schedule_pay': 'weekly' if semanal else 'bi-weekly',
            })
        corrida = self.payslip_run_id
        vigente = {v.employee_id.id: v for v in self._contratos()}
        recibos = corrida.slip_ids.filtered(lambda s: s.state in ('draft', 'verify'))
        for recibo in recibos:
            version = vigente.get(recibo.employee_id.id)
            if version and recibo.version_id != version:
                nombre = recibo.name
                recibo.version_id = version
                recibo.name = nombre        # cambiar la versión le recalcula el nombre
        con_recibo = set(corrida.slip_ids.filtered(lambda s: s.state != 'cancel').employee_id.ids)
        vals = []
        for linea in self.linea_ids:
            emp = linea.employee_id
            version = vigente.get(emp.id) or linea.version_id
            if emp.id in con_recibo or not version:
                continue
            estructura = version.structure_type_id.default_struct_id
            vals.append({
                'name': _("%(corrida)s - %(nombre)s", corrida=corrida.name, nombre=emp.name),
                'employee_id': emp.id, 'version_id': version.id,
                'struct_id': estructura.id or False,
                'date_from': corrida.date_start or self.fecha_inicio,
                'date_to': corrida.date_end or self.fecha_fin,
                'payslip_run_id': corrida.id, 'company_id': self.company_id.id,
            })
            con_recibo.add(emp.id)
        return self.env['hr.payslip'].create(vals) if vals else self.env['hr.payslip']

    def action_pasar_a_recibos(self):
        self.ensure_one()
        nuevos = self._preparar_recibos()
        tipos = self.env['hr.payslip.input.type'].search([('code', 'in', [c for c, _f in ENTRADAS_RECIBO])])
        tipo_por_codigo = {t.code: t for t in tipos}
        faltan = [c for c, _f in ENTRADAS_RECIBO if c not in tipo_por_codigo]
        if faltan:
            raise UserError(_("Faltan los tipos de incidencia del recibo: %s", ', '.join(faltan)))
        tipo_vales = self.env['hr.payslip.input.type']
        if any(self.linea_ids.mapped('vales')):
            tipo_vales = self.env['hr.payslip.input.type'].search([('code', '=', 'VALES')], limit=1)
            if not tipo_vales:
                raise UserError(_("Falta el tipo de incidencia del recibo VALES (vales de despensa)."))
        recibos = self.payslip_run_id.slip_ids.filtered(lambda s: s.state in ('draft', 'verify'))
        por_empleado = {s.employee_id.id: s for s in recibos}
        pasados, sin_recibo = 0, []
        for linea in self.linea_ids:
            recibo = por_empleado.get(linea.employee_id.id)
            if not recibo:
                sin_recibo.append(linea.employee_id.name)
                continue
            recibo.input_line_ids.filtered(lambda i: i.input_type_id in tipos).unlink()
            nuevas = []
            for codigo, campo in ENTRADAS_RECIBO:
                valor = linea[campo]
                if valor:
                    nuevas.append({'payslip_id': recibo.id, 'input_type_id': tipo_por_codigo[codigo].id,
                                   'amount': valor})
            if linea.vales:
                # Los vales se pueden capturar también en el recibo: en cero, la lista no los toca.
                recibo.input_line_ids.filtered(lambda i: i.input_type_id == tipo_vales).unlink()
                nuevas.append({'payslip_id': recibo.id, 'input_type_id': tipo_vales.id, 'amount': linea.vales})
            if nuevas:
                self.env['hr.payslip.input'].create(nuevas)
            pasados += 1
        if sin_recibo:
            raise UserError(_("Estas personas de la lista no tienen recibo en borrador en la corrida (¿recibo ya "
                              "validado o sin contrato?): %s. No se pasó nada.", ', '.join(sin_recibo)))
        recibos.compute_sheet()
        en_cero = recibos.filtered(
            lambda s: s.employee_id.id in set(self.linea_ids.employee_id.ids) and s.basic_wage <= 0)
        if en_cero:
            raise UserError(_("Estos recibos salen con salario básico en cero; revise su contrato (versión, "
                              "horario, fechas) antes de pasar las incidencias: %s. No se pasó nada.",
                              ', '.join(en_cero.employee_id.mapped('name'))))
        self.state = 'pasada'
        cuerpo = _("Pasada a %(n)s recibos de %(run)s.", n=pasados, run=self.payslip_run_id.display_name)
        con_vales = self.linea_ids.filtered('vales')
        if con_vales:
            cuerpo += ' ' + _("Vales de despensa a %(n)s personas por %(t)s.", n=len(con_vales),
                              t='{:,.2f}'.format(sum(con_vales.mapped('vales'))))
        if nuevos:
            cuerpo += ' ' + _("Se crearon %s recibos que faltaban en la corrida.", len(nuevos))
        self.message_post(body=cuerpo)
        self.payslip_run_id.message_post(body=_("Incidencias tomadas de «%s».", self.display_name))
        return True

    # ------------------------------------------------------------------
    # Premio de asistencia del mes
    # ------------------------------------------------------------------
    @api.model
    def _lunes_del_mes(self, mes):
        """Los lunes de las semanas que paga el mes: las de viernes (día de pago) dentro del mes, como
        ``_qb_nomina_periodos_del_mes``."""
        inicio = mes.replace(day=1)
        fin = (inicio + timedelta(days=32)).replace(day=1)
        viernes = inicio + timedelta(days=(4 - inicio.weekday()) % 7)
        lunes = []
        while viernes < fin:
            lunes.append(viernes - timedelta(days=4))
            viernes += timedelta(days=7)
        return lunes

    @api.model
    def qb_premio_asistencia_mes(self, mes, employee_ids=None):
        """Premio de asistencia de un mes desde las listas semanales: faltas y retardos de las semanas
        que paga el mes y el porcentaje del Contrato Colectivo. Devuelve ``{'faltan': [lunes sin lista],
        'personas': {employee_id: {'pct', 'faltas', 'retardos', 'semanas', 'sin_checadas'}}}``; ``pct``
        es None si alguna semana salió sin checadas (no hay con qué calificar)."""
        mes = fields.Date.to_date(mes)
        lunes = self._lunes_del_mes(mes)
        listas = self.search([('fecha_inicio', 'in', lunes), ('company_id', '=', self.env.company.id),
                              ('nomina', '=', 'semanal')],
                             order='fecha_inicio, id desc')
        por_semana = {}
        for lista in listas:
            por_semana.setdefault(lista.fecha_inicio, lista)
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_PREMIO_UN_RETARDO)
        try:
            un_retardo = float(valor) if valor else 4.5
        except ValueError:
            un_retardo = 4.5
        personas = {}
        for lista in por_semana.values():
            for linea in lista.linea_ids:
                if employee_ids is not None and linea.employee_id.id not in employee_ids:
                    continue
                p = personas.setdefault(linea.employee_id.id, {'faltas': 0, 'retardos': 0, 'semanas': 0,
                                                               'sin_checadas': 0})
                p['faltas'] += linea.faltas
                p['retardos'] += linea.retardos
                p['semanas'] += 1
                p['sin_checadas'] += 1 if linea.sin_checadas else 0
        for p in personas.values():
            p['pct'] = None if p['sin_checadas'] else calc.premio_asistencia(p['faltas'], p['retardos'], un_retardo)
        return {'faltan': [d for d in lunes if d not in por_semana], 'personas': personas}

    # ------------------------------------------------------------------
    # Menú
    # ------------------------------------------------------------------
    MENU_XMLID = 'quimibond_nomina.menu_qb_nomina_incidencias'

    @api.model
    def qb_nomina_colgar_menu_incidencias(self):
        """Cuelga «Incidencias semanales» de la raíz de la app de Nómina, como el
        menú «IMSS» (``qb_nomina_colgar_menu_imss``)."""
        menu = self.env.ref(self.MENU_XMLID, raise_if_not_found=False)
        if not menu:
            return False
        Menu = self.env['ir.ui.menu'].sudo().with_context(active_test=False)
        icono = self.env['qb.nomina.rule.sentinel'].PAYROLL_APP_ICON
        root = Menu.search([('parent_id', '=', False), ('web_icon', '=', icono)], limit=1)
        if not root:
            menu.sudo().write({'active': False})
            return False
        menu.sudo().write({'parent_id': root.id, 'active': True})
        return True


class QbNominaIncidenciasLinea(models.Model):
    _name = 'qb.nomina.incidencias.linea'
    _description = 'Renglón de la lista de incidencias'
    _order = 'registro_orden, employee_id'

    incidencias_id = fields.Many2one('qb.nomina.incidencias', string="Lista de incidencias", required=True,
                                     ondelete='cascade', index=True)
    employee_id = fields.Many2one('hr.employee', string="Persona", required=True, index=True)
    version_id = fields.Many2one('hr.version', string="Contrato")
    registro = fields.Char(string="Referencia", related='employee_id.registration_number', store=True)
    registro_orden = fields.Char(string="Orden de la referencia", compute='_compute_registro_orden', store=True,
                                 index=True,
                                 help="S-000002 para S-2: ordena la Referencia por número (S-1, S-2… y no S-1, "
                                      "S-111, S-12).")
    nomina = fields.Selection(related='incidencias_id.nomina', string="Nómina", store=True)
    periodicidad = fields.Selection([('semanal', "Semanal"), ('quincenal', "Quincenal")], string="Periodicidad",
                                    compute='_compute_sede', store=True)
    sede = fields.Selection([('toluca', "Toluca"), ('mexico', "México")], string="Sede",
                            compute='_compute_sede', store=True,
                            help="Toluca: semanal (S-) y quincenal de Toluca (Q-). México: quincenal CDMX (C-).")
    dias_periodo = fields.Char(string="Días con incidencia",
                               help="Quincenal: día del mes y lo que se anotó (F festivo, I incapacidad, V "
                                    "vacaciones, X falta…).")
    department_id = fields.Many2one(related='employee_id.department_id', string="Área", store=True)
    turno = fields.Selection(seleccion_turnos, string="Turno de la semana",
                             help="Con el que se midieron faltas, retardos y tiempo extra: el que reconoce el "
                                  "checador, con el de RH como confirmación. Vacío: contra el horario del contrato.")
    turno_rh = fields.Selection(seleccion_turnos, string="Turno según RH",
                                help="El de la ficha del empleado al generar la lista.")
    dia_0 = fields.Char(string="Lu")
    dia_1 = fields.Char(string="Ma")
    dia_2 = fields.Char(string="Mi")
    dia_3 = fields.Char(string="Ju")
    dia_4 = fields.Char(string="Vi")
    dia_5 = fields.Char(string="Sa")
    dia_6 = fields.Char(string="Do")
    horas_base = fields.Float(string="Horas", digits=(6, 1))
    faltas = fields.Integer(string="Faltas")
    falta_horas = fields.Float(string="Horas de falta", digits=(6, 1),
                               help="Horas no trabajadas por falta: el día más 2 horas de lunes a jueves.")
    faltas_dias = fields.Float(string="Faltas (días)", compute='_compute_recibo', store=True, digits=(6, 4),
                               help="Horas de falta entre 8, como NOI. Va a la incidencia FALTAS. Los permisos sin "
                                    "goce no: el recibo ya los descuenta por la ausencia de Odoo.")
    incap_dias = fields.Integer(string="Incapacidad (días)",
                                help="De las ausencias aprobadas. No va al recibo: Odoo ya la descuenta (IMSS_DISABLE).")
    horas_sin_goce = fields.Float(string="Sin goce (h)", digits=(6, 1),
                                  help="De las ausencias aprobadas. No va al recibo: Odoo ya lo descuenta (DIS_ABSENCE).")
    retardos = fields.Integer(string="Retardos")
    retardo_min = fields.Integer(string="Minutos de retardo")
    salidas_antes = fields.Integer(string="Salidas antes")
    salida_min = fields.Integer(string="Minutos de salida antes")
    extra_checador = fields.Float(string="Extra según checador (h)", digits=(6, 2))
    he_propuestas = fields.Integer(string="HE propuestas")
    he_autorizadas = fields.Integer(string="HE autorizadas",
                                    help="Las que autoriza el supervisor. Odoo propone las horas completas del checador.")
    sencillas_extra = fields.Float(string="Sencillas a mano", digits=(6, 1),
                                   help="Bono rama y horas pendientes de la nómina anterior.")
    he_dobles = fields.Float(string="HE dobles", compute='_compute_recibo', store=True, digits=(6, 1))
    he_sencillas = fields.Float(string="HE sencillas", compute='_compute_recibo', store=True, digits=(6, 1))
    dias_con_extra = fields.Integer(string="Días con extra")
    he_dias = fields.Integer(string="Días con tiempo extra", compute='_compute_recibo', store=True)
    dom_horas = fields.Float(string="Prima dominical (h)", digits=(6, 1))
    comida_min = fields.Integer(string="Comida (min)",
                                help="Minutos de comida de la semana según el checador (salida y regreso de comer). "
                                     "Solo se anota: no se descuenta.")
    comidas_largas = fields.Integer(string="Comidas largas",
                                    help="Días en que la comida pasó de lo permitido: sindicalizados 30 minutos en jornadas de 10 "
                                         "horas y 45 en las de 12; empleados el parámetro "
                                         "quimibond_nomina.incidencias_comida_max (60 si no está).")
    ant_faltas = fields.Integer(string="Faltas sem. anterior",
                                help="Ya incluidas en «Faltas»: las de la semana anterior después de su corte.")
    ant_he = fields.Integer(string="HE sem. anterior",
                            help="Ya incluidas en «HE propuestas»: las de la semana anterior después de su corte.")
    ant_dom = fields.Float(string="Prima dominical sem. anterior (h)", digits=(6, 1),
                           help="Ya incluida en «Prima dominical»: la de la semana anterior después de su corte.")
    ant_festivos = fields.Integer(string="Festivos sem. anterior",
                                  help="Ya incluidos en «Festivos trabajados».")
    festivos_trabajados = fields.Integer(
        string="Festivos trabajados",
        help="Días de descanso obligatorio (calendario de festivos) que la persona trabajó: se pagan con "
             "salario doble además del día (art. 75 LFT). Pasan al recibo como la entrada FESTIVO (días).")
    vales = fields.Float(
        string="Vales de despensa", digits=(10, 2),
        help="Importe de vales de despensa de este periodo (P014 en NOI). «Pasar a recibos» lo escribe en la "
             "entrada VALES del recibo. En cero no se toca lo que ya tenga el recibo. Se captura aquí, con "
             "«Importar movimientos» (plantilla de NOI) o con el mismo importe a todos.")
    sin_checadas = fields.Boolean(string="Sin checadas")
    proyectado = fields.Boolean(string="Con días proyectados")
    observaciones = fields.Text(string="Observaciones")

    @api.depends('registro')
    def _compute_registro_orden(self):
        for linea in self:
            linea.registro_orden = movimientos_noi.orden_referencia(linea.registro)

    def _order_field_to_sql(self, alias, field_name, *args, **kwargs):
        # Ordenar por «Referencia» (también con clic en la columna) usa el orden numérico.
        if field_name == 'registro':
            field_name = 'registro_orden'
        return super()._order_field_to_sql(alias, field_name, *args, **kwargs)

    @api.depends('nomina')
    def _compute_sede(self):
        for linea in self:
            nomina = linea.nomina or 'semanal'
            linea.periodicidad = 'semanal' if nomina == 'semanal' else 'quincenal'
            linea.sede = 'mexico' if nomina == 'cdmx' else 'toluca'

    @api.depends('falta_horas', 'he_autorizadas', 'sencillas_extra', 'dias_con_extra')
    def _compute_recibo(self):
        for linea in self:
            linea.faltas_dias = round((linea.falta_horas or 0.0) / 8.0, 4)
            dobles, sencillas = calc.repartir_horas_extra(linea.he_autorizadas, linea.sencillas_extra)
            linea.he_dobles = dobles
            linea.he_sencillas = sencillas
            linea.he_dias = min(linea.dias_con_extra, 3 * max(int(dobles), 0)) if dobles else 0
