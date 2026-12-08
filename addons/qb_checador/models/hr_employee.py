# -*- coding: utf-8 -*-
import re

from odoo import api, fields, models

PARAM_DIGITOS = 'qb_checador.digito_por_nomina'
DIGITOS_DEFAULT = 'S:1,Q:2,C:3'
MODOS_CHECADA = [
    ('completo', "Entrada y salida"),
    ('solo_entrada', "Solo entrada"),
    ('no_checa', "No checa"),
]


class HrEmployee(models.Model):
    _inherit = 'hr.employee'

    qb_checador_pin = fields.Char(
        string="Usuario en el checador", groups="hr.group_hr_user", copy=False,
        help="El número con el que el empleado está dado de alta en los relojes ZKTeco. Odoo lo pone al sincronizar "
             "usuarios: un dígito por nómina y el número de nómina a tres cifras (S-4 → 1004, Q-109 → 2109, "
             "C-26 → 3026). Si cambia, Odoo borra el número viejo de los relojes y da de alta el nuevo con sus "
             "huellas.")
    qb_checador_equipo_ids = fields.Many2many(
        'qb.checador.equipo', 'qb_checador_equipo_employee_rel', 'employee_id', 'equipo_id',
        string="Relojes donde checa", groups="hr.group_hr_user", copy=False,
        domain=[('marca', '=', 'zkteco'), ('sincronizar_usuarios', '=', True)],
        help="Los relojes en los que esta persona puede checar: Odoo la da de alta y le manda sus huellas solo "
             "ahí, y la borra de los demás (en otro reloj no la reconoce). Vacío: todos los relojes que "
             "sincronizan su nómina.")

    qb_modo_checada = fields.Selection(
        MODOS_CHECADA, string="Cómo checa", required=True, default='completo', groups="hr.group_hr_user",
        tracking=True,
        help="Entrada y salida: el checador arma la asistencia con la primera y la última checada del turno. "
             "Solo entrada (vendedores que salen a ruta): la primera checada del día abre la asistencia y Odoo "
             "la cierra sola al cumplir su jornada (las horas del día de su horario; con horario flexible, sus "
             "horas por día); no queda huérfana ni da tiempo extra. No checa: no se le esperan checadas; la "
             "lista de incidencias no le marca faltas, retardos ni tiempo extra (las faltas van como "
             "ausencias).")

    # ------------------------------------------------------------------
    def _qb_horas_jornada(self, dia):
        """Horas de la jornada del empleado el ``dia`` (fecha local), para cerrar la asistencia de quien solo
        checa entrada: del principio al fin del día en su horario (la comida dentro), y con horario flexible
        o en un día que su horario no trae, sus horas por día. 8 si no tiene horario."""
        self.ensure_one()
        cal = self.resource_calendar_id
        if not cal:
            return 8.0
        if not cal.flexible_hours:
            del_dia = cal.attendance_ids.filtered(
                lambda a: not a.display_type and a.dayofweek == str(dia.weekday())
                and (not a.date_from or a.date_from <= dia) and (not a.date_to or a.date_to >= dia))
            if del_dia:
                return max(del_dia.mapped('hour_to')) - min(del_dia.mapped('hour_from'))
        return cal.hours_per_day or 8.0

    @api.model
    def _qb_digitos_por_nomina(self):
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_DIGITOS) or DIGITOS_DEFAULT
        salida = {}
        for par in valor.split(','):
            prefijo, _sep, digito = par.partition(':')
            if prefijo.strip() and digito.strip().isdigit():
                salida[prefijo.strip().upper()] = digito.strip()
        return salida

    def _qb_numero_checador(self):
        """El número de checador que le toca por su Referencia (S-4 → 1004), o '' si no se puede armar."""
        self.ensure_one()
        if 'registration_number' not in self._fields:
            return ''
        m = re.match(r'^\s*([A-Za-z]+)\s*-?\s*0*(\d{1,3})\s*$', self.registration_number or '')
        if not m:
            return ''
        digito = self._qb_digitos_por_nomina().get(m.group(1).upper())
        return '%s%03d' % (digito, int(m.group(2))) if digito else ''

    @api.model
    def _qb_referencia_de_numero(self, numero):
        """Al revés: 1004 → 'S-4'. None si el número no tiene la forma de 4 dígitos con dígito de nómina."""
        m = re.match(r'^([1-9])(\d{3})$', (numero or '').strip())
        if not m or int(m.group(2)) == 0:
            return None
        prefijo = {d: p for p, d in self._qb_digitos_por_nomina().items()}.get(m.group(1))
        return '%s-%d' % (prefijo, int(m.group(2))) if prefijo else None

    def _qb_asignar_numero_checador(self):
        """Pone a cada empleado el número que le toca por su Referencia (si cambia, ``write`` avisa a los relojes)."""
        for emp in self.sudo():
            numero = emp._qb_numero_checador()
            if numero and emp.qb_checador_pin != numero:
                emp.qb_checador_pin = numero

    # ------------------------------------------------------------------
    @api.model_create_multi
    def create(self, vals_list):
        empleados = super().create(vals_list)
        # Ingreso nuevo con Referencia (S-…, Q-…): recibe su número y entra solo a los relojes que sincronizan.
        empleados.sudo().filtered('active')._qb_asignar_numero_checador()
        return empleados

    def write(self, vals):
        anteriores = {}
        relojes_antes = {}
        if 'qb_checador_equipo_ids' in vals:
            Equipo = self.env['qb.checador.equipo'].sudo()
            relojes_antes = {e.id: Equipo._relojes_que_sincronizan(e) for e in self.sudo()}
        if 'qb_checador_pin' in vals or 'active' in vals:
            anteriores = {e.id: (e.sudo().qb_checador_pin, e.active) for e in self}
        res = super().write(vals)
        if anteriores:
            self._qb_avisar_relojes(anteriores)
        if 'registration_number' in vals:
            # Cambió de nómina (S-4 → Q-12) o se le puso Referencia: su número de checador cambia y los
            # relojes se enteran.
            self.sudo().filtered('active')._qb_asignar_numero_checador()
        if relojes_antes:
            self._qb_reasignar_relojes(relojes_antes)
        if vals.get('qb_modo_checada') == 'solo_entrada':
            # Lo que el checador ya cerró en cero por «sin salida» se rehace con su jornada.
            self.env['qb.checada'].sudo()._rehacer_solo_entrada(self)
        return res

    def _qb_reasignar_relojes(self, relojes_antes):
        """Cambiaron los relojes donde checa: se borra de los que ya no le tocan y se da de alta, con sus
        huellas, en los que ahora sí."""
        Equipo = self.env['qb.checador.equipo'].sudo()
        for emp in self.sudo():
            antes = relojes_antes.get(emp.id, Equipo)
            ahora = Equipo._relojes_que_sincronizan(emp)
            if emp.qb_checador_pin:
                for reloj in antes - ahora:
                    reloj._encolar('DATA DELETE USERINFO PIN=%s' % emp.qb_checador_pin,
                                   "Borrar usuario %s %s (no checa en este reloj)" % (emp.qb_checador_pin, emp.name),
                                   emp)
            (ahora - antes)._enviar_empleados(emp)

    def _qb_avisar_relojes(self, anteriores):
        """Si cambió el número de checador, el viejo se borra de los relojes que sincronizan y el nuevo se da
        de alta con sus huellas. Si el empleado se archivó, se borra de los relojes; si se reactivó, vuelve."""
        Equipo = self.env['qb.checador.equipo'].sudo()
        for emp in self.sudo():
            viejo, estaba_activo = anteriores.get(emp.id, (None, None))
            if viejo and (viejo != emp.qb_checador_pin or (estaba_activo and not emp.active)):
                Equipo._encolar_en_relojes(emp, 'DATA DELETE USERINFO PIN=%s' % viejo,
                                           "Borrar usuario %s %s" % (viejo, emp.name))
            reactivado = estaba_activo is False and emp.active
            if emp.active and emp.qb_checador_pin and (viejo != emp.qb_checador_pin or reactivado):
                relojes = Equipo.search([('marca', '=', 'zkteco'), ('sincronizar_usuarios', '=', True),
                                         ('autorizado', '=', True), ('company_id', '=', emp.company_id.id)])
                relojes.filtered(lambda r: emp in r._empleados_a_sincronizar())._enviar_empleados(emp)
