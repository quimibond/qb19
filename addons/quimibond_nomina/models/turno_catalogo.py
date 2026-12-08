# -*- coding: utf-8 -*-
"""Catálogo de turnos editable (1.42.0).

Hasta 1.41 los turnos vivían en el código (``incidencias_calculo.TURNOS``) y
cambiar un horario pedía una versión nueva. Jose, 8-dic-2026: el turno 7 de
Ciruelos estaba mal (09:00 a 16:00; es de 08:00 a 18:30) y quiere editarlos él.
Ahora cada turno es un registro con un renglón por día (entrada y horas) y las
reglas especiales que antes eran constantes: días que le tocan de los de su
semana (turno 3: 4 de 5), horas extra fijas (turno 4: 6 si completa el jueves),
prima dominical solo con los turnos del domingo completos (5 y 6) y «solo si RH
lo asigna» (7). La lista de incidencias carga este catálogo antes de calcular
(``incidencias_calculo.usar_turnos``); los de fábrica se crean con
``data/turnos.xml`` (``noupdate``: lo que edite RH no se pisa al actualizar)."""
from datetime import time

from odoo import _, api, fields, models
from odoo.exceptions import ValidationError

from . import incidencias_calculo as calc

DIAS = [('0', "Lunes"), ('1', "Martes"), ('2', "Miércoles"), ('3', "Jueves"), ('4', "Viernes"),
        ('5', "Sábado"), ('6', "Domingo")]
DIAS_CORTOS = ['Lu', 'Ma', 'Mi', 'Ju', 'Vi', 'Sa', 'Do']


def _hhmm(horas):
    minutos = int(round(horas * 60)) % (24 * 60)
    return '%02d:%02d' % divmod(minutos, 60)


def seleccion_turnos(model):
    """Opciones de los campos de turno: el catálogo de la base (también los archivados, para que un valor
    viejo se siga viendo); el de fábrica mientras el modelo no existe (instalación)."""
    if 'qb.nomina.turno' not in model.env:
        return list(calc.TURNOS_FABRICA['nombres'])
    try:
        with model.env.cr.savepoint(flush=False):
            turnos = model.env['qb.nomina.turno'].sudo().with_context(active_test=False).search([])
            return [(t.codigo, t.display_name) for t in turnos] or list(calc.TURNOS_FABRICA['nombres'])
    except Exception:   # noqa: BLE001 — tabla aún sin crear durante la actualización
        return list(calc.TURNOS_FABRICA['nombres'])


class QbNominaTurno(models.Model):
    _name = 'qb.nomina.turno'
    _description = 'Turno de trabajo'
    _inherit = ['mail.thread']
    _order = 'sequence, codigo'
    _rec_names_search = ['codigo', 'name']

    codigo = fields.Char(string="Número", required=True, tracking=True,
                         help="Lo que se captura en la ficha y en la rotación de la cuadrilla (1, 2, 7…).")
    name = fields.Char(string="Descripción", required=True, tracking=True,
                       help="Como se ve en la ficha, por ejemplo «08:00 a 18:30, lunes a viernes (Ciruelos)».")
    sequence = fields.Integer(default=10)
    active = fields.Boolean(default=True, tracking=True)
    dia_ids = fields.One2many('qb.nomina.turno.dia', 'turno_id', string="Días", copy=True)
    resumen = fields.Char(string="Horario", compute='_compute_resumen')
    dias_que_tocan = fields.Integer(
        string="Días que le tocan", tracking=True,
        help="Si de los días de arriba solo trabaja algunos (turno 3: cuatro de los cinco), cuántos. El que no "
             "vino no es falta y si trabaja de más, el día de más es extra. 0 = todos.")
    he_fijas_dia = fields.Selection(DIAS, string="HE fijas si completa el", tracking=True)
    he_fijas_horas = fields.Integer(
        string="HE fijas", tracking=True,
        help="Horas extra que se proponen si completa ese día (turno 4: 6 el jueves, por las 48 horas de noche "
             "contra las 42 de la jornada nocturna). Solo en cuadrillas con «Paga las 6 HE del turno 4».")
    dom_completo = fields.Boolean(
        string="Prima dominical solo con el domingo completo", tracking=True,
        help="Turnos 5 y 6: la prima dominical de 12 horas pide completar los turnos que tocan el domingo; si "
             "no, se paga proporcional a lo trabajado en domingo.")
    solo_rh = fields.Boolean(
        string="Solo si RH lo asigna", tracking=True,
        help="El checador no lo propone por su cuenta: cuenta solo para quien lo tiene en su ficha (turno 7).")
    notas = fields.Text(string="Notas")

    _codigo_unico = models.Constraint('UNIQUE(codigo)', "Ya hay un turno con ese número.")

    @api.depends('codigo', 'name')
    def _compute_display_name(self):
        for rec in self:
            rec.display_name = '%s · %s' % (rec.codigo, rec.name) if rec.codigo else (rec.name or '')

    @api.depends('dia_ids.dia', 'dia_ids.hora_entrada', 'dia_ids.horas')
    def _compute_resumen(self):
        for rec in self:
            rec.resumen = ', '.join(
                '%s %s–%s' % (DIAS_CORTOS[int(d.dia)], _hhmm(d.hora_entrada), _hhmm(d.hora_entrada + d.horas))
                for d in rec.dia_ids.sorted(lambda d: int(d.dia)))

    @api.constrains('codigo')
    def _check_codigo(self):
        for rec in self:
            if ',' in (rec.codigo or '') or not (rec.codigo or '').strip():
                raise ValidationError(_("El número del turno no puede llevar comas ni ir vacío."))

    @api.model
    def _definicion(self):
        """El catálogo activo como lo piden las reglas (``incidencias_calculo.usar_turnos``)."""
        turnos, nombres, solo_rh, dias, he_fijas, dom = {}, [], [], {}, {}, []
        for t in self.sudo().search([]):
            jornadas = {}
            for d in t.dia_ids:
                minutos = int(round(d.hora_entrada * 60)) % (24 * 60)
                jornadas[int(d.dia)] = (time(minutos // 60, minutos % 60), d.horas)
            if not jornadas:
                continue
            turnos[t.codigo] = jornadas
            nombres.append((t.codigo, t.display_name))
            if t.solo_rh:
                solo_rh.append(t.codigo)
            if t.dias_que_tocan:
                dias[t.codigo] = t.dias_que_tocan
            if t.he_fijas_dia and t.he_fijas_horas:
                he_fijas[t.codigo] = (int(t.he_fijas_dia), t.he_fijas_horas)
            if t.dom_completo:
                dom.append(t.codigo)
        if not turnos:
            return dict(calc.TURNOS_FABRICA)
        return {'turnos': turnos, 'nombres': nombres, 'solo_rh': solo_rh, 'dias': dias,
                'he_fijas': he_fijas, 'dom_completo': dom}

    @api.model
    def _cargar_en_reglas(self):
        calc.usar_turnos(**self._definicion())


class QbNominaTurnoDia(models.Model):
    _name = 'qb.nomina.turno.dia'
    _description = 'Día de un turno'
    _order = 'turno_id, dia'

    turno_id = fields.Many2one('qb.nomina.turno', required=True, ondelete='cascade', index=True)
    dia = fields.Selection(DIAS, string="Día en que entra", required=True)
    hora_entrada = fields.Float(string="Entrada", required=True,
                                help="Hora de entrada. Un turno de noche entra un día y sale al siguiente.")
    horas = fields.Float(string="Horas", required=True, help="Duración de la jornada, con la comida dentro.")
    hora_salida = fields.Float(string="Salida", compute='_compute_hora_salida')

    _dia_unico = models.Constraint('UNIQUE(turno_id, dia)', "El turno ya tiene ese día.")

    @api.depends('hora_entrada', 'horas')
    def _compute_hora_salida(self):
        for rec in self:
            rec.hora_salida = (rec.hora_entrada + rec.horas) % 24

    @api.constrains('hora_entrada', 'horas')
    def _check_horas(self):
        for rec in self:
            if not 0 <= rec.hora_entrada < 24 or not 0 < rec.horas <= 24:
                raise ValidationError(_("La entrada va de 00:00 a 23:59 y las horas de más de 0 a 24."))
