# -*- coding: utf-8 -*-
"""57.209.0: las fallas de los procesos automáticos del SGI dejan de vivir
solo en el log del servidor.

Antes, cuando un paso de un cron tronaba, ``sgi.cron._sgi_step`` y
``_sgi_for_each`` lo escribían en el log y seguían. Nadie lee ese log: la
medición semanal de 35 actividades falló 53 noches seguidas (1,855 errores) y
cinco reglas de aprobación no se pusieron al día en dos meses, sin que nadie
se enterara (revisión del log de producción, Jose, 2026-12-09).

Ahora cada falla queda en ``sgi.cron.failure`` (una fila por proceso,
registro y tipo de error, con cuántas veces y desde cuándo) y un cron diario:

- revisa las **referencias guardadas** (fórmulas de indicadores) contra los
  modelos y campos que existen hoy, para que un campo que desaparece en una
  actualización se vea ese mismo día y no cuando alguien abra el indicador;
- archiva las fallas que ya no se repiten;
- avisa al Administrador del SGI mientras quede alguna abierta.
"""
import logging
import sys
import traceback
from datetime import timedelta

from markupsafe import Markup, escape

from odoo import api, fields, models

from .sgi_guard import sgi_require_system
from .sgi_menu_paths import sgi_menu_path

_logger = logging.getLogger(__name__)

FAILURE_KEY = 'fallas_automaticas'
QUIET_DAYS_PARAM = 'quimibond_sgi.failure_quiet_days'
QUIET_DAYS_DEFAULT = 3


class SgiCronFailure(models.Model):
    """Falla de un proceso automático del SGI: qué proceso, sobre qué registro, con qué error,
    cuántas veces y desde cuándo. La escribe el motor de crons; se archiva sola cuando el
    proceso vuelve a correr bien."""
    _name = 'sgi.cron.failure'
    _description = "Falla de un proceso automático del SGI"
    _inherit = ['mail.thread', 'mail.activity.mixin']
    _order = 'last_seen desc, id desc'

    name = fields.Char(string="Proceso automático", required=True, readonly=True,
                       help="Paso del proceso automático que falló.")
    key = fields.Char(string="Clave", required=True, index=True, readonly=True,
                      help="Identifica la falla: proceso, registro y tipo de error. Una falla que se "
                           "repite suma a la misma fila.")
    res_model = fields.Char(string="Modelo del registro", readonly=True,
                            help="Modelo del registro con el que falló el proceso, si lo hay.")
    res_id = fields.Integer(string="Id del registro", readonly=True,
                            help="Id del registro con el que falló el proceso, si lo hay.")
    record_name = fields.Char(string="Registro", readonly=True,
                              help="Nombre del registro con el que falló el proceso.")
    error = fields.Char(string="Error", readonly=True,
                        help="Tipo y mensaje del último error.")
    detail = fields.Text(string="Detalle técnico", readonly=True,
                         help="Traza del último error, para quien lo corrige.")
    count = fields.Integer(string="Veces", default=1, readonly=True,
                           help="Cuántas veces se ha repetido la falla.")
    first_seen = fields.Datetime(string="Primera vez", readonly=True,
                                 help="Cuándo falló por primera vez.")
    last_seen = fields.Datetime(string="Última vez", readonly=True, index=True,
                                help="Cuándo falló por última vez.")
    active = fields.Boolean(string="Abierta", default=True,
                            help="Se archiva sola cuando el proceso deja de fallar. Si vuelve a "
                                 "fallar, se abre otra vez.")

    @api.model
    def _sgi_log(self, label, exc, record=None, detail=None):
        """Registra (o suma a la fila existente) la falla ``exc`` del proceso ``label``."""
        res_model = res_id = record_name = False
        if record is not None and len(record) == 1 and record.id:
            res_model, res_id = record._name, record.id
            try:
                record_name = record.sudo().display_name
            except Exception:  # noqa: BLE001 - el nombre es un adorno
                record_name = "%s,%s" % (res_model, res_id)
        kind = exc.__class__.__name__ if exc is not None else 'Error'
        message = " ".join(str(exc).split()) if exc is not None else ''
        key = ("%s|%s|%s|%s" % (label, res_model or '', res_id or 0, kind))[:500]
        now = fields.Datetime.now()
        vals = {
            'error': ("%s: %s" % (kind, message))[:500],
            'detail': (detail or '')[-8000:],
            'last_seen': now,
            'active': True,
        }
        row = self.sudo().with_context(active_test=False).search([('key', '=', key)], limit=1)
        if row:
            row.write(dict(vals, count=row.count + 1, record_name=record_name or row.record_name))
            return row
        return self.sudo().create(dict(
            vals, name=label[:250], key=key, res_model=res_model, res_id=res_id or 0,
            record_name=record_name, count=1, first_seen=now))

    def action_open_record(self):
        """Abre el registro con el que falló el proceso."""
        self.ensure_one()
        if not self.res_model or not self.res_id or self.res_model not in self.env:
            return False
        return {'type': 'ir.actions.act_window', 'res_model': self.res_model, 'res_id': self.res_id,
                'view_mode': 'form', 'target': 'current'}

    # ------------------------------------------------------------------
    # Cron diario
    # ------------------------------------------------------------------
    @api.model
    def _sgi_quiet_days(self):
        param = self.env['ir.config_parameter'].sudo().get_param(QUIET_DAYS_PARAM)
        try:
            return max(1, int(param))
        except (TypeError, ValueError):
            return QUIET_DAYS_DEFAULT

    @api.model
    def _sgi_check_references(self):
        """Revisa las fórmulas de los indicadores contra los modelos y campos de hoy: un campo
        que una actualización quitó se registra como falla sin esperar al cierre del mes."""
        Cron = self.env['sgi.cron']
        bad = 0
        terms = self.env['sgi.indicator.term'].sudo().search([('indicator_id.active', '=', True)])
        for term in terms:
            try:
                with self.env.cr.savepoint():
                    term._check_term()
            except Exception:  # noqa: BLE001 - cada fórmula se revisa aparte
                bad += 1
                Cron._sgi_record_failure("Fórmula de indicador que ya no se puede calcular", term.indicator_id)
        return bad

    @api.model
    def _sgi_archive_quiet(self):
        """Archiva las fallas que no se repiten desde hace ``failure_quiet_days`` días."""
        limit = fields.Datetime.now() - timedelta(days=self._sgi_quiet_days())
        quiet = self.sudo().search([('last_seen', '<', limit)])
        if quiet:
            quiet.write({'active': False})
        return len(quiet)

    @api.model
    def _sgi_notice(self):
        """Un aviso por semana al Administrador del SGI mientras haya fallas abiertas; se cierra
        solo cuando ya no queda ninguna."""
        Cron = self.env['sgi.cron']._sgi_new_run()
        today = fields.Date.context_today(self)
        year, week, _day = today.isocalendar()
        open_rows = self.sudo().search([])
        if open_rows:
            self._sgi_notice_schedule(Cron, open_rows, "%s:%d-W%02d" % (FAILURE_KEY, year, week), today)
        # Lo que esta corrida no volvió a ver (avisos de otra semana, o todos
        # si ya no hay fallas) se cierra con su episodio.
        Cron._sgi_sweep([FAILURE_KEY], "ya no aplica: no hay fallas abiertas o es de otra semana")
        return len(open_rows)

    @api.model
    def _sgi_notice_schedule(self, Cron, open_rows, key, today):
        admin = self.env.ref('quimibond_sgi.group_sgi_admin', raise_if_not_found=False)
        # Administrador del SGI; si no hay, el Jefe MAST; si tampoco, un administrador de Odoo: una
        # falla nunca se queda sin aviso por falta de destinatario.
        user_id = (Cron._sgi_first_user_id(admin) or Cron._sgi_manager_user_id()
                   or Cron._sgi_first_user_id(self.env.ref('base.group_system', raise_if_not_found=False)))
        lines = Markup('').join(
            Markup("<li>%s%s: %s (%d veces)</li>") % (
                escape(row.name), escape(" · %s" % row.record_name) if row.record_name else '',
                escape(row.error or ''), row.count)
            for row in open_rows[:15])
        note = Markup("<p>Estos procesos automáticos del SGI están fallando. Mientras fallan, lo que "
                      "calculan se queda como estaba.</p><ul>%s</ul><p>%s</p>") % (
            lines, "La lista completa está en %s." % sgi_menu_path('fallas'))
        return Cron._sgi_schedule(
            open_rows[:1], "Procesos automáticos del SGI con fallas: %d" % len(open_rows), note, user_id,
            date_deadline=today, key=key, anywhere=True)

    @api.model
    def cron_failures(self):
        """Cron diario: revisa las referencias guardadas, archiva las fallas que ya no se repiten
        y avisa al Administrador del SGI si queda alguna abierta."""
        sgi_require_system(self.env)
        Cron = self.env['sgi.cron']
        Cron._sgi_step("revisión de fórmulas de indicadores", self._sgi_check_references)
        Cron._sgi_step("archivo de fallas que ya no se repiten", self._sgi_archive_quiet)
        Cron._sgi_step("aviso de fallas de procesos automáticos", self._sgi_notice)
        return True


class SgiCronFailureHook(models.AbstractModel):
    _inherit = 'sgi.cron'

    @api.model
    def _sgi_record_failure(self, label, record=None):
        """Deja en ``sgi.cron.failure`` la excepción que se está manejando. Se llama dentro del
        ``except``, ya fuera del savepoint que falló. Nunca detiene al proceso que la reporta."""
        exc = sys.exc_info()[1]
        detail = traceback.format_exc() if exc is not None else ''
        try:
            with self.env.cr.savepoint():
                return self.env['sgi.cron.failure']._sgi_log(label, exc, record=record, detail=detail)
        except Exception:  # noqa: BLE001 - registrar la falla no debe causar otra
            _logger.warning("SGI: no se pudo registrar la falla de «%s».", label, exc_info=True)
            return False
