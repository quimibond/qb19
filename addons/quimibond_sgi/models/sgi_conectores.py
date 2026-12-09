# -*- coding: utf-8 -*-
"""57.203.0 — Conectores: actividades que se capturaban a mano y ya dejan
registro en Odoo pasan a medirse solas con su entregable.

Jose (9-dic-2026): «seguimos sin usar el SGI; que se alimente solo con lo que
ya tenemos en Odoo». De las 80 actividades periódicas con medición manual,
estas son las que hoy (o en cuanto se use el módulo) dejan un registro en Odoo
que prueba que se hicieron. Cada renglón dice actividad, entregable, modelo,
filtro, fecha y usuario.

Reglas (``_sgi_conectar``), idempotente y sin borrar nada:

- Solo si el modelo y los campos existen (``qb.pedimento``, ``qb.flujo.foto``,
  ``tintoreria.programacion`` y el campo de programación de pagos son de otros
  módulos) **y** hay al menos un registro de evidencia en los últimos
  ``EVIDENCIA_DIAS`` días. Sin datos todavía, la actividad se queda manual y
  el cron diario la vuelve a probar: se conecta sola cuando aparecen.
- Solo actividades en «Registro manual», o en «Registro en Odoo» cuyo modelo
  no tiene ni un registro (C2.32 leía campos de exportación en la entrega que
  nunca se llenaron; los expedientes viven en ``qb.pedimento``).
- El entregable no se toca si otra actividad ya se mide con él.
- La actividad pasa a «Por su entregable»; los renglones abiertos de
  «Mis pendientes» se cierran con el cron de siempre (``_sgi_auto_close``)
  cuando su registro cae en el periodo. Queda nota en el historial de la
  actividad.
"""
import logging
from datetime import timedelta

from markupsafe import Markup

from odoo import api, fields, models
from odoo.tools.safe_eval import safe_eval

_logger = logging.getLogger(__name__)

EVIDENCIA_DIAS = 90

# (actividad, entregable, modelo, filtro, campo de fecha, campo de usuario, automática)
# «automática»: el registro lo hace el sistema (cron de Odoo), la actividad
# queda en automatización «Automático».
SGI_CONECTORES = (
    # C6 Almacén: el ajuste de inventario aplicado corrige el negativo.
    ('C6.24', 'C6-NEGATIVOS', 'stock.move',
     "[('is_inventory', '=', True), ('state', '=', 'done')]", 'date', 'write_uid', False),
    # S3 Contabilidad: líneas del banco conciliadas en el mes.
    ('S3.06', 'S3-CONCIL-BANCO', 'account.bank.statement.line',
     "[('is_reconciled', '=', True), ('journal_id.type', '=', 'bank')]", 'date', 'write_uid', False),
    # S3: la depreciación del mes la publica Activos (Enterprise).
    ('S3.08', 'S3-POLIZAS-CIERRE', 'account.move',
     "[('asset_id', '!=', False), ('state', '=', 'posted')]", 'date', False, True),
    # E1: la foto semanal del flujo a 13 semanas (qb_flujo_efectivo, cron).
    ('E1.06', 'E1-FLUJO13', 'qb.flujo.foto', "[]", 'create_date', False, True),
    # S4: incidencias, vacaciones y permisos validados en Ausencias.
    ('S4.10', 'S4-INCIDENCIAS', 'hr.leave',
     "[('state', '=', 'validate')]", 'create_date', 'create_uid', False),
    # S1: propuesta de pago aprobada en la Programación de pagos (qb_flujo_efectivo 1.2).
    ('S1.22', 'S1-PROPUESTA', 'account.move',
     "[('qb_programa_estado', '=', 'aprobada')]", 'qb_programa_aprobado_el', 'qb_programa_aprobo_id',
     False),
    # C3: programa de tintorería y acabado (quimibond_tintoreria_programacion).
    ('C3.16', 'C3-PROG-TAC', 'tintoreria.programacion', "[]", 'create_date', 'create_uid', False),
    # C3: órdenes de tejido canceladas (las viejas se cierran o cancelan).
    ('C3.13', 'C3-VIEJAS', 'mrp.production',
     "[('picking_type_id', 'in', [85, 87]), ('state', '=', 'cancel')]", 'write_date', 'write_uid',
     False),
    # C2 Exportación: expediente de pedimento (qb_pedimento).
    ('C2.29', 'C2-PEDIMENTO', 'qb.pedimento',
     "[('operacion', '=', 'exportacion'), ('fecha_pago', '!=', False)]", 'fecha_pago', 'user_id',
     False),
    ('C2.31', 'C2-CRUCE', 'qb.pedimento',
     "[('operacion', '=', 'exportacion'), ('fecha_despacho', '!=', False)]", 'fecha_despacho',
     'user_id', False),
    ('C2.32', 'C2-EXP-CERRADO', 'qb.pedimento',
     "[('operacion', '=', 'exportacion'), ('state', '=', 'cerrado')]", 'write_date', 'user_id', False),
    # S1 Importación: el expediente del pedimento de importación.
    ('S1.14', 'S1-IMPORT', 'qb.pedimento',
     "[('operacion', '=', 'importacion')]", 'create_date', 'user_id', False),
    # E2 / S5: permiso de trabajo de alto riesgo y bloqueo LOTO del propio SGI.
    ('E2.18', 'E2-TAR-PERMISO', 'sgi.work.permit',
     "[('state', 'in', ('autorizado', 'cerrado'))]", 'sst_approved_date', 'sst_approved_by_id', False),
    ('S5.14', 'S5-LOTO', 'sgi.loto',
     "[('state', 'in', ('bloqueado', 'retirado'))]", 'date_applied', 'verified_by_id', False),
)


class SgiDeliverableConector(models.Model):
    _inherit = 'sgi.deliverable'

    @api.model
    def _sgi_conectar(self, table=SGI_CONECTORES, company=None, today=None):
        """Conecta las actividades de ``table`` con su registro de Odoo.
        Devuelve ``{numeral: motivo}`` con lo que pasó en cada renglón
        («conectada», o por qué se saltó)."""
        company = company or self.env['sgi.config']._sgi_company()
        today = today or fields.Datetime.now()
        since = today - timedelta(days=EVIDENCIA_DIAS)
        Deliverable = self.sudo().with_context(active_test=False)
        Activity = self.env['sgi.process.activity'].sudo().with_context(active_test=False)
        result = {}
        for number, code, model_name, domain_txt, date_field, user_field, automatic in table:
            activity = Activity.search([('number', '=', number), ('company_id', '=', company.id),
                                        ('active', '=', True)], limit=1)
            if not activity:
                result[number] = 'sin actividad'
                continue
            if activity.measure_method == 'entregable' and \
                    activity.measure_deliverable_id.code == code:
                result[number] = 'ya conectada'
                continue
            if not self._sgi_conector_reemplazable(activity):
                result[number] = 'se mide de otra forma (%s)' % activity.measure_method
                continue
            deliverable = Deliverable.search([('code', '=', code), ('company_id', '=', company.id)],
                                             limit=1)
            if not deliverable or deliverable not in activity.output_deliverable_ids:
                result[number] = 'sin entregable %s' % code
                continue
            others = deliverable.measured_activity_ids - activity
            if others:
                result[number] = 'entregable usado por %s' % ', '.join(others.mapped('number'))
                continue
            Model = self.env.get(model_name)
            if Model is None or Model._transient or Model._abstract:
                result[number] = 'sin modelo %s' % model_name
                continue
            missing = [f for f in (date_field, user_field) if f and f not in Model._fields]
            if missing:
                result[number] = 'sin campo %s' % ', '.join(missing)
                continue
            try:
                domain = list(safe_eval(domain_txt))
                is_date = Model._fields[date_field].type == 'date'
                lo = since.date() if is_date else since
                evidence = Model.sudo().search_count(
                    domain + [(date_field, '>=', lo)]
                    + activity._sgi_measure_company_domain(Model.sudo()), limit=1)
            except Exception as exc:  # noqa: BLE001 — campo de otro módulo que no está
                result[number] = 'filtro inválido: %s' % exc
                continue
            if not evidence:
                result[number] = 'sin registros en %d días' % EVIDENCIA_DIAS
                continue
            try:
                with self.env.cr.savepoint():
                    deliverable.write({
                        'odoo_model_id': self.env['ir.model']._get(model_name).id,
                        'measure_domain': domain_txt,
                        'measure_date_field': date_field,
                        'measure_user_field': user_field or False,
                    })
                    vals = {'measure_method': 'entregable', 'measure_deliverable_id': deliverable.id}
                    if automatic:
                        vals.update(automation_level_current='automatico', automation_method='cron')
                    activity.write(vals)
            except Exception as exc:  # noqa: BLE001 — la actividad sigue manual; queda en el log
                result[number] = 'no se pudo: %s' % exc
                continue
            activity.message_post(body=Markup(
                "Se mide sola con Odoo: <b>%s</b> (%s, fecha «%s»). Los pendientes de esta "
                "actividad se cierran cuando aparece el registro en su periodo.")
                % (deliverable.display_name, model_name, date_field))
            result[number] = 'conectada'
        connected = [n for n, why in result.items() if why == 'conectada']
        _logger.info("SGI conectores: %d conectada(s) %s; resto: %s", len(connected), connected,
                     {n: why for n, why in result.items() if why not in ('conectada', 'ya conectada')})
        return result

    @api.model
    def _sgi_conector_reemplazable(self, activity):
        """Manual, o «Registro en Odoo» cuyo modelo no tiene ni un registro."""
        if activity.measure_method == 'manual':
            return True
        if activity.measure_method != 'odoo':
            return False
        Model = self.env.get(activity.measure_model_id.model or '')
        if Model is None:
            return True
        try:
            domain = list(safe_eval(activity.measure_domain or '[]'))
            return not Model.sudo().search_count(domain, limit=1)
        except Exception:  # noqa: BLE001 — filtro que ya no sirve
            return True

    @api.model
    def cron_sgi_conectar(self):
        """Cron diario: conecta las que ya tienen registros."""
        return self._sgi_conectar()
