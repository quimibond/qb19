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

Revisiones (Jose, 9-dic, «medirlas por su indicador»): las juntas, revisiones
y reportes mensuales no dejan registro propio, pero revisan un indicador que
Odoo ya calcula. ``SGI_REVISIONES`` liga cada una con sus indicadores: la
actividad se da por hecha cuando el dueño **valida** la medición (fecha
«Validada el»). Se mide con el entregable que la actividad ya entrega. No
pide registros previos (validar es justo lo que falta hacer); basta con que
el indicador tenga mediciones.
"""
import logging
from datetime import timedelta

from markupsafe import Markup

from odoo import api, fields, models
from odoo.tools.safe_eval import safe_eval

_logger = logging.getLogger(__name__)

EVIDENCIA_DIAS = 90

# (actividad, entregable, modelo, filtro, campo de fecha, campo de usuario, automática)
# «automática»: el registro lo hace el sistema (cron de Odoo); solo informativo
# (57.203.1: ya no cambia la «Automatización actual» de la actividad).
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
    # S3: el IVA del mes SAT contra contabilidad lo calcula quimibond_sat (cron).
    ('S3.14', 'S3-CALC-IMP', 'sat.iva.month', "[]", 'calculado', False, True),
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
    # 57.213.0 — Firma electrónica (Sign): la gente firma ahí lo que el SGI
    # buscaba en otros módulos que no se usan (revisión por persona, 9-dic).
    # Se reconoce por el nombre del documento; cuenta el firmado.
    ('E2.15', 'E2-STOP', 'sign.request',
     "[('reference', 'ilike', 'STOP'), ('state', '=', 'signed')]", 'completion_date', 'create_uid',
     False),
    ('C5.07', 'C5-PT-LIBERADO', 'sign.request',
     "[('reference', 'ilike', 'INV-20'), ('state', '=', 'signed')]", 'completion_date',
     'create_uid', False),
    ('E2.01', 'E2-DOC-APROBADO', 'sign.request',
     "[('reference', 'ilike', 'F-P-G01-06'), ('state', '=', 'signed')]", 'completion_date',
     'create_uid', False),
    ('S6.02', 'S6-PREV', 'sign.request',
     "[('reference', 'ilike', 'PREVENTIVO PC'), ('state', '=', 'signed')]", 'completion_date',
     'create_uid', False),
)

# Actividades que hoy ya se miden «Por su entregable» con otro modelo y que el
# conector puede cambiar, solo si el registro nuevo tiene más evidencia.
SGI_CONECTORES_REEMPLAZAN = frozenset({'C5.07', 'E2.01', 'S6.02'})

# (actividad, claves de indicador). El entregable es el único que la actividad entrega.
SGI_REVISIONES = (
    ('C2.36', ('LO-01', 'EX-15')),          # entregas a tiempo y completas
    ('C3.14', ('C3-01', 'MA-01')),          # cumplimiento del programa en el S&OP
    ('C4.23', ('C4-01', 'MA-04', 'MA-05')),  # producción, desperdicio y reprocesos
    ('C5.18', ('C5-01', 'C5-02', 'CA-01')),  # rechazos, reclamaciones y PPM
    ('C6.26', ('C6-01', 'C6-02', 'AL-01')),  # exactitud, ajustes y negativos
    ('E1.05', ('EX-01', 'VE-01')),          # resultados contra presupuesto
    ('E2.03', ('E2-01',)),                  # vigencia de los documentos
    ('S1.28', ('S1-02', 'S1-05')),          # compras, cancelaciones y desviación de precio
    ('S2.04', ('EX-09', 'S2-03')),          # clientes vencidos y sobre su límite
    ('S3.07', ('S3-04',)),                  # inventario contra contabilidad
    ('S3.13', ('S3-01',)),                  # estados financieros (día de cierre)
    ('S4.01', ('RH-01',)),                  # plantilla autorizada y vacantes
    ('S4.27', ('RH-03',)),                  # rotación
    ('S5.13', ('MT-01', 'MT-02', 'S5-01')),  # paros, preventivo y refacciones
    ('S6.05', ('S6-02', 'S6-03')),          # usuarios y accesos contra la plantilla
    ('S6.12', ('S6-01', 'S6-04')),          # tickets y cambios
    ('S5.17', ('TR-03',)),                  # consumo de energía
    ('E2.28', ('SST-01',)),                 # estadística de accidentes
)


def sgi_revision_rows(table=SGI_REVISIONES):
    """Renglones de conector (entregable ``None`` = el que entrega la actividad)."""
    return tuple(
        (number, None, 'sgi.indicator.measure',
         "[('indicator_id.code', 'in', %r), ('state', '=', 'validado')]" % (list(codes),),
         'sgi_validated_date', 'write_uid', False)
        for number, codes in table)


class SgiDeliverableConector(models.Model):
    _inherit = 'sgi.deliverable'

    @api.model
    def _sgi_conectar(self, table=None, company=None, today=None, require_evidence=True):
        """Conecta las actividades de ``table`` con su registro de Odoo.
        Devuelve ``{numeral: motivo}`` con lo que pasó en cada renglón
        («conectada», o por qué se saltó)."""
        if table is None:
            result = self._sgi_conectar(SGI_CONECTORES, company=company, today=today)
            result.update(self._sgi_conectar(sgi_revision_rows(), company=company, today=today,
                                             require_evidence=False))
            return result
        company = company or self.env['sgi.config']._sgi_company()
        today = today or fields.Datetime.now()
        since = today - timedelta(days=EVIDENCIA_DIAS)
        Deliverable = self.sudo().with_context(active_test=False)
        Activity = self.env['sgi.process.activity'].sudo().with_context(active_test=False)
        result = {}
        for number, code, model_name, domain_txt, date_field, user_field, _automatic in table:
            activity = Activity.search([('number', '=', number), ('company_id', '=', company.id),
                                        ('active', '=', True)], limit=1)
            if not activity:
                result[number] = 'sin actividad'
                continue
            if code is None:
                outputs = activity.output_deliverable_ids
                code = outputs.code if len(outputs) == 1 else '(sin entregable único)'
            current = activity.measure_deliverable_id
            if activity.measure_method == 'entregable' and current.code == code and (
                    model_name == 'sgi.indicator.measure'
                    or (current.odoo_model_id.model == model_name
                        and (current.measure_domain or '[]') == domain_txt)):
                result[number] = 'ya conectada'
                continue
            mode = self._sgi_conector_reemplazable(
                activity, replace=number in SGI_CONECTORES_REEMPLAZAN)
            if not mode:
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
                window = [(date_field, '>=', lo)] if require_evidence else []
                base = domain if require_evidence else [
                    leaf for leaf in domain if not (isinstance(leaf, tuple) and leaf[0] == 'state')]
                evidence = Model.sudo().search_count(
                    base + window + activity._sgi_measure_company_domain(Model.sudo()),
                    limit=None if mode == 'comparar' else 1)
            except Exception as exc:  # noqa: BLE001 — campo de otro módulo que no está
                result[number] = 'filtro inválido: %s' % exc
                continue
            if not evidence:
                result[number] = ('sin registros en %d días' % EVIDENCIA_DIAS if require_evidence
                                  else 'sin registros')
                continue
            if mode == 'comparar':
                actual = self._sgi_conector_evidencia_actual(activity, since)
                if actual >= evidence:
                    result[number] = 'su entregable actual tiene más registros (%d contra %d)' % (
                        actual, evidence)
                    continue
            try:
                with self.env.cr.savepoint():
                    deliverable.write({
                        'odoo_model_id': self.env['ir.model']._get(model_name).id,
                        'measure_domain': domain_txt,
                        'measure_date_field': date_field,
                        'measure_user_field': user_field or False,
                    })
                    # 57.203.1: la «Automatización actual» no se toca. «Automático» exige
                    # quitar el rol «Ejecuta» (_sgi_check_roles) y la actividad sigue
                    # siendo de su dueño; solo su evidencia la registra un cron.
                    activity.write({'measure_method': 'entregable',
                                    'measure_deliverable_id': deliverable.id})
            except Exception as exc:  # noqa: BLE001 — la actividad sigue manual; queda en el log
                result[number] = 'no se pudo: %s' % exc
                continue
            if model_name == 'sgi.indicator.measure':
                body = Markup(
                    "Se da por hecha cuando el dueño valida la medición de su indicador "
                    "(<code>%s</code>). Los pendientes de esta actividad se cierran con esa "
                    "validación.") % domain_txt
            else:
                body = Markup(
                    "Se mide sola con Odoo: <b>%s</b> (%s, fecha «%s»). Los pendientes de esta "
                    "actividad se cierran cuando aparece el registro en su periodo.") % (
                    deliverable.display_name, model_name, date_field)
            activity.message_post(body=body)
            result[number] = 'conectada'
        connected = [n for n, why in result.items() if why == 'conectada']
        _logger.info("SGI conectores: %d conectada(s) %s; resto: %s", len(connected), connected,
                     {n: why for n, why in result.items() if why not in ('conectada', 'ya conectada')})
        return result

    @api.model
    def _sgi_conector_reemplazable(self, activity, replace=False):
        """Manual, o «Registro en Odoo» cuyo modelo no tiene ni un registro.
        57.213.0: con ``replace`` (``SGI_CONECTORES_REEMPLAZAN``), «Por su
        entregable» devuelve ``'comparar'``: se cambia solo si
        el registro nuevo tiene más evidencia en ``EVIDENCIA_DIAS`` días que el
        que la mide hoy (C5.07 leía controles de calidad sin un solo registro;
        la liberación se firma en Sign)."""
        if activity.measure_method == 'manual':
            return True
        if activity.measure_method == 'entregable':
            return 'comparar' if replace else False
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
    def _sgi_conector_evidencia_actual(self, activity, since):
        """Registros en la ventana con los que hoy se mide la actividad (0 si
        su entregable no tiene modelo o el filtro ya no sirve)."""
        deliverable = activity.measure_deliverable_id
        Model = self.env.get(deliverable.odoo_model_id.model or '')
        date_field = deliverable.measure_date_field or 'create_date'
        if Model is None or date_field not in Model._fields:
            return 0
        try:
            domain = list(safe_eval(deliverable.measure_domain or '[]'))
            lo = since.date() if Model._fields[date_field].type == 'date' else since
            return Model.sudo().search_count(
                domain + [(date_field, '>=', lo)]
                + activity._sgi_measure_company_domain(Model.sudo()))
        except Exception:  # noqa: BLE001 — filtro que ya no sirve
            return 0

    @api.model
    def cron_sgi_conectar(self):
        """Cron diario: conecta las que ya tienen registros."""
        return self._sgi_conectar()
