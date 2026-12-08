# -*- coding: utf-8 -*-
"""Revisión de contratos: lista los contratos que no cumplen con la ley o con
los parámetros de nómina vigentes en una fecha (salario mínimo, SDI, jornada,
datos para timbrar…). No cambia nada: RH abre cada contrato desde la lista y
hace el cambio (una versión nueva con la fecha del cambio).

Las revisiones viven en ``models/revision_contratos.py``; una ley nueva es una
función más ahí."""
from odoo import _, api, fields, models
from odoo.exceptions import UserError

from ..models import revision_contratos as rev
from ..models.imss import PARAM_DIAS_AGUINALDO, PARAM_PRIMA_VACACIONAL, anio_de_servicio, factor_integracion

PARAM_JORNADA_MAX = 'quimibond_nomina.jornada_max_semanal'


class RevisionContratos(models.TransientModel):
    _name = 'qb.nomina.revision.contratos'
    _description = "Revisión de contratos contra la ley"

    fecha = fields.Date(string="Revisar a la fecha", required=True, default=fields.Date.context_today,
                        help="Se usan los parámetros de nómina (salario mínimo, UMA…) vigentes en esta fecha. "
                             "Para preparar un cambio de ley, ponga la fecha en que entra en vigor.")
    company_id = fields.Many2one('res.company', string="Empresa", required=True,
                                 default=lambda self: self.env.company)
    revision_ids = fields.Many2many('qb.nomina.revision.tipo', string="Revisiones",
                                    help="Vacío: todas.")
    minimo = fields.Float(string="Salario mínimo diario", digits=(16, 2), readonly=True)
    jornada_max = fields.Float(string="Jornada máxima (h/semana)", digits=(16, 1), readonly=True)
    state = fields.Selection([('nuevo', "Nuevo"), ('revisado', "Revisado")], default='nuevo')
    resumen = fields.Char(readonly=True)
    linea_ids = fields.One2many('qb.nomina.revision.contratos.linea', 'wizard_id', string="Hallazgos")

    def _param(self, clave, default):
        valor = self.env['ir.config_parameter'].sudo().get_param(clave)
        return valor if valor not in (None, False, '') else default

    def _parametro_nomina(self, codigo, fecha):
        try:
            return self.env['hr.rule.parameter']._get_parameter_from_code(codigo, fecha)
        except Exception:  # noqa: BLE001 — sin parámetro a esa fecha
            return None

    def _datos_contrato(self, emp, v, dias_aguinaldo, prima):
        sd = v._qb_imss_salario_diario()
        return {
            'salario_diario': sd,
            'sdi': v._qb_imss_sdi(),
            'factor_minimo': factor_integracion(anio_de_servicio(v.contract_date_start, self.fecha),
                                                dias_aguinaldo, prima),
            'tasa_tiempo': v.work_time_rate or 1.0,
            'horas_semana': v.hours_per_week or 0.0,
            'tipo_contrato_codigo': (v.contract_type_id.code or '').strip(),
            'regimen': v.l10n_mx_regime_type or '',
            'jornada': v.l10n_mx_shift_type or '',
            'registro_patronal': (v.l10n_mx_employer_registration or v.company_id.l10n_mx_imss_id or '').strip(),
            'nss': emp.ssnid or v.ssnid or '',
            'curp': emp.l10n_mx_curp or '',
            'rfc': emp.l10n_mx_rfc or '',
            'referencia': emp.registration_number or '',
            'fin_contrato': v.contract_date_end,
        }

    def action_revisar(self):
        self.ensure_one()
        minimo = self._parametro_nomina('l10n_mx_daily_min_wage', self.fecha)
        if not minimo:
            raise UserError(_("No hay salario mínimo vigente al %s en los parámetros de nómina "
                              "(Nómina → Configuración → Parámetros de reglas).") % self.fecha)
        jornada_max = float(self._param(PARAM_JORNADA_MAX, '48'))
        dias_aguinaldo = int(float(self._param(PARAM_DIAS_AGUINALDO, '16')))
        prima = float(self._param(PARAM_PRIMA_VACACIONAL, '0.25'))
        params = {'fecha': self.fecha, 'minimo': float(minimo), 'jornada_max': jornada_max}
        codigos = set(self.revision_ids.mapped('codigo'))

        self.linea_ids.unlink()
        lineas = []
        empleados = self.env['hr.employee'].search([('company_id', '=', self.company_id.id)])
        revisados = 0
        for emp in empleados:
            v = emp.version_id
            if not v or not v.contract_date_start or v.contract_date_start > self.fecha:
                continue
            revisados += 1
            datos = self._datos_contrato(emp, v, dias_aguinaldo, prima)
            for h in rev.revisar(datos, params, codigos):
                lineas.append({
                    'wizard_id': self.id, 'employee_id': emp.id, 'version_id': v.id,
                    'codigo': h['codigo'], 'revision': h['nombre'], 'gravedad': h['gravedad'],
                    'detalle': h['detalle'], 'actual': h.get('actual') or 0.0,
                    'esperado': h.get('esperado') or 0.0,
                })
        self.env['qb.nomina.revision.contratos.linea'].create(lineas)
        afectados = len({l['employee_id'] for l in lineas})
        self.write({
            'state': 'revisado', 'minimo': float(minimo), 'jornada_max': jornada_max,
            'resumen': _("%(r)d contratos revisados al %(f)s con salario mínimo %(m).2f: %(a)d trabajadores "
                         "con %(h)d hallazgos. No se cambió ningún contrato.") % {
                'r': revisados, 'f': self.fecha, 'm': float(minimo), 'a': afectados, 'h': len(lineas)},
        })
        return {'type': 'ir.actions.act_window', 'res_model': self._name, 'res_id': self.id,
                'view_mode': 'form', 'target': 'new'}


class RevisionContratosLinea(models.TransientModel):
    _name = 'qb.nomina.revision.contratos.linea'
    _description = "Revisión de contratos: hallazgo"
    _order = 'gravedad, codigo, employee_id'

    wizard_id = fields.Many2one('qb.nomina.revision.contratos', required=True, ondelete='cascade')
    employee_id = fields.Many2one('hr.employee', string="Trabajador", required=True)
    referencia = fields.Char(related='employee_id.registration_number', string="Referencia")
    version_id = fields.Many2one('hr.version', string="Versión del contrato")
    codigo = fields.Char(string="Código")
    revision = fields.Char(string="Revisión")
    gravedad = fields.Selection(rev.GRAVEDADES, string="Gravedad")
    detalle = fields.Char(string="Detalle")
    actual = fields.Float(string="Tiene", digits=(16, 2))
    esperado = fields.Float(string="Debería", digits=(16, 2))

    def action_abrir_empleado(self):
        """Abre la ficha del trabajador para que RH cree la versión nueva del contrato."""
        self.ensure_one()
        return {'type': 'ir.actions.act_window', 'res_model': 'hr.employee', 'res_id': self.employee_id.id,
                'view_mode': 'form', 'target': 'current'}


class RevisionTipo(models.Model):
    """Catálogo de revisiones (para escoger cuáles correr). Se llena solo con
    las que hay en el código, en cada instalación/actualización."""
    _name = 'qb.nomina.revision.tipo'
    _description = "Tipo de revisión de contratos"
    _order = 'sequence, id'

    codigo = fields.Char(string="Código", required=True, readonly=True)
    name = fields.Char(string="Revisión", required=True)
    sequence = fields.Integer(default=10)

    _codigo_unico = models.Constraint('UNIQUE(codigo)', "Cada revisión una sola vez.")

    @api.model
    def qb_nomina_sincronizar_revisiones(self):
        existentes = {t.codigo: t for t in self.search([])}
        for i, r in enumerate(rev.REVISIONES):
            if r['codigo'] in existentes:
                existentes[r['codigo']].write({'name': r['nombre'], 'sequence': (i + 1) * 10})
            else:
                self.create({'codigo': r['codigo'], 'name': r['nombre'], 'sequence': (i + 1) * 10})
        return True
