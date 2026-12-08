# -*- coding: utf-8 -*-
"""Asistente «Reportes de nómina (NOI)» (1.23.0).

Saca, por lote (corrida de nómina) o por periodo, los dos reportes de NOI que
RH usa para revisar y cerrar la nómina (1.25.0: gravado y exento por trabajador,
total en especie y en efectivo):

* **Reporte de la nómina**: un bloque por recibo con los datos del trabajador
  (RFC, CURP, NSS, puesto, días, salario diario, SDI) y sus percepciones y
  deducciones con clave NOI y clave SAT; al final el resumen por concepto con
  gravado y exento, total gravable y neto. El previo (recibos en borrador) y el
  final (validados) son el mismo reporte.
* **Percepción/deducción**: por concepto, los trabajadores con su importe y el
  total del concepto; se pueden elegir los conceptos o sacar todos.
* **Lista de incidencias** (1.41.0): un renglón por recibo con los días
  pagados por tipo, las incidencias capturadas en el recibo (faltas, horas
  extra, sencillas, prima dominical, festivos y las demás entradas) y las
  ausencias aprobadas de la app Vacaciones que caen en su periodo
  (vacaciones, incapacidad, permisos con y sin goce), más una hoja con el
  detalle de cada ausencia. Sirve para la quincenal de Toluca y CDMX, que no
  tienen lista semanal de checador.

Ambos en PDF o en Excel. Sólo lee: no recalcula ni valida recibos."""
import base64
import io

from odoo import _, api, fields, models
from odoo.exceptions import UserError

from ..models.reporte_calculo import (AUSENCIAS, NOMINA_ETIQUETA, categoria_ausencia, clave_empleado_orden,
                                      conceptos_de_recibo, conceptos_para, dias_en_periodo, nomina_del_recibo,
                                      orden_entradas, periodicidad_y_sede, por_concepto, r2, resumen,
                                      totales_de_recibo)

# Ausencias que salen en la hoja de detalle; solo las aprobadas suman en la lista.
ESTADOS_AUSENCIA = ('confirm', 'validate1', 'validate')


class NominaReporte(models.TransientModel):
    _name = 'qb.nomina.reporte'
    _description = "Reportes de nómina (formato NOI)"

    modo = fields.Selection([('lote', "Por lote"), ('periodo', "Por periodo")], string="Buscar",
                            required=True, default='lote')
    payslip_run_ids = fields.Many2many('hr.payslip.run', string="Lotes de nómina")
    date_from = fields.Date(string="Desde")
    date_to = fields.Date(string="Hasta")
    company_id = fields.Many2one('res.company', string="Empresa", required=True,
                                 default=lambda self: self.env.company)
    reporte = fields.Selection([('nomina', "Reporte de la nómina"),
                                ('percepcion_deduccion', "Percepción/deducción"),
                                ('incidencias', "Lista de incidencias")],
                               string="Reporte", required=True, default='nomina')
    concepto_ids = fields.Many2many(
        'qb.nomina.concepto.noi', string="Conceptos",
        help="Vacío: todos, incluidas las reglas del recibo que no están en el catálogo.")
    nomina = fields.Selection(
        [('todas', "Todas"), ('semanal', "Semanal"), ('quincenal', "Quincenal Toluca"), ('cdmx', "Quincenal CDMX"),
         ('otra', "Otra")], string="Nómina", required=True, default='todas',
        help="Solo los recibos de esa nómina, por el prefijo de la referencia del trabajador (S- semanal, "
             "Q- quincenal Toluca, C- quincenal CDMX) o, sin prefijo, la periodicidad del contrato. «Otra»: "
             "los que no son de ninguna de las tres (mensuales).")
    formato = fields.Selection([('pdf', "PDF"), ('xlsx', "Excel")], string="Formato", required=True, default='pdf')
    incluir_borrador = fields.Boolean(
        string="Incluir recibos en borrador", default=True,
        help="El previo de la nómina se revisa con los recibos en borrador; el final, sólo con los validados.")
    archivo = fields.Binary(readonly=True, attachment=False)
    archivo_nombre = fields.Char(readonly=True)

    @api.model
    def default_get(self, fields_list):
        res = super().default_get(fields_list)
        if self.env.context.get('active_model') == 'hr.payslip.run' and self.env.context.get('active_ids'):
            res['payslip_run_ids'] = [(6, 0, self.env.context['active_ids'])]
            res['modo'] = 'lote'
        return res

    # --- recibos ------------------------------------------------------------
    def _recibos(self):
        self.ensure_one()
        estados = ['validated', 'paid'] + (['draft'] if self.incluir_borrador else [])
        dominio = [('company_id', '=', self.company_id.id), ('state', 'in', estados)]
        if self.modo == 'lote':
            if not self.payslip_run_ids:
                raise UserError(_("Elija al menos un lote de nómina."))
            dominio.append(('payslip_run_id', 'in', self.payslip_run_ids.ids))
        else:
            if not (self.date_from and self.date_to):
                raise UserError(_("Ponga las fechas del periodo."))
            dominio += [('date_from', '>=', self.date_from), ('date_to', '<=', self.date_to)]
        slips = self.env['hr.payslip'].search(dominio)
        if self.nomina != 'todas':
            buscada = None if self.nomina == 'otra' else self.nomina
            slips = slips.filtered(lambda s: nomina_del_recibo(s.employee_id.registration_number,
                                                               s.version_id.schedule_pay) == buscada)
        if not slips:
            raise UserError(_("No hay recibos con esos filtros."))
        return slips.sorted(lambda s: (s.date_from, s.payslip_run_id.id or 0,
                                       clave_empleado_orden(s.employee_id.registration_number)))

    @staticmethod
    def _lineas(slip):
        lineas = {}
        for line in slip.line_ids:
            regla = line.salary_rule_id
            concepto = regla.l10n_mx_concept if 'l10n_mx_concept' in regla._fields else False
            acc = lineas.setdefault(line.code, {
                'total': 0.0, 'nombre': regla.name or line.name, 'en_recibo': regla.appears_on_payslip,
                'cfdi_tipo': concepto.cfdi_type if concepto else None,
                'sat': concepto.sat_code if concepto else '',
                'gravable': concepto.is_taxable if concepto else True,
            })
            acc['total'] += line.total
        return lineas

    def _empleado(self, slip, lineas):
        emp, version = slip.employee_id, slip.version_id
        sd = slip.l10n_mx_daily_salary if 'l10n_mx_daily_salary' in slip._fields else 0.0
        horas_dia = (version.resource_calendar_id.hours_per_day or 8.0) if version else 8.0
        registro = ''
        if version and 'l10n_mx_employer_registration' in version._fields:
            registro = version.l10n_mx_employer_registration or ''
        return {
            'id': emp.id,
            'clave': emp.registration_number or '',
            'nombre': emp.name,
            'rfc': emp.l10n_mx_rfc or '',
            'curp': emp.l10n_mx_curp or '',
            'nss': emp.ssnid or '',
            'fecha_alta': (version.contract_date_start or version.date_start) if version else False,
            'puesto': slip.job_id.name or emp.job_title or '',
            'departamento': slip.department_id.name or '',
            # La selección de schedule_pay es una función en Odoo 19: se lee ya resuelta.
            'periodicidad': dict(version._fields['schedule_pay']._description_selection(self.env)).get(
                version.schedule_pay, '') if version else '',
            'sueldo': version.wage if version else 0.0,
            'salario_diario': sd,
            'horas_dia': horas_dia,
            'salario_hora': round(sd / horas_dia, 2) if horas_dia else 0.0,
            'sdi': lineas.get('INT_DAY_WAGE', {}).get('total', 0.0),
            'dias': lineas.get('DIAS_IMSS', {}).get('total', 0.0),
            'registro_patronal': registro or slip.company_id.l10n_mx_imss_id or '',
        }

    def _qb_datos(self):
        """Todo lo que imprimen el PDF y el Excel."""
        self.ensure_one()
        slips = self._recibos()
        conceptos = self.env['qb.nomina.concepto.noi'].search([])._qb_para_calculo()
        recibos = []
        for slip in slips:
            lineas = self._lineas(slip)
            # Claves del catálogo de NOI de su nómina (S-, Q-, C-; sin prefijo, la periodicidad del contrato).
            nomina = nomina_del_recibo(slip.employee_id.registration_number, slip.version_id.schedule_pay)
            renglones = conceptos_de_recibo(lineas, conceptos_para(conceptos, nomina))
            neto = lineas.get('NET', {}).get('total')
            recibos.append({
                'slip': slip,
                'empleado': self._empleado(slip, lineas),
                'periodo': (slip.date_from, slip.date_to),
                'lote': slip.payslip_run_id.name or '',
                'renglones': renglones,
                'percepciones': [r for r in renglones if r['tipo'] == 'percepcion'],
                'deducciones': [r for r in renglones if r['tipo'] == 'deduccion'],
                'totales': totales_de_recibo(renglones, neto),
            })
        llaves = None
        if self.concepto_ids:
            llaves = {c._qb_llave() for c in self.concepto_ids}
        fechas = [r['periodo'] for r in recibos]
        company = self.company_id
        return {
            'empresa': company.name,
            'rfc': company.vat or '',
            'registro_patronal': company.l10n_mx_imss_id or '',
            'desde': min(f[0] for f in fechas),
            'hasta': max(f[1] for f in fechas),
            'lotes': ', '.join(sorted({r['lote'] for r in recibos if r['lote']})),
            'recibos': recibos,
            'resumen': resumen(recibos),
            'por_concepto': por_concepto(recibos, llaves),
            'con_diferencia': [r for r in recibos if abs(r['totales']['diferencia']) >= 0.01],
            'impreso': fields.Datetime.context_timestamp(self, fields.Datetime.now()),
            'usuario': self.env.user.name,
        }

    @staticmethod
    def qb_dinero(valor):
        return '{:,.2f}'.format(valor or 0.0)

    @staticmethod
    def qb_fecha(valor):
        return valor.strftime('%d/%m/%Y') if valor else ''

    # --- acciones -----------------------------------------------------------
    def action_generar(self):
        self.ensure_one()
        self._recibos()  # valida filtros antes de abrir el PDF
        if self.formato == 'pdf':
            xmlid = {'nomina': 'quimibond_nomina.action_report_qb_nomina_noi',
                     'percepcion_deduccion': 'quimibond_nomina.action_report_qb_percepcion_deduccion',
                     'incidencias': 'quimibond_nomina.action_report_qb_incidencias'}[self.reporte]
            return self.env.ref(xmlid).report_action(self)
        if self.reporte == 'incidencias':
            datos = self._qb_incidencias()
            contenido = self._xlsx_incidencias(datos)
        else:
            datos = self._qb_datos()
            contenido = (self._xlsx_nomina(datos) if self.reporte == 'nomina'
                         else self._xlsx_percepcion_deduccion(datos))
        titulo = {'nomina': 'Reporte de la nomina', 'percepcion_deduccion': 'Percepcion deduccion',
                  'incidencias': 'Incidencias'}[self.reporte]
        if self.nomina != 'todas':
            titulo += ' ' + dict(self._fields['nomina']._description_selection(self.env))[self.nomina]
        if self.modo == 'lote' and len(self.payslip_run_ids) == 1:
            titulo += ' ' + ''.join(ch for ch in self.payslip_run_ids.name if ch.isalnum() or ch in ' -_')[:60]
        nombre = '%s %s al %s.xlsx' % (titulo.strip(), datos['desde'].strftime('%Y-%m-%d'),
                                      datos['hasta'].strftime('%Y-%m-%d'))
        self.write({'archivo': base64.b64encode(contenido), 'archivo_nombre': nombre})
        return {
            'type': 'ir.actions.act_url',
            'url': '/web/content/?model=%s&id=%d&field=archivo&filename_field=archivo_nombre&download=true'
                   % (self._name, self.id),
            'target': 'self',
        }

    def _nombre_reporte(self):
        self.ensure_one()
        etiqueta = dict(self._fields['reporte']._description_selection(self.env))[self.reporte]
        if self.modo == 'lote' and len(self.payslip_run_ids) == 1:
            return '%s - %s' % (etiqueta, self.payslip_run_ids.name)
        return etiqueta

    # --- lista de incidencias ----------------------------------------------
    def _qb_incidencias(self):
        """Lo que imprimen el PDF y el Excel de la «Lista de incidencias» (1.41.0): un renglón por recibo
        con días pagados por tipo, entradas del recibo y ausencias aprobadas del periodo."""
        self.ensure_one()
        slips = self._recibos()
        empleados = slips.employee_id
        desde, hasta = min(slips.mapped('date_from')), max(slips.mapped('date_to'))
        leaves = self.env['hr.leave'].sudo().search([
            ('employee_id', 'in', empleados.ids), ('state', 'in', ESTADOS_AUSENCIA),
            ('request_date_from', '<=', hasta), ('request_date_to', '>=', desde),
        ], order='request_date_from')
        estados = dict(self.env['hr.leave']._fields['state']._description_selection(self.env))
        tipos_dias, entradas_nombres = {}, {}
        renglones, detalle = [], []
        for slip in slips:
            emp = slip.employee_id
            nomina = nomina_del_recibo(emp.registration_number, slip.version_id.schedule_pay)
            dias = {}
            for wd in slip.worked_days_line_ids:
                tipo = wd.work_entry_type_id
                llave = tipo.code or tipo.name or ''
                tipos_dias.setdefault(llave, tipo.name or llave)
                dias[llave] = dias.get(llave, 0.0) + (wd.number_of_days or 0.0)
            entradas = {}
            for entrada in slip.input_line_ids:
                tipo = entrada.input_type_id
                llave = tipo.code or tipo.name or ''
                entradas_nombres.setdefault(llave, tipo.name or llave)
                entradas[llave] = entradas.get(llave, 0.0) + (entrada.amount or 0.0)
            ausencias = {cat: 0.0 for cat, _e in AUSENCIAS}
            for leave in leaves.filtered(lambda l: l.employee_id == emp):
                tipo = leave.holiday_status_id
                cat = categoria_ausencia(tipo.work_entry_type_id.code, tipo.unpaid if 'unpaid' in tipo._fields else False)
                en_periodo = dias_en_periodo(leave.request_date_from, leave.request_date_to,
                                             leave.number_of_days, slip.date_from, slip.date_to)
                if not en_periodo:
                    continue
                if leave.state == 'validate':
                    ausencias[cat] += en_periodo
                detalle.append({
                    'clave': emp.registration_number or '', 'nombre': emp.name,
                    'tipo': tipo.name or '', 'categoria': dict(AUSENCIAS)[cat],
                    'desde': leave.request_date_from, 'hasta': leave.request_date_to,
                    'dias': r2(leave.number_of_days or 0.0), 'en_periodo': en_periodo,
                    'estado': estados.get(leave.state, leave.state),
                    'aprobada': leave.state == 'validate', 'motivo': leave.name or '',
                })
            periodicidad, sede = periodicidad_y_sede(nomina)
            renglones.append({
                'clave': emp.registration_number or '', 'nombre': emp.name,
                'nomina': NOMINA_ETIQUETA.get(nomina, 'Otra'), 'periodicidad': periodicidad, 'sede': sede,
                'departamento': slip.department_id.name or '',
                'puesto': slip.job_id.name or emp.job_title or '',
                'periodo': (slip.date_from, slip.date_to), 'lote': slip.payslip_run_id.name or '',
                'dias': dias, 'entradas': entradas, 'ausencias': {k: r2(v) for k, v in ausencias.items()},
            })
        cols_dias = sorted(tipos_dias, key=lambda c: (c != 'WORK100', tipos_dias[c]))
        cols_entradas = orden_entradas(entradas_nombres)
        cols_aus = [c for c, _e in AUSENCIAS]
        totales = {
            'dias': {c: r2(sum(r['dias'].get(c, 0.0) for r in renglones)) for c in cols_dias},
            'entradas': {c: r2(sum(r['entradas'].get(c, 0.0) for r in renglones)) for c in cols_entradas},
            'ausencias': {c: r2(sum(r['ausencias'][c] for r in renglones)) for c in cols_aus},
        }
        company = self.company_id
        return {
            'empresa': company.name, 'rfc': company.vat or '',
            'registro_patronal': company.l10n_mx_imss_id or '',
            'desde': desde, 'hasta': hasta,
            'lotes': ', '.join(sorted({r['lote'] for r in renglones if r['lote']})),
            'renglones': renglones, 'detalle': detalle,
            'cols_dias': [(c, tipos_dias[c]) for c in cols_dias],
            'cols_entradas': [(c, entradas_nombres[c]) for c in cols_entradas],
            'cols_ausencias': list(AUSENCIAS),
            'totales': totales,
            'con_incidencias': sum(1 for r in renglones if any(r['entradas'].get(c) for c in cols_entradas)
                                   or any(r['ausencias'].values())),
            'impreso': fields.Datetime.context_timestamp(self, fields.Datetime.now()),
            'usuario': self.env.user.name,
        }

    @staticmethod
    def qb_num(valor):
        """Días y horas: sin decimales si es entero, si no con dos; vacío si es cero."""
        if not valor:
            return ''
        return ('%d' % valor) if float(valor).is_integer() else '{:,.2f}'.format(valor)

    def _xlsx_incidencias(self, datos):
        salida, libro, fmt = self._libro()
        hoja = libro.add_worksheet('Incidencias')
        fila = self._xlsx_encabezado(hoja, fmt, datos, 'Lista de incidencias')
        fijos = ['Clave', 'Nombre del trabajador', 'Nómina', 'Periodicidad', 'Sede', 'Departamento', 'Puesto',
                 'Periodo']
        enc = (fijos + ['Días: %s' % n for _c, n in datos['cols_dias']]
               + [n for _c, n in datos['cols_ausencias']] + [n for _c, n in datos['cols_entradas']])
        for j, texto in enumerate(enc):
            hoja.write(fila, j, texto, fmt['enc'])
        hoja.set_row(fila, 45)
        hoja.autofilter(fila, 0, fila, len(enc) - 1)
        hoja.freeze_panes(fila + 1, 2)
        primera = fila + 2
        for r in datos['renglones']:
            fila += 1
            hoja.write_row(fila, 0, [r['clave'], r['nombre'], r['nomina'], r['periodicidad'], r['sede'],
                                     r['departamento'], r['puesto'],
                                     '%s al %s' % (self.qb_fecha(r['periodo'][0]), self.qb_fecha(r['periodo'][1]))])
            valores = ([r['dias'].get(c, 0.0) for c, _n in datos['cols_dias']]
                       + [r['ausencias'][c] for c, _n in datos['cols_ausencias']]
                       + [r['entradas'].get(c, 0.0) for c, _n in datos['cols_entradas']])
            for j, v in enumerate(valores, start=len(fijos)):
                if v:
                    hoja.write_number(fila, j, v, fmt['num'])
        fila += 1
        hoja.write(fila, 1, 'Total (%d recibos)' % len(datos['renglones']), fmt['tot'])
        for j in range(len(fijos), len(enc)):
            col = xlsx_col(j)
            hoja.write_formula(fila, j, '=SUM(%s%d:%s%d)' % (col, primera, col, fila), fmt['dinero_tot'])
        hoja.set_column(0, 0, 8)
        hoja.set_column(1, 1, 36)
        hoja.set_column(2, 6, 14)
        hoja.set_column(7, 7, 22)
        hoja.set_column(8, len(enc), 12)

        det = libro.add_worksheet('Ausencias')
        fila = self._xlsx_encabezado(det, fmt, datos, 'Ausencias del periodo (app Vacaciones)')
        enc = ['Clave', 'Nombre del trabajador', 'Tipo de ausencia', 'Columna', 'Desde', 'Hasta', 'Días',
               'Días en el periodo', 'Estado', 'Descripción']
        for j, texto in enumerate(enc):
            det.write(fila, j, texto, fmt['enc'])
        det.autofilter(fila, 0, fila, len(enc) - 1)
        det.freeze_panes(fila + 1, 2)
        for a in datos['detalle']:
            fila += 1
            det.write_row(fila, 0, [a['clave'], a['nombre'], a['tipo'], a['categoria']])
            if a['desde']:
                det.write_datetime(fila, 4, a['desde'], fmt['fecha'])
            if a['hasta']:
                det.write_datetime(fila, 5, a['hasta'], fmt['fecha'])
            det.write_number(fila, 6, a['dias'], fmt['num'])
            det.write_number(fila, 7, a['en_periodo'], fmt['num'])
            det.write(fila, 8, a['estado'] + ('' if a['aprobada'] else ' (no suma)'))
            det.write(fila, 9, a['motivo'])
        det.set_column(0, 0, 8)
        det.set_column(1, 1, 36)
        det.set_column(2, 3, 26)
        det.set_column(4, 7, 12)
        det.set_column(8, 8, 20)
        det.set_column(9, 9, 40)
        libro.close()
        return salida.getvalue()

    # --- Excel --------------------------------------------------------------
    @staticmethod
    def _libro():
        import xlsxwriter
        salida = io.BytesIO()
        libro = xlsxwriter.Workbook(salida, {'in_memory': True})
        fmt = {
            'titulo': libro.add_format({'bold': True, 'font_size': 12}),
            'enc': libro.add_format({'bold': True, 'bg_color': '#D9D9D9', 'border': 1, 'text_wrap': True,
                                     'valign': 'vcenter'}),
            'dinero': libro.add_format({'num_format': '#,##0.00'}),
            'dinero_tot': libro.add_format({'num_format': '#,##0.00', 'bold': True, 'top': 1}),
            'tot': libro.add_format({'bold': True, 'top': 1}),
            'fecha': libro.add_format({'num_format': 'dd/mm/yyyy'}),
            'num': libro.add_format({'num_format': '0.00'}),
        }
        return salida, libro, fmt

    def _xlsx_encabezado(self, hoja, fmt, datos, titulo):
        hoja.write(0, 0, datos['empresa'], fmt['titulo'])
        hoja.write(1, 0, '%s   RFC: %s   Registro patronal: %s' % (titulo, datos['rfc'], datos['registro_patronal']))
        hoja.write(2, 0, 'Periodo: %s al %s   %s' % (self.qb_fecha(datos['desde']), self.qb_fecha(datos['hasta']),
                                                     datos['lotes']))
        return 4

    def _xlsx_nomina(self, datos):
        salida, libro, fmt = self._libro()
        res = datos['resumen']
        cols_p = res['percepciones']
        cols_d = res['deducciones']
        cols_i = res['informativos']

        hoja = libro.add_worksheet('Nomina')
        fila = self._xlsx_encabezado(hoja, fmt, datos, 'Reporte de la nómina')
        fijos = ['Clave', 'Nombre del trabajador', 'RFC', 'CURP', 'N.S.S.', 'Fecha de alta', 'Puesto',
                 'Departamento', 'Periodo', 'Sueldo', 'Salario diario', 'SDI', 'Días trabajados']
        enc = (fijos + ['%s %s' % (c['clave'], c['nombre']) for c in cols_p] + ['Total percepciones']
               + ['%s %s' % (c['clave'], c['nombre']) for c in cols_d] + ['Total deducciones', 'Neto pagado', 'Total en especie', 'Total en efectivo']
               + ['%s %s' % (c['clave'], c['nombre']) for c in cols_i] + ['Total gravado', 'Total exento'])
        for j, texto in enumerate(enc):
            hoja.write(fila, j, texto.strip(), fmt['enc'])
        hoja.set_row(fila, 45)
        hoja.freeze_panes(fila + 1, 2)
        for rec in datos['recibos']:
            fila += 1
            e, t = rec['empleado'], rec['totales']
            por_llave = {r['llave']: r['importe'] for r in rec['renglones']}
            valores = [e['clave'], e['nombre'], e['rfc'], e['curp'], e['nss'], e['fecha_alta'], e['puesto'],
                       e['departamento'], '%s al %s' % (self.qb_fecha(rec['periodo'][0]),
                                                        self.qb_fecha(rec['periodo'][1])),
                       e['sueldo'], e['salario_diario'], e['sdi'], e['dias']]
            valores += [por_llave.get(c['llave'], 0.0) for c in cols_p] + [t['percepciones']]
            valores += [por_llave.get(c['llave'], 0.0) for c in cols_d] + [t['deducciones'], t['neto'], t['especie'],
                                                                            t['efectivo']]
            valores += [por_llave.get(c['llave'], 0.0) for c in cols_i] + [t['gravado'], t['exento']]
            for j, v in enumerate(valores):
                if j == 5:
                    if v:
                        hoja.write_datetime(fila, j, v, fmt['fecha'])
                elif j == 12:
                    hoja.write_number(fila, j, v or 0.0, fmt['num'])
                elif j >= 9:
                    hoja.write_number(fila, j, v or 0.0, fmt['dinero'])
                else:
                    hoja.write(fila, j, v or '')
        fila += 1
        hoja.write(fila, 1, 'Total (%d recibos)' % len(datos['recibos']), fmt['tot'])
        for j in range(len(fijos), len(enc)):
            col = xlsx_col(j)
            hoja.write_formula(fila, j, '=SUM(%s%d:%s%d)' % (col, 6, col, fila), fmt['dinero_tot'])
        hoja.set_column(0, 0, 8)
        hoja.set_column(1, 1, 36)
        hoja.set_column(2, 8, 16)
        hoja.set_column(9, len(enc), 13)

        self._xlsx_detalle(libro, fmt, datos)
        self._xlsx_resumen(libro, fmt, datos)
        libro.close()
        return salida.getvalue()

    def _xlsx_detalle(self, libro, fmt, datos):
        """Un renglón por trabajador y concepto, con gravado y exento (1.25.0): para filtrar en Excel."""
        hoja = libro.add_worksheet('Detalle')
        fila = self._xlsx_encabezado(hoja, fmt, datos, 'Reporte de la nómina: detalle por concepto')
        enc = ['Clave', 'Nombre del trabajador', 'Periodo', 'Tipo', 'Clave NOI', 'Clave SAT', 'Concepto',
               'Importe', 'Gravado', 'Exento', 'En especie']
        for j, texto in enumerate(enc):
            hoja.write(fila, j, texto, fmt['enc'])
        hoja.autofilter(fila, 0, fila, len(enc) - 1)
        hoja.freeze_panes(fila + 1, 2)
        etiquetas = {'percepcion': 'Percepción', 'deduccion': 'Deducción', 'informativo': 'Informativo'}
        for rec in datos['recibos']:
            e = rec['empleado']
            periodo = '%s al %s' % (self.qb_fecha(rec['periodo'][0]), self.qb_fecha(rec['periodo'][1]))
            for r in rec['renglones']:
                fila += 1
                hoja.write_row(fila, 0, [e['clave'], e['nombre'], periodo, etiquetas[r['tipo']], r['clave'], r['sat'],
                                         r['nombre']])
                hoja.write_number(fila, 7, r['importe'], fmt['dinero'])
                if r['tipo'] == 'percepcion':
                    hoja.write_number(fila, 8, r['gravado'], fmt['dinero'])
                    hoja.write_number(fila, 9, r['exento'], fmt['dinero'])
                    hoja.write(fila, 10, 'Sí' if r.get('especie') else '')
        hoja.set_column(0, 0, 8)
        hoja.set_column(1, 1, 36)
        hoja.set_column(2, 2, 22)
        hoja.set_column(3, 5, 11)
        hoja.set_column(6, 6, 30)
        hoja.set_column(7, 10, 13)

    def _xlsx_resumen(self, libro, fmt, datos):
        res = datos['resumen']
        hoja = libro.add_worksheet('Resumen')
        fila = self._xlsx_encabezado(hoja, fmt, datos, 'Resumen por concepto')
        for j, texto in enumerate(['Tipo', 'Clave NOI', 'Clave SAT', 'Descripción', 'Importe', 'Importe gravado',
                                   'Importe exento', 'Trabajadores']):
            hoja.write(fila, j, texto, fmt['enc'])
        etiquetas = {'percepcion': 'Percepción', 'deduccion': 'Deducción', 'informativo': 'Informativo'}
        for f in res['percepciones'] + res['deducciones'] + res['informativos']:
            fila += 1
            hoja.write_row(fila, 0, [etiquetas[f['tipo']], f['clave'], f['sat'], f['nombre']])
            hoja.write_number(fila, 4, f['importe'], fmt['dinero'])
            if f['tipo'] == 'percepcion':
                hoja.write_number(fila, 5, f['gravado'], fmt['dinero'])
                hoja.write_number(fila, 6, f['exento'], fmt['dinero'])
            hoja.write_number(fila, 7, f['trabajadores'])
        fila += 2
        for texto, valor in [('Total de percepciones', res['total_percepciones']),
                             ('Total gravable', res['total_gravado']), ('Total exento', res['total_exento']),
                             ('Total de deducciones', res['total_deducciones']), ('Neto pagado', res['neto']),
                             ('Total en especie', res['total_especie']), ('Total en efectivo', res['total_efectivo']),
                             ('Subsidio para el empleo aplicado', res['total_informativo'])]:
            hoja.write(fila, 3, texto, fmt['tot'])
            hoja.write_number(fila, 4, valor, fmt['dinero_tot'])
            fila += 1
        hoja.write(fila, 3, 'Recibos')
        hoja.write_number(fila, 4, res['recibos'])
        if res['diferencia']:
            fila += 1
            hoja.write(fila, 3, 'Diferencia neto del recibo contra percepciones − deducciones (revisar catálogo)')
            hoja.write_number(fila, 4, res['diferencia'], fmt['dinero'])
        hoja.set_column(0, 2, 11)
        hoja.set_column(3, 3, 40)
        hoja.set_column(4, 7, 15)

    def _xlsx_percepcion_deduccion(self, datos):
        salida, libro, fmt = self._libro()
        hoja = libro.add_worksheet('Percepcion deduccion')
        fila = self._xlsx_encabezado(hoja, fmt, datos, 'Percepción/deducción')
        for j, texto in enumerate(['Tipo', 'Clave NOI', 'Clave SAT', 'Concepto', 'Clave', 'Nombre del trabajador',
                                   'Percepciones', 'Deducciones', 'Gravado', 'Exento']):
            hoja.write(fila, j, texto, fmt['enc'])
        hoja.autofilter(fila, 0, fila, 9)
        hoja.freeze_panes(fila + 1, 0)
        etiquetas = {'percepcion': 'Percepción', 'deduccion': 'Deducción', 'informativo': 'Deducción'}
        for c in datos['por_concepto']:
            col = 6 if c['tipo'] == 'percepcion' else 7
            for e in c['empleados']:
                fila += 1
                hoja.write_row(fila, 0, [etiquetas[c['tipo']], c['clave'], c['sat'], c['nombre'], e['clave'],
                                         e['nombre']])
                hoja.write_number(fila, col, e['importe'], fmt['dinero'])
                if c['tipo'] == 'percepcion':
                    hoja.write_number(fila, 8, e['gravado'], fmt['dinero'])
                    hoja.write_number(fila, 9, e['exento'], fmt['dinero'])
        hoja.set_column(0, 2, 11)
        hoja.set_column(3, 3, 30)
        hoja.set_column(4, 4, 8)
        hoja.set_column(5, 5, 36)
        hoja.set_column(6, 9, 14)

        tot = libro.add_worksheet('Totales por concepto')
        fila = self._xlsx_encabezado(tot, fmt, datos, 'Percepción/deducción: totales')
        for j, texto in enumerate(['Tipo', 'Clave NOI', 'Clave SAT', 'Concepto', 'Trabajadores', 'Percepciones',
                                   'Deducciones', 'Gravado', 'Exento']):
            tot.write(fila, j, texto, fmt['enc'])
        for c in datos['por_concepto']:
            fila += 1
            tot.write_row(fila, 0, [etiquetas[c['tipo']], c['clave'], c['sat'], c['nombre'], len(c['empleados'])])
            tot.write_number(fila, 5 if c['tipo'] == 'percepcion' else 6, c['total'], fmt['dinero'])
            if c['tipo'] == 'percepcion':
                tot.write_number(fila, 7, c['gravado'], fmt['dinero'])
                tot.write_number(fila, 8, c['exento'], fmt['dinero'])
        tot.set_column(0, 2, 11)
        tot.set_column(3, 3, 30)
        tot.set_column(4, 8, 14)
        libro.close()
        return salida.getvalue()


def xlsx_col(indice):
    """0 → A, 25 → Z, 26 → AA."""
    texto = ''
    indice += 1
    while indice:
        indice, resto = divmod(indice - 1, 26)
        texto = chr(65 + resto) + texto
    return texto
