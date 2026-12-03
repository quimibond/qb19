# -*- coding: utf-8 -*-
"""Asistente «Dispersión BBVA» (1.33.0): los archivos que RH sube a BBVA net cash
para pagar la nómina de un lote, con el layout de NOI (``models/dispersion_bbva.py``).

Sólo lee los recibos: no valida, no paga y no crea asientos."""
import base64

from odoo import _, api, fields, models
from odoo.exceptions import UserError

from ..models import dispersion_bbva as disp
from ..models.reporte_calculo import (clave_empleado_orden, conceptos_de_recibo, conceptos_para,
                                      nomina_del_recibo, totales_de_recibo)


class NominaDispersion(models.TransientModel):
    _name = 'qb.nomina.dispersion'
    _description = "Dispersión de nómina BBVA"

    payslip_run_id = fields.Many2one('hr.payslip.run', string="Lote de nómina", required=True)
    incluir_borrador = fields.Boolean(
        string="Incluir recibos en borrador",
        help="Para revisar los archivos antes de validar. Lo que se manda al banco sale de recibos validados.")
    archivo_bbva = fields.Binary(string="Mismo banco (BBVA)", readonly=True, attachment=False)
    archivo_bbva_nombre = fields.Char(readonly=True)
    archivo_interbancario = fields.Binary(string="Interbancario", readonly=True, attachment=False)
    archivo_interbancario_nombre = fields.Char(readonly=True)
    archivo_pension_bbva = fields.Binary(string="Pensión mismo banco (BBVA)", readonly=True, attachment=False)
    archivo_pension_bbva_nombre = fields.Char(readonly=True)
    archivo_pension_interbancario = fields.Binary(string="Pensión interbancario", readonly=True,
                                                  attachment=False)
    archivo_pension_interbancario_nombre = fields.Char(readonly=True)
    resumen = fields.Html(readonly=True, sanitize=True)
    generado = fields.Boolean(readonly=True)

    @api.model
    def default_get(self, fields_list):
        res = super().default_get(fields_list)
        if self.env.context.get('active_model') == 'hr.payslip.run' and self.env.context.get('active_id'):
            res['payslip_run_id'] = self.env.context['active_id']
        return res

    def _recibos(self):
        self.ensure_one()
        estados = ['validated', 'paid'] + (['draft'] if self.incluir_borrador else [])
        slips = self.env['hr.payslip'].search([('payslip_run_id', '=', self.payslip_run_id.id),
                                               ('state', 'in', estados)])
        if not slips:
            raise UserError(_("El lote no tiene recibos validados. Marque «Incluir recibos en borrador» "
                              "para revisar los archivos antes de validar."))
        return slips.sorted(lambda s: clave_empleado_orden(s.employee_id.registration_number))

    @staticmethod
    def _cuenta(empleado):
        """La cuenta principal del empleado; si no, la primera de sus cuentas."""
        cuenta = empleado.primary_bank_account_id if 'primary_bank_account_id' in empleado._fields else False
        return cuenta or empleado.bank_account_ids[:1]

    @staticmethod
    def _es_bbva(cuenta):
        banco = cuenta.bank_id
        if not banco:
            return False
        texto = ' '.join(filter(None, [banco.name, banco.bic, getattr(banco, 'l10n_mx_edi_code', '')])).upper()
        return 'BBVA' in texto or texto.startswith('BCMR') or ' BCMR' in texto

    def _pagos(self):
        """``(pagos, pensiones)``: lo que se le deposita a cada trabajador y, aparte,
        lo que se le retuvo de pensión alimenticia repartido entre sus beneficiarios."""
        Reporte = self.env['qb.nomina.reporte']
        conceptos = self.env['qb.nomina.concepto.noi'].search([])._qb_para_calculo()
        pagos, pensiones = [], []
        Beneficiario = self.env['qb.nomina.pension.beneficiario']
        for slip in self._recibos():
            lineas = Reporte._lineas(slip)
            nomina = nomina_del_recibo(slip.employee_id.registration_number, slip.version_id.schedule_pay)
            renglones = conceptos_de_recibo(lineas, conceptos_para(conceptos, nomina))
            totales = totales_de_recibo(renglones, lineas.get('NET', {}).get('total'))
            empleado = slip.employee_id
            cuenta = self._cuenta(empleado)
            clabe = cuenta.l10n_mx_edi_clabe if cuenta and 'l10n_mx_edi_clabe' in cuenta._fields else ''
            pagos.append({
                'clave': empleado.registration_number or '',
                'nombre': empleado.legal_name if 'legal_name' in empleado._fields and empleado.legal_name
                else empleado.name,
                'importe': totales.get('efectivo', totales['neto']),
                'clabe': clabe or '',
                'numero': cuenta.acc_number if cuenta else '',
                'es_bbva': self._es_bbva(cuenta) if cuenta else False,
            })
            pension = -sum(slip.line_ids.filtered(lambda l: l.code == 'CHILD_SUPPORT').mapped('total'))
            if disp.centavos(pension) <= 0:
                continue
            beneficiarios = Beneficiario.search([('employee_id', '=', empleado.id)])
            if not beneficiarios:
                pensiones.append({'clave': empleado.registration_number or '', 'importe': pension,
                                  'nombre': _("Pensión de %s", empleado.name), 'clabe': '', 'numero': '',
                                  'es_bbva': False, 'sin_beneficiario': True})
                continue
            partes = disp.repartir_pension(pension, beneficiarios.mapped('porcentaje'))
            for beneficiario, importe in zip(beneficiarios, partes):
                pensiones.append({
                    'clave': empleado.registration_number or '',
                    'nombre': beneficiario.name,
                    'importe': importe,
                    'clabe': beneficiario.clabe or '',
                    'numero': beneficiario.cuenta_bbva or '',
                    'es_bbva': bool(beneficiario.cuenta_bbva),
                })
        return pagos, pensiones

    def _resumen_html(self, res, pen):
        def dinero(valor):
            return '{:,.2f}'.format(valor)
        filas = [
            '<tr><td>Mismo banco (BBVA)</td><td class="text-end">%d</td><td class="text-end">%s</td></tr>'
            % (len(res['bbva']), dinero(disp.total(res['bbva']))),
            '<tr><td>Interbancario</td><td class="text-end">%d</td><td class="text-end">%s</td></tr>'
            % (len(res['interbancario']), dinero(disp.total(res['interbancario']))),
        ]
        if pen['bbva'] or pen['interbancario'] or pen['pendientes']:
            filas += [
                '<tr><td>Pensión mismo banco (BBVA)</td><td class="text-end">%d</td><td class="text-end">%s</td></tr>'
                % (len(pen['bbva']), dinero(disp.total(pen['bbva']))),
                '<tr><td>Pensión interbancario</td><td class="text-end">%d</td><td class="text-end">%s</td></tr>'
                % (len(pen['interbancario']), dinero(disp.total(pen['interbancario']))),
            ]
        html = ('<table class="table table-sm"><thead><tr><th>Archivo</th><th class="text-end">Trabajadores</th>'
                '<th class="text-end">Importe</th></tr></thead><tbody>%s</tbody></table>' % ''.join(filas))
        pendientes = res['pendientes'] + [
            dict(p, motivo=_("Pensión sin beneficiario dado de alta") if p.get('sin_beneficiario')
                 else _("Pensión: %s", p['motivo'])) for p in pen['pendientes']]
        if pendientes:
            pend = ''.join('<tr><td>%s</td><td>%s</td><td class="text-end">%s</td><td>%s</td></tr>' % (
                p['clave'], p['nombre'], dinero(p['importe'] or 0.0), p['motivo']) for p in pendientes)
            html += ('<p><strong>No van en los archivos (%d):</strong></p><table class="table table-sm"><thead><tr>'
                     '<th>Clave</th><th>Nombre</th><th class="text-end">Efectivo</th><th>Motivo</th></tr></thead>'
                     '<tbody>%s</tbody></table>' % (len(pendientes), pend))
        return html

    def action_generar(self):
        self.ensure_one()
        pagos, pensiones = self._pagos()
        res = disp.armar(pagos)
        pen = disp.armar(pensiones)
        nombre = (self.payslip_run_id.name or 'nomina').replace('/', '-')
        valores = {'resumen': self._resumen_html(res, pen), 'generado': True}
        for campo in ('archivo_bbva', 'archivo_interbancario', 'archivo_pension_bbva',
                      'archivo_pension_interbancario'):
            valores[campo] = False
            valores[campo + '_nombre'] = False
        if res['bbva']:
            valores['archivo_bbva'] = base64.b64encode(disp.contenido(res['bbva']).encode('ascii'))
            valores['archivo_bbva_nombre'] = 'BBVA %s.txt' % nombre
        if res['interbancario']:
            valores['archivo_interbancario'] = base64.b64encode(disp.contenido(res['interbancario']).encode('ascii'))
            valores['archivo_interbancario_nombre'] = 'Interbancario %s.txt' % nombre
        if pen['bbva']:
            valores['archivo_pension_bbva'] = base64.b64encode(disp.contenido(pen['bbva']).encode('ascii'))
            valores['archivo_pension_bbva_nombre'] = 'Pension BBVA %s.txt' % nombre
        if pen['interbancario']:
            valores['archivo_pension_interbancario'] = base64.b64encode(
                disp.contenido(pen['interbancario']).encode('ascii'))
            valores['archivo_pension_interbancario_nombre'] = 'Pension interbancario %s.txt' % nombre
        self.write(valores)
        return {
            'type': 'ir.actions.act_window',
            'res_model': self._name,
            'res_id': self.id,
            'view_mode': 'form',
            'target': 'new',
        }
