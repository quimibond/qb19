# -*- coding: utf-8 -*-
from odoo import _, fields, models
from odoo.exceptions import UserError

TIPOS_FACTURA = ('out_invoice', 'out_refund', 'in_invoice', 'in_refund')


class AccountMove(models.Model):
    _inherit = 'account.move'

    qb_fecha_flujo = fields.Date(
        string='Fecha programada', copy=False, tracking=True,
        help='Cuándo se programa pagar (factura de proveedor) o se espera cobrar (factura de cliente); no cambia '
             'el vencimiento. El flujo de efectivo a 13 semanas la usa en lugar del vencimiento y del atraso '
             'histórico; en una factura de cliente también gana sobre la regla de incobrable. Al cambiarla, la '
             'programación vuelve a «Propuesta».')
    qb_programa_estado = fields.Selection(
        [('propuesta', 'Propuesta'), ('aprobada', 'Aprobada')], string='Programación', copy=False,
        tracking=True, index=True,
        help='Propuesta: fecha sugerida por «Proponer fechas de pago» o capturada a mano, pendiente de '
             'aprobar. Aprobada: quien aprueba los pagos la autorizó; la propuesta automática ya no la mueve.')
    qb_programa_motivo = fields.Char(
        string='Por qué esa fecha', copy=False,
        help='Lo escribe «Proponer fechas de pago»: lugar en la fila y semana, o por qué no alcanzó.')
    qb_programa_aprobo_id = fields.Many2one('res.users', string='Aprobó el pago', copy=False, readonly=True)
    qb_programa_aprobado_el = fields.Datetime(string='Pago aprobado el', copy=False, readonly=True)

    def write(self, vals):
        # Una fecha nueva (a mano) se vuelve a aprobar; sin fecha no hay programación.
        if 'qb_fecha_flujo' in vals and 'qb_programa_estado' not in vals:
            cambian = self.filtered(lambda m: m.qb_fecha_flujo != fields.Date.to_date(vals['qb_fecha_flujo']))
            if cambian:
                extra = {'qb_programa_estado': 'propuesta' if vals['qb_fecha_flujo'] else False,
                         'qb_programa_aprobo_id': False, 'qb_programa_aprobado_el': False}
                super(AccountMove, cambian).write(dict(vals, **extra))
                resto = self - cambian
                return super(AccountMove, resto).write(vals) if resto else True
        return super().write(vals)

    # ------------------------------------------------------------------
    # Botones de la programación de pagos
    # ------------------------------------------------------------------
    def _qb_puede_aprobar(self):
        companies = self.company_id or self.env.company
        configs = self.env['qb.flujo.config'].sudo().search([('company_id', 'in', companies.ids)])
        aprobadores = configs.aprobador_ids
        if aprobadores:
            return self.env.user in aprobadores
        return self.env.user.has_group('account.group_account_manager')

    def action_qb_programa_aprobar(self):
        if not self._qb_puede_aprobar():
            raise UserError(_('Solo quien aprueba los pagos (Contabilidad → Configuración → Flujo a 13 semanas) '
                              'puede aprobar la programación.'))
        sin_fecha = self.filtered(lambda m: not m.qb_fecha_flujo)
        if sin_fecha:
            raise UserError(_('Estas facturas no tienen fecha programada: %s', ', '.join(sin_fecha.mapped('name'))))
        self.filtered(lambda m: m.qb_programa_estado != 'aprobada').write({
            'qb_programa_estado': 'aprobada', 'qb_programa_aprobo_id': self.env.user.id,
            'qb_programa_aprobado_el': fields.Datetime.now()})
        return True

    def action_qb_programa_regresar(self):
        self.filtered('qb_fecha_flujo').write({
            'qb_programa_estado': 'propuesta', 'qb_programa_aprobo_id': False, 'qb_programa_aprobado_el': False})
        return True

    def action_qb_programa_quitar(self):
        self.write({'qb_fecha_flujo': False, 'qb_programa_estado': False, 'qb_programa_motivo': False,
                    'qb_programa_aprobo_id': False, 'qb_programa_aprobado_el': False})
        return True

    def action_qb_programa_proponer(self):
        return {
            'type': 'ir.actions.act_window', 'name': _('Proponer fechas de pago'), 'res_model': 'qb.flujo.programar',
            'view_mode': 'form', 'target': 'new',
        }
