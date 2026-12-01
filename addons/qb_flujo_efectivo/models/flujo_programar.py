# -*- coding: utf-8 -*-
"""«Proponer fechas de pago»: llena la fecha programada de las facturas de
proveedor con las reglas de Dirección (ver ``programa.py``) y el dinero que
deja el flujo a 13 semanas. Solo propone: la aprobación es aparte."""
from odoo import _, api, fields, models
from odoo.exceptions import UserError

from . import calendario, programa


class QbFlujoProgramar(models.TransientModel):
    _name = 'qb.flujo.programar'
    _description = 'Proponer fechas de pago a proveedores'

    company_id = fields.Many2one('res.company', required=True, default=lambda self: self.env.company)
    currency_id = fields.Many2one(related='company_id.currency_id')
    fecha = fields.Date(string='Desde', required=True, default=fields.Date.context_today)
    incluir_vigentes = fields.Boolean(
        string='También las que vencen en las 13 semanas',
        help='Sin marcar (regla de Dirección): solo se programan las vencidas; las vigentes se dejan vivas y el '
             'flujo las sigue poniendo en su vencimiento. Marcado: entran a la fila en el orden de su vencimiento '
             'y nunca antes de vencer.')
    saldo_minimo = fields.Monetary(
        string='Saldo mínimo de caja', currency_field='currency_id',
        help='No se programa una factura que deje el saldo final de su semana, o de una siguiente, debajo de '
             'este importe. Sale de los supuestos del flujo.')
    dia_pago = fields.Selection(
        [(str(i), n) for i, n in enumerate(['Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado',
                                            'Domingo'])], string='Día de pago', required=True, default='4')

    @api.model
    def default_get(self, fields_list):
        vals = super().default_get(fields_list)
        config = self.env['qb.flujo.config']._para_empresa(self.env.company)
        if config:
            vals.setdefault('saldo_minimo', config.saldo_minimo)
            vals['dia_pago'] = config.dia_pago or '4'
        return vals

    # ------------------------------------------------------------------
    def _config(self):
        config = self.env['qb.flujo.config']._para_empresa(self.company_id)
        if not config:
            raise UserError(_('Primero capture los supuestos en Contabilidad → Configuración → Flujo a 13 semanas.'))
        return config

    def _fila(self, config, hoy, sems):
        """Facturas de proveedor que entran a la fila, ya ordenadas, con su importe en pesos de hoy."""
        company = config.company_id
        motor = self.env['qb.flujo.motor']
        excluir, con_facturas = motor._partners_compromisos(config)
        fuera = set(excluir)
        for ids in con_facturas.values():
            fuera |= ids  # rentas y créditos: los paga su compromiso
        fuera |= set(config.partner_traspaso_ids.commercial_partner_id.ids)
        fuera |= set(config.partner_revisar_ids.commercial_partner_id.ids)
        prioridad = set(config.partner_prioridad_ids.commercial_partner_id.ids)
        ultimo = sems[-1][1]
        moves = self.env['account.move'].search([
            ('company_id', '=', company.id), ('state', '=', 'posted'), ('move_type', '=', 'in_invoice'),
            ('payment_state', 'in', ('not_paid', 'partial')),
            ('qb_programa_estado', '!=', 'aprobada'),
        ])
        fila = []
        for move in moves:
            partner = move.commercial_partner_id
            if partner.id in fuera:
                continue
            lines = move.line_ids.filtered(
                lambda l: l.account_id.account_type == 'liability_payable' and not l.reconciled)
            importe, vence = 0.0, None
            for line in lines:
                if line.currency_id and line.currency_id != company.currency_id:
                    importe += motor._a_pesos(company, line.currency_id, line.amount_residual_currency, hoy)
                else:
                    importe += line.amount_residual
                d = line.date_maturity or move.invoice_date_due or move.date
                vence = d if vence is None else min(vence, d)
            importe = -importe
            if company.currency_id.compare_amounts(importe, 0) <= 0 or vence is None:
                continue
            if vence >= hoy and not self.incluir_vigentes:
                continue
            if vence > ultimo:
                continue
            fila.append({'id': move.id, 'move': move, 'importe': importe, 'vence': vence,
                         'desde': calendario.indice_semana(vence, sems) if vence >= hoy else 0,
                         'prioridad': partner.id in prioridad})
        fila.sort(key=lambda f: (not f['prioridad'], f['vence'], f['move'].invoice_date or f['vence'], f['id']))
        return fila

    def action_proponer(self):
        self.ensure_one()
        config = self._config()
        hoy = self.fecha
        sems = calendario.semanas(hoy)
        fila = self._fila(config, hoy, sems)
        motor = self.env['qb.flujo.motor'].with_company(config.company_id).with_context(
            qb_flujo_excluir_moves=[f['id'] for f in fila])
        base = motor.calcular(config, hoy)
        saldos = motor.totales(base)['final']
        asignacion, _final = programa.proponer(saldos, fila, self.saldo_minimo or 0.0)
        dia = int(self.dia_pago or 4)
        moneda = config.company_id.currency_id
        for lugar, f in enumerate(fila, start=1):
            move, semana = f['move'], asignacion[f['id']]
            dias_vencida = (hoy - f['vence']).days
            estado_v = (_('vencida %s días', dias_vencida) if dias_vencida > 0
                        else _('vence %s', fields.Date.to_string(f['vence'])))
            prio = _(' · proveedor prioritario') if f['prioridad'] else ''
            if semana is None:
                move.write({
                    'qb_fecha_flujo': False, 'qb_programa_estado': False,
                    'qb_programa_motivo': _('Lugar %(l)s de %(n)s, %(v)s%(p)s: no alcanza el dinero en 13 semanas '
                                            '(o espera a una anterior que no alcanza).',
                                            l=lugar, n=len(fila), v=estado_v, p=prio)})
                continue
            move.write({
                'qb_fecha_flujo': programa.dia_de_pago(sems[semana], dia), 'qb_programa_estado': 'propuesta',
                'qb_programa_motivo': _('Lugar %(l)s de %(n)s, %(v)s%(p)s: semana %(s)s, %(i)s.',
                                        l=lugar, n=len(fila), v=estado_v, p=prio, s=semana + 1,
                                        i=moneda.format(f['importe']))})
        programadas = sum(1 for f in fila if asignacion[f['id']] is not None)
        action = self.env['ir.actions.act_window']._for_xml_id('qb_flujo_efectivo.action_qb_programa_pagos')
        action['context'] = {'search_default_programadas': 1, 'search_default_por_semana': 1}
        return dict(action, name=_('Programación de pagos: %(p)s de %(n)s programadas', p=programadas, n=len(fila)))
