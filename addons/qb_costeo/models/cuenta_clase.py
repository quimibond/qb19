# -*- coding: utf-8 -*-
"""Clasificación de cuentas del mayor: cada cuenta de resultados dice a qué
bucket va y, si es gasto de fábrica, de qué centro es (con su porcentaje).

Una cuenta sin clasificar es gasto invisible para el costeo. El cron diario
avisa de las cuentas nuevas; la acción «Sin clasificar» las lista.
"""
import logging

from odoo import api, fields, models
from odoo.exceptions import ValidationError

_logger = logging.getLogger(__name__)

BUCKETS = [
    ('ventas', 'Ventas'),
    ('mp', 'Materia prima (costo primo y ajustes de inventario)'),
    ('energia', 'Energía y consumibles (variable del centro)'),
    ('fijo', 'Fijo del centro (renta, mantenimiento, depreciación)'),
    ('nomina', 'Nómina de fábrica (se reparte por RH)'),
    ('operacion', 'Operación (administración y ventas)'),
    ('absorcion', 'Absorción por centro de trabajo (contra 504.01.0099)'),
    ('financiero', 'Resultado financiero (no es costo)'),
    ('no_costeo', 'Fuera del costeo'),
]

# Buckets que se reparten a centros.
BUCKETS_CENTRO = ('energia', 'fijo', 'nomina')


class QbCuentaClase(models.Model):
    _name = 'qb.cuenta.clase'
    _description = 'Clasificación de cuenta para el costeo'
    _order = 'account_id, centro_id'
    _rec_name = 'account_id'

    account_id = fields.Many2one(
        'account.account', required=True, index=True, ondelete='cascade')
    bucket = fields.Selection(BUCKETS, required=True)
    centro_id = fields.Many2one(
        'qb.centro',
        help='Centro al que va el gasto. Vacío en «energia», «fijo» o '
             '«nomina» = se reparte entre los directos con la llave del '
             'período.')
    pct = fields.Float(
        string='% de la cuenta', default=100.0,
        help='Una cuenta puede partirse entre centros con varias filas; la '
             'suma por cuenta debe dar 100. No aplica con reparto «Por metros '
             'producidos».')
    reparto = fields.Selection([
        ('pct', 'Por porcentaje'),
        ('metros', 'Por metros producidos'),
        ('kg', 'Por kilos producidos'),
    ], string='Reparto', default='pct', required=True,
        help='1.23.0, solo energía: «Por kilos producidos» divide el gasto '
             'de la cuenta entre los kilos de tela que produjeron los '
             'centros de sus filas (metros × peso por metro de cada '
             'artículo) y cada producto que pasa por el centro paga ese $/kg '
             '× sus kilos por unidad: el gas y el agua dependen de los kilos '
             'que se secan, no de los metros (una tela ligera no paga lo '
             'mismo que una pesada). No entra a la tarifa del centro. '
             '1.18.0, solo energía: «Por metros producidos» divide el gasto '
             'de la cuenta entre los metros que produjeron los centros de sus '
             'filas (un $/m igual para todos, como la hoja «Resultados de '
             'Mantenimiento») en vez de un porcentaje fijo. El $/m se calcula '
             'con los meses del parámetro «energia_metros_meses» y cada '
             'centro carga ese $/m × sus metros del mes. Los centros deben '
             'absorber «Por unidad producida». Luz: Acabado y Entretelas; '
             'gas: solo Acabado.')
    company_id = fields.Many2one(
        'res.company', required=True,
        default=lambda self: self.env.company)
    nota = fields.Char()

    @api.constrains('account_id', 'pct', 'bucket', 'centro_id', 'reparto')
    def _check_pct(self):
        """Cada fila entre 0 y 100; la suma por cuenta no pasa de 100. Que
        la suma llegue a 100 lo revisa `cuentas_mal_repartidas` (la compuerta
        del período), porque las filas se capturan una por una."""
        for rec in self:
            if rec.bucket not in BUCKETS_CENTRO and rec.centro_id:
                raise ValidationError(
                    'La cuenta %s va al bucket «%s», que no se reparte por '
                    'centro.' % (rec.account_id.code, rec.bucket))
            filas = self.search([('account_id', '=', rec.account_id.id),
                                 ('company_id', '=', rec.company_id.id)])
            if len(set(filas.mapped('reparto'))) > 1:
                raise ValidationError(
                    'Las filas de la cuenta %s deben repartirse igual: todas '
                    'por porcentaje, todas por metros o todas por kilos.'
                    % rec.account_id.code)
            if rec.reparto in ('metros', 'kg'):
                if rec.bucket != 'energia' or not rec.centro_id:
                    raise ValidationError(
                        'La cuenta %s: el reparto por metros o kilos '
                        'producidos es solo para energía y cada fila lleva '
                        'su centro.' % rec.account_id.code)
                # 1.23.0: también los centros por horas estándar de lo
                # producido (Acabado por tiempo de rama): tienen producción.
                if rec.centro_id.absorcion not in ('unidad', 'estandar'):
                    raise ValidationError(
                        'El centro %s no absorbe por unidad producida ni por '
                        'horas estándar de lo producido: no tiene producción '
                        'para repartirle la cuenta %s.'
                        % (rec.centro_id.code, rec.account_id.code))
                if len(filas.filtered(lambda f: f.centro_id == rec.centro_id)) > 1:
                    raise ValidationError(
                        'El centro %s está dos veces en la cuenta %s.'
                        % (rec.centro_id.code, rec.account_id.code))
                continue
            if not 0 < rec.pct <= 100:
                raise ValidationError('El porcentaje va entre 0 y 100.')
            total = sum(filas.mapped('pct'))
            if total > 100.01:
                raise ValidationError(
                    'La cuenta %s suma %.1f %% entre sus filas; no puede '
                    'pasar de 100.' % (rec.account_id.code, total))

    @api.model
    def cuentas_mal_repartidas(self, company=None):
        """Cuentas cuyas filas no suman 100 % (las repartidas por metros no
        usan porcentaje)."""
        company = company or self.env.company
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT account_id FROM qb_cuenta_clase
            WHERE company_id = %s AND reparto = 'pct' GROUP BY account_id
            HAVING ABS(SUM(pct) - 100) > 0.01
        """, (company.id,))
        return self.env['account.account'].browse(
            [r[0] for r in self.env.cr.fetchall()])

    # ------------------------------------------------------------------
    @api.model
    def cuentas_sin_clasificar(self, company=None):
        company = company or self.env.company
        Account = self.env['account.account']
        clasificadas = self.search([('company_id', '=', company.id)])\
            .mapped('account_id').ids
        return Account.with_company(company).search([
            ('account_type', 'in', ('income', 'income_other',
                                    'expense_direct_cost', 'expense',
                                    'expense_depreciation', 'expense_other')),
            ('id', 'not in', clasificadas),
        ])

    def action_sin_clasificar(self):
        cuentas = self.cuentas_sin_clasificar()
        return {
            'type': 'ir.actions.act_window',
            'name': 'Cuentas sin clasificar',
            'res_model': 'account.account',
            'view_mode': 'list,form',
            'domain': [('id', 'in', cuentas.ids)],
        }

    @api.model
    def cron_cuentas_nuevas(self):
        """Diario: deja en el log las cuentas de resultados sin clasificar.
        El período no cierra con cuentas sin clasificar que tengan saldo."""
        for company in self.env['qb.centro'].companias_con_costeo():
            cuentas = self.cuentas_sin_clasificar(company)
            if cuentas:
                # Una cuenta compartida puede no tener código en esta compañía.
                codigos = [c.code or c.name for c in cuentas[:20]]
                _logger.warning(
                    'qb_costeo: %d cuentas de resultados sin clasificar en '
                    '%s: %s', len(cuentas), company.name, ', '.join(codigos))
