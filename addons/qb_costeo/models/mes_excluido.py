# -*- coding: utf-8 -*-
"""Meses fuera de los promedios (1.22.0).

La capacidad normal promedia 12 meses de gasto fijo y de producción. Un mes
con ajustes de cierre de año o con la planta parada no es «normal» y sube la
tarifa de todo el año: diciembre de 2025 trae 33 % más gasto fijo que el
promedio de enero a noviembre de 2026 y la mitad de las horas de tejido.
Dirección lo saca aquí, con su motivo; el promedio se hace con los meses que
quedan de la ventana (no se va más atrás a buscar otro).
"""
from odoo import api, fields, models
from odoo.exceptions import ValidationError


class QbMesExcluido(models.Model):
    _name = 'qb.mes.excluido'
    _description = 'Mes fuera de los promedios del costeo'
    _order = 'period desc'
    _rec_name = 'period'

    period = fields.Date(
        string='Mes', required=True,
        help='Cualquier día del mes; se guarda el primero.')
    motivo = fields.Char(
        required=True,
        help='Por qué el mes no es normal y quién lo decidió. Queda en cada '
             'período que lo deja fuera.')
    company_id = fields.Many2one('res.company', required=True,
                                 default=lambda self: self.env.company)

    _period_uniq = models.Constraint(
        'unique(period, company_id)', 'Ese mes ya está fuera de los promedios.')

    @api.constrains('motivo')
    def _check_motivo(self):
        for rec in self:
            if not (rec.motivo or '').strip():
                raise ValidationError('Escriba el motivo para excluir el mes.')

    @api.model_create_multi
    def create(self, vals_list):
        for vals in vals_list:
            if vals.get('period'):
                vals['period'] = fields.Date.to_date(vals['period']).replace(day=1)
        return super().create(vals_list)

    def write(self, vals):
        if vals.get('period'):
            vals['period'] = fields.Date.to_date(vals['period']).replace(day=1)
        return super().write(vals)
