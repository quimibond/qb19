# -*- coding: utf-8 -*-
from odoo import fields, models


class ResPartner(models.Model):
    _inherit = 'res.partner'

    qb_pedimento_virtual = fields.Boolean(
        'Venta con pedimento virtual',
        help='Cliente nacional con programa IMMEX al que se vende con pedimento virtual (V1). Sus facturas '
             'deben quedar amparadas por un pedimento; las que no, salen en «Facturas sin pedimento» '
             '(auditoría de la Secretaría de Finanzas del Edomex, 2026).')
    qb_pedimento_importacion_cliente = fields.Boolean(
        'Nos manda su pedimento de importación',
        help='En la venta con pedimento virtual (V1) el cliente hace su propio pedimento de importación '
             '(Lear, por medio de SPACE). Marcado, el expediente de exportación pide ese pedimento como '
             'documento; sin marcar (Shawmut) no lo pide.')
