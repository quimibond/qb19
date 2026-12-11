# -*- coding: utf-8 -*-
from odoo import fields, models


class QbInspeccionFolio(models.Model):
    """Folio de liberación de Inspección de las hojas «CONSECUTIVO» (2024 a principios de 2026): no trae rollos ni
    defectos. Desde enero de 2026 los rollos del folio están en la bitácora por rollo."""
    _name = 'qb.inspeccion.folio'
    _description = 'Folio de liberación de Inspección'
    _order = 'folio desc'
    _rec_name = 'folio'

    folio = fields.Integer(string="Folio", required=True, index=True)
    fecha = fields.Date(string="Fecha", index=True)
    articulo = fields.Char(string="Artículo (bitácora)")
    product_id = fields.Many2one('product.product', string="Producto", index=True)
    clave = fields.Char(string="Clave")
    lote_texto = fields.Char(string="Lote (bitácora)")
    orden = fields.Char(string="Orden", index=True)
    lot_ids = fields.Many2many('stock.lot', string="Lotes de producción")
    cantidad = fields.Char(string="Cantidad (bitácora)", help="Como viene en el Excel (a veces «1068/1350»).")
    metros = fields.Float(string="Metros", digits=(16, 1), help="Solo cuando la cantidad es un número.")
    estiramiento = fields.Float(string="Estiramiento / encogimiento")
    archivo_id = fields.Many2one('qb.inspeccion.archivo', string="Archivo", ondelete='set null')
    rollo_ids = fields.One2many('qb.inspeccion.rollo', 'folio_id', string="Rollos")

    _folio_unique = models.Constraint('UNIQUE(folio)', "El folio ya existe.")
