# -*- coding: utf-8 -*-
from odoo import _, api, fields, models


CALIDAD = [('primera', 'Primera'), ('fe', 'FE'), ('segunda', 'Segunda'), ('desperdicio', 'Desperdicio')]


class QbInspeccionRollo(models.Model):
    """Un renglón de la bitácora de Inspección: un rollo con su calidad, metros, kg y defectos visuales."""
    _name = 'qb.inspeccion.rollo'
    _description = 'Rollo de la bitácora de Inspección'
    _order = 'fecha desc, folio desc, id'
    _rec_name = 'lote_texto'

    llave = fields.Char(string="Huella", required=True, index=True, readonly=True,
                        help="Huella del renglón del Excel: así no se duplica al leer el archivo de cada día.")
    fecha = fields.Date(string="Fecha", required=True, index=True, readonly=True)
    folio = fields.Integer(string="Folio", index=True, readonly=True)
    folio_id = fields.Many2one('qb.inspeccion.folio', string="Folio de liberación", readonly=True, index=True)
    articulo = fields.Char(string="Artículo (bitácora)", readonly=True)
    product_id = fields.Many2one('product.product', string="Producto", index=True, readonly=True)
    clave = fields.Char(string="Clave", readonly=True,
                        help="Número del artículo y la letra de calidad (F = FE, S = segunda, D = desperdicio).")
    calidad = fields.Selection(CALIDAD, string="Calidad", required=True, index=True, readonly=True)
    metros = fields.Float(string="Metros", digits=(16, 1), readonly=True)
    kg = fields.Float(string="Kg", digits=(16, 2), readonly=True)
    lote_texto = fields.Char(string="Lote (bitácora)", index=True, readonly=True)
    orden = fields.Char(string="Orden", index=True, readonly=True,
                        help="Orden como la escribe el libro de Calidad («21118-J»): con ella se cruzan las "
                             "mediciones de Rama e Inspección.")
    lot_ids = fields.Many2many('stock.lot', 'qb_inspeccion_rollo_lot_rel', 'rollo_id', 'lot_id',
                               string="Lote de producción", readonly=True)
    letra = fields.Char(string="Letra", readonly=True)
    rollo = fields.Char(string="Rollo", readonly=True)
    defecto_ids = fields.Many2many('qb.inspeccion.defecto', string="Defectos", readonly=True)
    defectos_texto = fields.Char(string="Defectos (como vienen)", readonly=True)
    con_defecto = fields.Boolean(string="Con defecto", index=True, readonly=True)
    archivo_id = fields.Many2one('qb.inspeccion.archivo', string="Archivo", readonly=True, ondelete='set null')

    _llave_unique = models.Constraint('UNIQUE(llave)', "Ese renglón de la bitácora ya está cargado.")

    @api.depends('lote_texto', 'rollo', 'letra', 'articulo')
    def _compute_display_name(self):
        for r in self:
            r.display_name = '%s · %s · rollo %s' % (r.articulo or '-', r.lote_texto or '-', r.rollo or r.letra or '-')

    def _qb_dominio_mediciones(self):
        """Mediciones de los libros del mismo lote; si el rollo no tiene lote, las de su orden y artículo."""
        if self.lot_ids:
            return [('lot_ids', 'in', self.lot_ids.ids), ('qb_etapa', '!=', False)]
        if not self.orden or not self.product_id:
            return [('id', '=', 0)]
        folio, _letra = self.orden.split('-', 1)
        productos = self.env['qb.calidad.volcado']._qb_productos_del_lote(self.product_id)
        return ['&', '&', ('qb_etapa', '!=', False), ('product_id', 'in', productos.ids),
                '|', ('qb_orden_libro', '=ilike', self.orden), ('qb_orden_libro', '=', folio)]

    def action_ver_mediciones(self):
        self.ensure_one()
        return self.env['quality.check']._qb_accion_mediciones(
            self._qb_dominio_mediciones(), _("Mediciones de %s", self.lote_texto or self.orden),
            {'search_default_qb_por_caracteristica': 1})

    def action_ver_lote(self):
        """Todos los rollos de la bitácora del mismo lote (o lote de la bitácora)."""
        self.ensure_one()
        action = self.env['ir.actions.act_window']._for_xml_id('qb_inspeccion_bitacora.qb_inspeccion_rollo_action')
        dominio = [('lot_ids', 'in', self.lot_ids.ids)] if self.lot_ids else [('lote_texto', '=', self.lote_texto),
                                                                               ('articulo', '=', self.articulo)]
        action.update(name=_("Rollos del lote %s", self.lote_texto), domain=dominio, context={'create': False})
        return action
