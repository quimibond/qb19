# -*- coding: utf-8 -*-
from odoo import api, fields, models, _


class MrpDesperdicioBolsa(models.Model):
    """Bolsa de DESPERDICIO ORILLAS de Rama (3.27.0, junta del piloto 26-nov-2026): la orilla que se retira en la Rama se
    junta en varias bolsas por baño; cada bolsa se pesa, tiene su lote (``<baño>-<mm-aaaa>-B01``, ...) y su etiqueta con
    código de barras. La suma de las bolsas es el Desperdicio Orillas de la orden."""
    _name = 'mrp.desperdicio.bolsa'
    _description = 'Bolsa de desperdicio de orillas de Rama'
    _order = 'production_id, numero'

    production_id = fields.Many2one('mrp.production', 'Orden (kg)', required=True, ondelete='cascade', index=True)
    numero = fields.Integer('Bolsa', required=True, readonly=True)
    name = fields.Char('Nombre de la bolsa', compute='_compute_name')
    kg = fields.Float('Kg', digits=(12, 3), required=True, readonly=True)
    lote_id = fields.Many2one('stock.lot', 'Lote', readonly=True)
    operador = fields.Char('Operador', readonly=True)
    fecha = fields.Datetime('Pesada el', readonly=True)
    manual = fields.Boolean('Captura manual', readonly=True)
    motivo = fields.Char('Motivo de la captura manual', readonly=True)

    _numero_unico = models.Constraint('UNIQUE(production_id, numero)', 'El número de bolsa no se repite en la orden.')

    @api.depends('numero')
    def _compute_name(self):
        for bolsa in self:
            bolsa.name = 'B%02d' % bolsa.numero

    def _zpl_etiqueta(self):
        """Etiqueta de la bolsa: producto, nombre, fecha, lote (con su código de barras) y los kg de ESTA bolsa."""
        self.ensure_one()
        return self.production_id._zpl_etiqueta_desperdicio(
            self.lote_id.product_id, self.lote_id, self.kg, self.fecha, bolsa=self.name)

    def action_imprimir_etiqueta(self):
        accion = self.env.ref('quimibond_rollos_bitacora.action_report_etiqueta_bolsa_orillas').report_action(self)
        accion.update({'close_on_report_download': True})
        return accion
