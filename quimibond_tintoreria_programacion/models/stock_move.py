# -*- coding: utf-8 -*-
from odoo import _, models
from odoo.tools import float_compare, float_is_zero

PARAM_TIPOS_REQ = 'quimibond_tintoreria_programacion.tipos_requisicion_crudo'
TIPOS_REQ_DEFAULT = 'REQ-MP'


class StockPicking(models.Model):
    _inherit = 'stock.picking'

    def button_validate(self):
        """1.10.6: el tipo «Requisición MP» reserva en manual y Almacén agrega los rollos a mano en «Operaciones
        detalladas»: Odoo propone para el último rollo solo lo que falta de la demanda (31.56 de 36.22 kg). Al validar se
        completa cada rollo que quedó a medias, igual que al reservar."""
        for picking in self:
            for move in picking.move_ids:
                if move._tintoreria_es_requisicion_crudo():
                    move._tintoreria_completar_rollos()
        return super().button_validate()


class StockMove(models.Model):
    _inherit = 'stock.move'

    def _tintoreria_es_requisicion_crudo(self):
        """1.10.5: movimiento de una requisición del crudo (tela de categoría de tejido, por lote) hecha con un tipo de
        operación interno de la lista del parámetro ``quimibond_tintoreria_programacion.tipos_requisicion_crudo``
        (códigos de secuencia separados por coma; por defecto ``REQ-MP``). No toca consumos de órdenes ni otros traspasos."""
        self.ensure_one()
        if not self.picking_id or self.raw_material_production_id or self.production_id:
            return False
        if self.state in ('draft', 'done', 'cancel') or self.product_id.tracking != 'lot':
            return False
        tipo = self.picking_id.picking_type_id
        if tipo.code != 'internal':
            return False
        codigos = [c.strip() for c in self.env['ir.config_parameter'].sudo().get_param(
            PARAM_TIPOS_REQ, TIPOS_REQ_DEFAULT).split(',') if c.strip()]
        if (tipo.sequence_code or '') not in codigos:
            return False
        return self.env['tintoreria.dosificacion.mixin']._es_tejido(self.product_id)

    def _tintoreria_completar_rollos(self):
        """1.10.5 (Dirección, 2026-12-02): los rollos no se cortan. Odoo reserva exactamente la demanda, y el último rollo
        quedaba a medias (H14089-0012: 31.56 de 36.22 kg y 4.66 kg de saldo en la Ubic. 5). Aquí cada rollo reservado a
        medias se completa con lo que quede libre de ese lote en su ubicación. La requisición surte un poco más que la
        demanda y la programación ajusta la orden a lo surtido. Si parte del rollo está reservada por otra orden, no se
        toma y se avisa en el traspaso."""
        self.ensure_one()
        if not self.move_line_ids:
            return
        Quant = self.env['stock.quant']
        redondeo = self.product_uom.rounding
        completados, avisos = [], []
        for linea in self.move_line_ids.filtered(lambda ml: ml.lot_id and ml.quantity > 0):
            libre = Quant._get_available_quantity(
                self.product_id, linea.location_id, lot_id=linea.lot_id, strict=True)
            if not float_is_zero(libre, precision_rounding=redondeo) and libre > 0:
                tomado = self._update_reserved_quantity(libre, linea.location_id, lot_id=linea.lot_id, strict=True)
                if tomado:
                    completados.append((linea.lot_id.name, tomado))
            existencia = sum(Quant.search([
                ('product_id', '=', self.product_id.id), ('location_id', '=', linea.location_id.id),
                ('lot_id', '=', linea.lot_id.id)]).mapped('quantity'))
            linea.invalidate_recordset(['quantity'])
            if float_compare(linea.quantity, existencia, precision_rounding=redondeo) < 0:
                avisos.append((linea.lot_id.name, existencia - linea.quantity))
        if completados:
            self.picking_id.message_post(body=_(
                "Rollos completados al reservar el crudo: %s.",
                ', '.join('%s +%.3f kg' % (lote, kg) for lote, kg in completados)))
        if avisos:
            self.picking_id.message_post(body=_(
                "Atención: estos rollos quedaron incompletos porque el resto está reservado por otra orden: %s.",
                ', '.join('%s (faltan %.3f kg)' % (lote, kg) for lote, kg in avisos)))

    def _action_assign(self, force_qty=False):
        res = super()._action_assign(force_qty=force_qty)
        for move in self:
            if move._tintoreria_es_requisicion_crudo():
                move._tintoreria_completar_rollos()
        return res
