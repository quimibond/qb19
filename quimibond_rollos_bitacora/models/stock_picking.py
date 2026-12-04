# -*- coding: utf-8 -*-
"""Traslados abiertos de rollos de acabado para Almacén (3.33.0, Dirección, 2026-12-03).

* **DESPERDICIOS ACABADO** (Ubic. 10 → 17): lo crea la orden en kg al cerrar, con una línea por etiqueta física
  (lote del mes de Rama, cada bolsa de orillas y cada rollo de Juntar Tramos).
* **ENTRADA PRODUCTO TERMINADO** (Ubic. 10 → ``Toluca/Stock``): lo crea la orden en metros al cerrar, con una línea por rollo
  y el destino de cada uno (PQ → 14, FE → 15, Segunda → 16; Desarrollo → 31).

Los dos quedan reservados y abiertos. Almacén lee la etiqueta de cada rollo (escaneo de ``mrp_caja_surtido``): la lectura
marca la línea como leída (``picked``), y el traslado no se valida con etiquetas sin leer. Si el rollo no está en las
líneas (Almacén las limpió para escanear desde cero), la lectura lo agrega con su destino según su clasificación.
"""
import re

from odoo import models, _
from odoo.exceptions import UserError
from odoo.tools import float_compare

from .mrp_production import TIPOS_TRASLADO

# Código de barras de la etiqueta final: «metros-kg-baño-rollo» (3.25.0); el lote del rollo es «<baño>-F<rollo>».
ETIQUETA_FINAL = re.compile(r'^\d+(?:\.\d+)?[-;]\d+(?:\.\d+)?[-;](.+)[-;](\d+)$')


def _alfanumerico(texto):
    return re.sub(r'[^a-zA-Z0-9]', '', texto or '')


class StockPicking(models.Model):
    _inherit = 'stock.picking'

    def _qb_traslado_rollos(self):
        """``'DESP'`` (DESPERDICIOS ACABADO), ``'ENT'`` (ENTRADA PRODUCTO TERMINADO) o falso."""
        self.ensure_one()
        codigo = self.picking_type_id.sequence_code
        for clave, (_nombre, secuencia) in TIPOS_TRASLADO.items():
            if codigo == secuencia and self.picking_type_id.code == 'internal':
                return clave
        return False

    def _qb_orden_origen(self):
        """La orden (en kg o en metros) que generó el traslado; su nombre es el origen."""
        self.ensure_one()
        return self.env['mrp.production'].sudo().search([('name', '=', self.origin)], limit=1)

    def _qb_lotes_de_la_orden(self):
        """Los lotes que pertenecen a la orden que generó el traslado: los que salieron de sus movimientos terminados
        (tela, desperdicio de Rama, bolsas, tramos) y los de sus rollos finales. Solo esos se pueden leer (3.33.0)."""
        self.ensure_one()
        orden = self._qb_orden_origen()
        if not orden:
            raise UserError(_('El traslado %(t)s no tiene una orden de fabricación de origen (%(o)s): no se pueden leer rollos.',
                              t=self.name, o=self.origin or '-'))
        lotes = orden.move_finished_ids.move_line_ids.lot_id
        rollos = self.env['mrp.rollo.final'].sudo().search(['|', ('production_id', '=', orden.id),
                                                            ('production_m_id', '=', orden.id)])
        return lotes | rollos.lot_id

    def _qb_lote_escaneado(self, barcode):
        """El lote que corresponde a lo leído: el nombre del lote (etiqueta preliminar, de desperdicio o de bolsa) o el
        código de la etiqueta final (metros-kg-baño-rollo). Solo de los productos del traslado."""
        self.ensure_one()
        Lote = self.env['stock.lot']
        barcode = (barcode or '').strip()
        nombres = [barcode]
        final = ETIQUETA_FINAL.match(barcode)
        if final:
            nombres.append('%s-F%03d' % (final.group(1), int(final.group(2))))
        productos = self.move_ids.product_id
        propios = self._qb_lotes_de_la_orden()
        lote = propios.filtered(lambda l: l.name in nombres and l.product_id in productos)[:1]
        if not lote:  # sin guiones ni mayúsculas, entre los lotes de la orden
            limpio = _alfanumerico(barcode).upper()
            lote = propios.filtered(lambda l: l.product_id in productos and _alfanumerico(l.name).upper() == limpio)[:1]
        if not lote:
            ajeno = Lote.search([('name', 'in', nombres), ('product_id', 'in', productos.ids)], limit=1)
            if ajeno:
                raise UserError(_('El rollo %(l)s no pertenece a la orden %(o)s: no se puede ingresar en %(t)s.',
                                  l=ajeno.name, o=self.origin, t=self.name))
            raise UserError(_('Lote no encontrado en %(t)s: %(c)s', t=self.name, c=barcode))
        return lote

    def _qb_notificacion(self, titulo, mensaje, tipo='warning'):
        return {'type': 'ir.actions.client', 'tag': 'display_notification',
                'params': {'title': titulo, 'message': mensaje, 'sticky': tipo == 'warning', 'type': tipo,
                           'next': {'type': 'ir.actions.client', 'tag': 'reload'}}}

    def _qb_destino_rollo(self, lote):
        """Ubicación de un rollo que se lee sin estar en las líneas: la de su calidad (PQ → 14, FE → 15, Segunda → 16; con
        Desarrollo, PQ y FE a la 31), la misma que le dio el cierre de la orden en metros."""
        self.ensure_one()
        clasificacion = lote.clasificacion_rollo
        if clasificacion not in ('PQ', 'FE', 'SEGUNDA'):
            raise UserError(_('El lote %s no tiene clasificación (PQ, FE o Segunda): no se sabe a qué ubicación va.',
                              lote.name))
        orden = self._qb_orden_origen()
        return self.env['mrp.rollo.final']._ubicacion_almacen(clasificacion, desarrollo=orden.es_desarrollo)

    def _barcode_scan_extension(self, barcode):
        clave = self._qb_traslado_rollos() if self else False
        if not clave:
            return super()._barcode_scan_extension(barcode)
        # En el onchange del cliente ``self`` es una copia virtual del formulario: las lecturas y escrituras van al
        # registro real (las líneas se guardan en la base, como hace la lectura de mrp_caja_surtido).
        real = self._origin if self._origin else self
        return real._qb_leer_etiqueta(clave, barcode)

    def _qb_leer_etiqueta(self, clave, barcode):
        self.ensure_one()
        if self.state in ('done', 'cancel'):
            raise UserError(_('El traslado %s ya está cerrado.', self.name))
        lote = self._qb_lote_escaneado(barcode)
        linea = self.move_line_ids.filtered(lambda l: l.lot_id == lote)[:1]
        if linea:
            if linea.picked:
                return self._qb_notificacion(_('Etiqueta ya leída'), _('El lote %s ya fue leído en este traslado.', lote.name))
            linea.sudo().picked = True
            return {'type': 'ir.actions.client', 'tag': 'reload'}
        # No está precargado: se agrega con lo que hay del lote en el origen.
        quant = self.env['stock.quant'].search([
            ('lot_id', '=', lote.id), ('location_id', '=', self.location_id.id), ('quantity', '>', 0)], limit=1)
        if not quant:
            raise UserError(_('El lote %(l)s no tiene existencias en %(u)s.', l=lote.name, u=self.location_id.display_name))
        movimiento = self.move_ids.filtered(lambda m: m.product_id == lote.product_id and m.state not in ('done', 'cancel'))[:1]
        if not movimiento:
            raise UserError(_('El producto %s no es requerido en este traslado.', lote.product_id.display_name))
        destino = self._qb_destino_rollo(lote) if clave == 'ENT' else self.location_dest_id
        cantidad = lote.product_id.uom_id.round(quant.quantity)
        self.env['stock.move.line'].sudo().create({
            'picking_id': self.id, 'move_id': movimiento.id, 'product_id': lote.product_id.id, 'lot_id': lote.id,
            'quantity': cantidad, 'picked': True, 'product_uom_id': lote.product_id.uom_id.id,
            'location_id': self.location_id.id, 'location_dest_id': destino.id})
        total = sum(movimiento.move_line_ids.mapped('quantity'))
        if float_compare(total, movimiento.product_uom_qty, precision_rounding=movimiento.product_uom.rounding) > 0:
            movimiento.sudo().product_uom_qty = total  # la lectura agregó un lote que no estaba en la demanda
        return {'type': 'ir.actions.client', 'tag': 'reload'}

    def button_validate(self):
        for traslado in self:
            if not traslado._qb_traslado_rollos():
                continue
            lineas = traslado.move_line_ids.filtered('quantity')
            ajenas = lineas.filtered(lambda l: l.lot_id and l.lot_id not in traslado._qb_lotes_de_la_orden())
            if ajenas:
                raise UserError(_('El traslado %(t)s tiene rollos que no son de la orden %(o)s: %(l)s. Quítalos antes de validar.',
                                  t=traslado.name, o=traslado.origin, l=', '.join(ajenas.lot_id.mapped('name')[:10])))
            if not lineas:
                raise UserError(_('El traslado %s no tiene rollos: lee las etiquetas antes de validar.', traslado.name))
            sin_leer = lineas.filtered(lambda l: not l.picked)
            if sin_leer:
                lotes = ', '.join(sin_leer.mapped(lambda l: l.lot_id.name or l.product_id.display_name)[:15])
                raise UserError(_(
                    'Faltan %(n)s etiqueta(s) por leer en %(t)s: %(l)s%(m)s. Lee cada rollo antes de validar.',
                    n=len(sin_leer), t=traslado.name, l=lotes, m='…' if len(sin_leer) > 15 else ''))
        return super().button_validate()
