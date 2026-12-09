# -*- coding: utf-8 -*-
"""Avance de operaciones por producto (1.21.0).

Desde enero de 2027 la fabricación se cobra por hora máquina con horas
estándar: el estándar sale de las operaciones de la receta vigente de cada
producto. Esta lista dice, producto por producto, si su receta ya tiene las
operaciones, si cada operación trae tiempo y está en un centro de trabajo que
pertenece a un centro de costo, y qué le carga hoy el costeo mientras tanto.
Es la lista de trabajo de Ingeniería: se ordena por lo producido en 12 meses.
"""
from odoo import api, fields, models

from .horas import FUENTES, RANGO

ESTADOS = [
    ('sin_operaciones', 'Receta sin operaciones'),
    ('incompleta', 'Operaciones incompletas'),
    ('completa', 'Completa'),
    ('no_aplica', 'No lleva ruta (cambio de artículo, conversión, reproceso)'),
]


class QbProductoOperaciones(models.Model):
    _name = 'qb.producto.operaciones'
    _description = 'Avance de operaciones por producto'
    _order = 'producido_12m desc, default_code'
    _rec_name = 'product_id'

    product_id = fields.Many2one('product.product', required=True,
                                 index=True, ondelete='cascade')
    default_code = fields.Char(related='product_id.default_code', store=True,
                               string='Código')
    categ_id = fields.Many2one(related='product_id.categ_id', store=True,
                               string='Categoría del producto')
    uom_id = fields.Many2one(related='product_id.uom_id', string='Unidad')
    bom_id = fields.Many2one('mrp.bom', string='Receta vigente',
                             ondelete='cascade')
    picking_type_id = fields.Many2one(
        'stock.picking.type', string='Tipo de operación de la receta',
        help='El tipo de operación de la receta vigente: dice de qué '
             'departamento es la receta.')
    estado = fields.Selection(ESTADOS, required=True, index=True)
    n_operaciones = fields.Integer(string='Operaciones')
    centros_trabajo = fields.Char(
        string='Centros de trabajo en la receta',
        help='Los centros de trabajo de las operaciones de la receta.')
    falta = fields.Char(
        string='Qué falta',
        help='Operaciones sin tiempo, centros de trabajo que no pertenecen a '
             'ningún centro de costo y centros por los que el producto pasa '
             'según su código y no tienen operación.')
    cobra_hoy = fields.Char(
        string='Qué le carga hoy el costeo',
        help='Centros con horas o unidades propias del producto y de dónde '
             'sale el dato.')
    peor_fuente = fields.Selection(
        FUENTES, string='Peor fuente de sus horas',
        help='La fuente menos confiable entre los centros que le cargan '
             'hoy. «Estándar de la receta» es la meta.')
    producido_12m = fields.Float(
        string='Producido 12 meses', digits=(16, 0),
        help='Cantidad terminada en órdenes de fabricación de los últimos 12 '
             'meses, en la unidad del producto. Ordena la lista: primero lo '
             'que más se fabrica.')
    ordenes_12m = fields.Integer(string='Órdenes 12 meses')
    venta_12m = fields.Monetary(string='Venta 12 meses',
                                currency_field='company_currency_id')
    company_id = fields.Many2one('res.company', required=True,
                                 default=lambda self: self.env.company)
    company_currency_id = fields.Many2one(
        'res.currency', related='company_id.currency_id', string='Moneda')
    revisado_el = fields.Datetime(readonly=True)

    _product_uniq = models.Constraint(
        'unique(product_id, company_id)',
        'Ya hay una fila de avance para ese producto.')

    # ------------------------------------------------------------------
    @api.model
    def _volumenes(self):
        """({product_id: (producido, órdenes)}, {product_id: venta}) de los
        últimos 12 meses."""
        cid = self.env.company.id
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT product_id, SUM(qty_producing), COUNT(*)
            FROM mrp_production
            WHERE state = 'done' AND company_id = %s
              AND date_finished >= (CURRENT_DATE - INTERVAL '12 months')
            GROUP BY product_id
        """, (cid,))
        producido = {r[0]: (r[1] or 0.0, r[2]) for r in self.env.cr.fetchall()}
        self.env.cr.execute("""
            SELECT aml.product_id, -SUM(aml.balance)
            FROM account_move_line aml
            JOIN account_move am ON am.id = aml.move_id
            WHERE am.move_type IN ('out_invoice', 'out_refund')
              AND am.state = 'posted' AND aml.display_type = 'product'
              AND aml.product_id IS NOT NULL AND aml.company_id = %s
              AND am.invoice_date >= (CURRENT_DATE - INTERVAL '12 months')
            GROUP BY aml.product_id
        """, (cid,))
        venta = dict(self.env.cr.fetchall())
        return producido, venta

    @api.model
    def _evaluar(self, product, bom, centros, reetiquetado):
        """Valores de la fila de un producto con receta vigente."""
        Horas = self.env['qb.producto.horas']
        ops = bom.operation_ids
        faltas = []
        if bom.picking_type_id.id in reetiquetado:
            estado = 'no_aplica'
        elif not ops:
            estado = 'sin_operaciones'
        else:
            for op in ops:
                wc = op.workcenter_id
                centro = centros.filtered(lambda c: wc in c.workcenter_ids)[:1]
                if not centro:
                    faltas.append('%s no pertenece a ningún centro de costo'
                                  % wc.name)
                elif not Horas._minutos_operacion(product, bom, op, centro)[0]:
                    faltas.append('«%s» en %s sin tiempo' % (op.name, wc.name))
            drivers = Horas._drivers_por_codigo(product, bom) or set()
            for c in centros.filtered(lambda c: c.driver in drivers):
                if not (c.workcenter_ids & ops.workcenter_id):
                    faltas.append('sin operación en %s' % c.name)
            estado = 'incompleta' if faltas else 'completa'
        filas = Horas.search([('product_id', '=', product.id),
                              ('horas_propias', '>', 0)])
        etiquetas = dict(FUENTES)
        cobra = ['%s (%s)' % (h.centro_id.name, etiquetas.get(h.fuente, h.fuente))
                 for h in filas]
        peor = max(filas.mapped('fuente'), key=lambda f: RANGO.get(f, 4),
                   default=False)
        return {
            'bom_id': bom.id,
            'picking_type_id': bom.picking_type_id.id,
            'estado': estado,
            'n_operaciones': len(ops),
            'centros_trabajo': ', '.join(ops.workcenter_id.mapped('name')) or False,
            'falta': '; '.join(faltas) or False,
            'cobra_hoy': '; '.join(cobra) or False,
            'peor_fuente': peor,
        }

    @api.model
    def revisar(self, products=None):
        """Rehace las filas de `products` (default: todo producto con receta
        activa o producción en 12 meses). Un producto sin receta vigente no
        tiene fila."""
        Horas = self.env['qb.producto.horas']
        company = self.env.company
        todos = products is None
        if todos:
            products = Horas._productos_a_calcular()
        centros = self.env['qb.centro'].search(
            [('company_id', 'in', (False, company.id))])
        reetiquetado = Horas._tipos('tipos_reetiquetado', '77,147,78,106,107')
        producido, venta = self._volumenes()
        dom = [('company_id', '=', company.id)]
        if not todos:
            dom.append(('product_id', 'in', products.ids))
        existentes = {r.product_id.id: r for r in self.search(dom)}
        ahora = fields.Datetime.now()
        for product in products:
            bom = Horas._bom_vigente(product)
            if not bom:
                continue
            vals = self._evaluar(product, bom, centros, reetiquetado)
            qty, n = producido.get(product.id, (0.0, 0))
            vals.update(producido_12m=qty, ordenes_12m=n,
                        venta_12m=venta.get(product.id, 0.0), revisado_el=ahora)
            rec = existentes.pop(product.id, None)
            if rec:
                rec.write(vals)
            else:
                self.create(dict(vals, product_id=product.id,
                                 company_id=company.id))
        self.browse([r.id for r in existentes.values()]).unlink()
        return True

    @api.model
    def cron_revisar(self):
        for company in self.env['res.company'].search([]):
            self.with_company(company).revisar()

    def action_revisar_todo(self):
        self.revisar()
        return self.env['ir.actions.act_window']._for_xml_id(
            'qb_costeo.action_qb_producto_operaciones')

    def action_abrir_receta(self):
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window', 'res_model': 'mrp.bom',
            'res_id': self.bom_id.id, 'view_mode': 'form',
        }
