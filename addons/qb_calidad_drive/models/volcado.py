# -*- coding: utf-8 -*-
"""Pasar la hoja CAPTURA LAB de un libro de calidad a inspecciones con medida (``quality.check``).

Lo usan los dos orígenes de libros: Google Drive (este módulo) y los libros de Odoo Spreadsheet de
``quimibond_hojas_calidad`` (puente ``qb_hojas_calidad_sgi``). Así un mismo libro da las mismas mediciones
venga de donde venga."""
from datetime import datetime, time

from odoo import api, fields, models, _
from odoo.exceptions import UserError

from . import libro as lector

TIPOS = [('rama', "Rama"), ('inspeccion', "Revisión de tela acabada")]

# Contexto de las escrituras masivas de la lectura: ni nota de creación, ni seguidores, ni seguimiento de cambios.
SIN_CHATTER = {'mail_create_nolog': True, 'mail_create_nosubscribe': True, 'mail_notrack': True,
               'tracking_disable': True}

class QbCalidadVolcado(models.AbstractModel):
    _name = 'qb.calidad.volcado'
    _description = "Pasar un libro de calidad a mediciones"

    @api.model
    def _qb_producto(self, articulo):
        """Producto por la clave del libro, o la misma clave con «I» al frente (kg)."""
        Product = self.env['product.product'].sudo()
        articulo = (articulo or '').strip()
        if not articulo:
            return Product
        return Product.search([('default_code', '=', articulo)], limit=1) or \
            Product.search([('default_code', '=', 'I' + articulo)], limit=1)

    @api.model
    def _qb_caracteristica(self, car, tipo):
        """Lo medido a la salida de la Rama es otra etapa que lo de Revisión de tela acabada (otro rollo, otra
        especificación): va en su propio punto, «PESO · RAMA». El estudio de habilidad de Calidad
        (F-IT-P-C14-02-01) sale del libro de Rama."""
        return '%s · RAMA' % car['nombre'] if tipo == 'rama' else car['nombre']

    @api.model
    def _qb_punto(self, producto, car, tipo, origen, cache):
        """Punto de control con medida de la característica para el producto. Si no existe, se crea con la
        especificación del propio libro, «Bajo pedido» para que Odoo no genere inspecciones en las órdenes."""
        etiqueta = self._qb_caracteristica(car, tipo)
        clave = lector._norm(etiqueta)
        if clave in cache:
            return cache[clave]
        Point = self.env['quality.point'].sudo()
        test_type = self.env.ref('quality_control.test_type_measure')
        candidatos = Point.search([('product_ids', 'in', producto.ids), ('test_type_id', '=', test_type.id)])
        punto = candidatos.filtered(
            lambda p: lector._norm(p.sgi_characteristic or p.title or p.name) == clave)[:1]
        if punto and car['minimo'] is not None and not (punto.tolerance_min or punto.tolerance_max) and \
                'Creado al leer el libro' in (punto.note or ''):
            # 1.0.3: los puntos que este módulo creó sin tolerancia («MÁX -3», «MIN 40») la toman del libro.
            punto.write({'tolerance_min': car['minimo'], 'tolerance_max': car['maximo'] or 0.0})
        if not punto:
            picking_type = self.env['stock.picking.type'].sudo().search(
                [('code', '=', 'mrp_operation'), ('company_id', 'in', (producto.company_id or self.env.company).ids)],
                limit=1)
            team = self.env['quality.alert.team'].sudo().search([], limit=1)
            if not picking_type or not team:
                raise UserError(_("Falta un tipo de operación de fabricación o un equipo de calidad para crear el "
                                  "punto de control de %s.", etiqueta))
            vals = {
                'title': etiqueta.capitalize(), 'sgi_characteristic': etiqueta, 'test_type_id': test_type.id,
                'product_ids': [(6, 0, producto.ids)], 'picking_type_ids': [(6, 0, picking_type.ids)],
                'team_id': team.id, 'measure_on': 'product', 'measure_frequency_type': 'on_demand',
                'norm_unit': car['unidad'],
                'note': _("Creado al leer el libro %(libro)s (%(tipo)s). Método %(m)s, especificación «%(s)s».",
                          libro=origen, tipo=dict(TIPOS).get(tipo, ''), m=car['metodo'] or '-', s=car['spec'] or '-'),
            }
            if car['minimo'] is not None:
                vals.update(norm=car['nominal'] or 0.0, tolerance_min=car['minimo'], tolerance_max=car['maximo'] or 0.0)
            punto = Point.create(vals)
        cache[clave] = punto
        return punto

    @api.model
    def _qb_fijar_fechas(self, Check, ref_base, fechas):
        """1.0.6: la fecha de control es la del libro. Odoo pone «ahora» como fecha de control (y el usuario) cuando
        cambia el estado de una inspección; por eso la fecha se escribe aparte, al final, donde no coincide."""
        por_fecha = {}
        for check in Check.search([('qb_libro_ref', '=like', ref_base + ' · columna %')]):
            when = fechas.get(check.qb_libro_ref)
            if check.qb_libro_ref in fechas and (check.control_date or False) != when:
                por_fecha.setdefault(when, []).append(check.id)
        for when, ids in por_fecha.items():
            Check.browse(ids).write({'control_date': when})

    @api.model
    def _qb_productos_rollo(self, producto):
        """El producto del libro y su par en metros o en kg (misma clave con o sin «I» al frente)."""
        Product = self.env['product.product'].sudo()
        code = (producto.default_code or '').strip()
        if not code:
            return producto
        otro = code[1:] if code.startswith('I') else 'I' + code
        return producto | Product.search([('default_code', '=', otro)])

    @api.model
    def _qb_limites(self, punto):
        """(límite inferior, límite superior) del punto; None del lado que no tiene. Sin tolerancia: (None, None).

        Un mínimo sin máximo («MIN 40») se guarda en el punto como tolerancia mínima 40 y máxima 0: una máxima menor
        que la mínima quiere decir «sin máximo». Úselo en lugar de leer ``tolerance_min``/``tolerance_max`` directo."""
        lo, hi = punto.tolerance_min, punto.tolerance_max
        if not (lo or hi):
            return None, None
        if hi < lo:
            return lo, None
        return lo, hi

    @api.model
    def _qb_rollo(self, rollo):
        """Lote del rollo: por el nombre del rollo final (lote) o por la orden y el número de rollo."""
        texto = str(rollo.get('rollo') or '').strip()
        orden = self.env['mrp.production']
        # 1.0.6: el lote por nombre solo del mismo artículo. El «# ROLLO» del libro es casi siempre el número de rollo
        # («1», «2»): sin filtrar, tomaba el lote «1» de otro producto (43 mil mediciones con lote ajeno en main).
        producto = self.env['product.product'].browse(self.env.context.get('qb_volcado_producto'))
        productos = self._qb_productos_rollo(producto) if producto else producto
        if rollo.get('orden') and productos:
            # 1.0.8: la orden solo del mismo artículo (o su par con «I»). Hay órdenes que se llaman «1» a «5» de otros
            # productos: ligar la medición a una de ellas hacía tronar quality_mrp («… no se encuentra en la orden de
            # producción 1») y se caía la lectura de toda la carpeta.
            orden = orden.sudo().search([('name', '=', str(rollo['orden']).strip()),
                                         ('product_id', 'in', productos.ids)], limit=1)
        if not texto:
            return self.env['stock.lot'], orden
        final = self.env['mrp.rollo.final'].sudo() if 'mrp.rollo.final' in self.env else None
        rollo_final = final.search([('name', '=', texto)], limit=1) if final is not None else None
        if final is not None and not rollo_final and orden:
            num = lector.numero(texto)
            if num is not None:
                rollo_final = final.search(['|', ('production_id', '=', orden.id), ('production_m_id', '=', orden.id),
                                            ('secuencia', '=', int(num))], limit=1)
        lote = rollo_final.lot_id if rollo_final else self.env['stock.lot']
        if not lote and productos:
            lote = self.env['stock.lot'].sudo().search(
                [('name', '=', texto), ('product_id', 'in', productos.ids)], limit=1)
        if rollo_final and not orden:
            orden = rollo_final.production_m_id or rollo_final.production_id
            if orden and productos and orden.product_id not in productos:
                orden = self.env['mrp.production']
        return lote, orden

    @api.model
    def _qb_volcar(self, celdas, producto, tipo, origen, ref_base, existentes, vals_origen):
        """Pasa la hoja a inspecciones con medida y devuelve las líneas del resultado de la lectura.

        ``existentes``: inspecciones que ya salieron de este libro (se corrigen, y las que ya no están en el libro
        se borran); ``ref_base``: prefijo único del libro para ``qb_libro_ref``; ``vals_origen``: campos que ligan
        la inspección con su libro (``{'qb_hoja_id': …}`` o ``{'qb_drive_libro_id': …}``)."""
        # 1.0.7: sin notas ni seguidores en el chatter: cada inspección creada dejaba «Inspección creada» de
        # OdooBot (235 mil mensajes en main tras tres lecturas).
        self = self.with_context(**SIN_CHATTER)
        caracteristicas, rollos = lector.leer_captura(celdas)
        Check = self.env['quality.check'].sudo()
        por_ref = {c.qb_libro_ref: c for c in existentes}
        vistos, puntos, sin_lote, sin_tol = set(), {}, 0, set()
        creados = cambiados = 0
        nuevos = []
        fechas, sin_fecha, futuras = {}, 0, 0
        hoy = fields.Date.context_today(self)
        con_producto = self.with_context(qb_volcado_producto=producto.id)
        for rollo in rollos:
            lote, orden = con_producto._qb_rollo(rollo)
            if rollo.get('rollo') and not lote:
                sin_lote += 1
            # 1.0.6: sin fecha en el libro (o con una fecha que todavía no llega, mal capturada) la medición queda sin
            # fecha; antes tomaba la de la lectura y caía en la ventana del PPAP como si fuera de hoy.
            dia = rollo.get('fecha')
            if dia and dia > hoy:
                futuras += 1
                dia = None
            elif not dia:
                sin_fecha += 1
            when = datetime.combine(dia, time(12)) if dia else False
            for car in caracteristicas:
                medidas = rollo['valores'].get(car['nombre'])
                if not medidas:
                    continue
                ref = '%s · columna %s · %s' % (ref_base, lector.col_a_letras(rollo['columna']), car['nombre'])
                vistos.add(ref)
                punto = self._qb_punto(producto, car, tipo, origen, puntos)
                valor = round(sum(medidas) / len(medidas), 6)
                lie, lse = self._qb_limites(punto)
                if lie is not None or lse is not None:
                    estado = 'pass' if (lie is None or valor >= lie) and (lse is None or valor <= lse) else 'fail'
                else:
                    estado = 'none'
                    sin_tol.add(car['nombre'])
                nota = _("%(o)s. Rollo %(r)s, orden %(ord)s, evento %(e)s, laboratorista %(l)s. Repeticiones: %(m)s.",
                         o=origen, r=rollo.get('rollo') or '-', ord=rollo.get('orden') or '-', e=rollo['evento'],
                         l=rollo.get('laboratorista') or '-', m=', '.join('%g' % m for m in medidas))
                vals = {'measure': valor, 'quality_state': estado, 'lot_ids': [(6, 0, lote.ids)],
                        'control_date': when, 'note': nota,
                        'production_id': orden.id if orden else False}
                fechas[ref] = when
                check = por_ref.get(ref)
                if check:
                    if check.measure != valor or check.quality_state != estado or check.lot_ids != lote or \
                            (check.control_date or False) != when:
                        check.write(vals)
                        cambiados += 1
                    continue
                vals.update(vals_origen, point_id=punto.id, product_id=producto.id,
                            test_type_id=punto.test_type_id.id, team_id=punto.team_id.id,
                            company_id=producto.company_id.id or self.env.company.id, title=punto.title,
                            qb_libro_ref=ref)
                nuevos.append(vals)
                creados += 1
        if nuevos:
            Check.create(nuevos)  # en un solo create: un libro de Inspección trae miles de mediciones
        self._qb_fijar_fechas(Check, ref_base, fechas)
        borrar = Check.browse([c.id for r, c in por_ref.items() if r not in vistos])
        borrados = len(borrar)
        borrar.unlink()
        partes = [_("%(n)s rollo(s) con mediciones en %(c)s característica(s): %(a)s nuevas, %(m)s cambiadas, "
                    "%(b)s borradas (ya no están en el libro).", n=len(rollos), c=len(caracteristicas), a=creados,
                    m=cambiados, b=borrados)]
        if sin_lote:
            partes.append(_("%s rollo(s) sin lote encontrado en Odoo (cuentan para el Cpk, sin trazabilidad).",
                            sin_lote))
        if sin_fecha or futuras:
            partes.append(_("%(s)s rollo(s) sin fecha en el libro y %(f)s con fecha futura (mal capturada): quedan "
                            "sin fecha y no entran a las ventanas por fecha del PPAP.", s=sin_fecha, f=futuras))
        if sin_tol:
            partes.append(_("Sin tolerancia numérica en el libro (no se dictaminan): %s.", ', '.join(sorted(sin_tol))))
        return partes


class QualityCheck(models.Model):
    _inherit = 'quality.check'

    qb_libro_ref = fields.Char(string="Celda del libro", readonly=True, index=True, copy=False,
                               help="Libro, columna (rollo) y característica de donde salió la medición: la "
                                    "identifica para no duplicarla al volver a leer el libro.")
    qb_drive_libro_id = fields.Many2one('qb.calidad.drive.libro', string="Libro en Drive", readonly=True,
                                        index=True, ondelete='set null', copy=False,
                                        help="Libro de Calidad en Google Drive de donde salió esta medición.")
