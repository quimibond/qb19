# -*- coding: utf-8 -*-
"""Lo que cada medición trae del libro además del número: etapa, orden, rollo, máquina de tejido, rama, operador,
laboratorista e hilo. Y el lote de producción por la orden del libro cuando no hay rollo final en Odoo.

No cambia el lector (``qb_calidad_drive``): se monta sobre ``qb.calidad.volcado``. El lote se busca al pasar la
medición (así el dictamen y el lote quedan en la misma escritura) y lo demás se completa al terminar de pasar el
libro, columna por columna."""
from datetime import date

from odoo import api, fields, models

from odoo.addons.qb_calidad_drive.models import libro as lector
from odoo.addons.qb_calidad_drive.models.volcado import SIN_CHATTER

from . import calculos

ETAPAS = [('rama', "Rama"), ('inspeccion', "Inspección (tela acabada)")]
# Datos del rollo que se copian a la inspección: clave del lector → campo.
DATOS_ROLLO = {'orden': 'qb_orden_libro', 'rollo': 'qb_rollo_libro', 'maquina': 'qb_maquina_tejido',
               'rama': 'qb_rama', 'operador_rama': 'qb_operador_rama', 'laboratorista': 'qb_laboratorista',
               'hilo': 'qb_hilo_lote'}


class QbCalidadVolcado(models.AbstractModel):
    _inherit = 'qb.calidad.volcado'

    @api.model
    def _qb_productos_del_lote(self, producto):
        """El producto del libro y su par en metros o en kg (misma clave con o sin «I» al frente)."""
        Product = self.env['product.product'].sudo()
        code = (producto.default_code or '').strip()
        otros = [code[1:]] if code.startswith('I') else ['I' + code]
        return producto | Product.search([('default_code', 'in', [c for c in otros if c])])

    @api.model
    def _qb_lote_por_orden(self, orden, producto):
        """Lotes de producción de la orden del libro: «20023-J» → «20023 J2» del mismo artículo."""
        folio, letra = calculos.partir_orden(orden)
        if not folio or not producto:
            return self.env['stock.lot']
        cache = self.env.context.get('qb_lotes_cache')
        clave = (folio, letra, producto.id)
        if cache is not None and clave in cache:
            return self.env['stock.lot'].browse(cache[clave])
        lotes = self.env['stock.lot'].sudo().search([
            ('name', '=ilike', folio + '%'), ('product_id', 'in', self._qb_productos_del_lote(producto).ids)])
        lotes = lotes.filtered(lambda lot: calculos.lote_de_la_orden(lot.name, folio, letra))
        if cache is not None:
            cache[clave] = lotes.ids
        return lotes

    @api.model
    def _qb_rollo(self, rollo):
        lote, orden = super()._qb_rollo(rollo)
        producto = self.env['product.product'].browse(self.env.context.get('qb_volcado_producto'))
        # Un lote que se llama solo con un número («1», «2») no es el del rollo: son lotes de carga de inventario
        # (producción tiene 111, uno por artículo) y el «# ROLLO» del libro es el número de rollo de la orden. En main
        # ligaba 8,500 mediciones de órdenes distintas al lote «1». Se descarta y manda la orden del libro.
        if lote and all(nombre.strip().isdigit() for nombre in lote.mapped('name')):
            lote = self.env['stock.lot']
        if not lote and rollo.get('orden') and producto:
            lote = self._qb_lote_por_orden(rollo['orden'], producto)
        return lote, orden

    @api.model
    def _qb_ancho_relajado(self, producto):
        """Ancho de tela relajada de la ficha de acabado del artículo, en metros: {'nominal', 'lie', 'lse', 'texto',
        'ficha'}, o None si no hay ficha, no lo trae o no tiene tolerancia.

        1.0.7 (Ventas, 10-dic-2026): el libro mide el ancho de la tela relajada, no el de venta (el del código, …160 =
        160 cm) ni el del rollo. El libro lo comparaba contra el ancho del código y casi todo salía fuera. La
        especificación de tela relajada está en la pestaña Características de la ficha («Ancho de tela relajada», con
        su tolerancia). Jose: «que Odoo lo haga»."""
        if not producto or 'ficha.tecnica.spec' not in self.env or 'qb.calidad.capacidad' not in self.env:
            return None
        cache = self.env.context.get('qb_ancho_cache')
        if cache is not None and producto.id in cache:
            return cache[producto.id]
        res = None
        ficha = self.env['qb.calidad.capacidad']._qb_ficha(producto)
        if ficha:
            spec = self.env['ficha.tecnica.spec'].sudo().search(
                [('acabado_id', '=', ficha.id), ('name', 'ilike', 'relajad'), ('kind', '=', 'num')],
                order='sequence, id', limit=1)
            if spec:
                nominal, lie, lse = calculos.limites_spec_ficha(
                    spec.spec_limit, spec.spec_nominal, spec.spec_tol_plus, spec.spec_tol_minus, spec.spec_tol_pct,
                    spec.spec_min, spec.spec_max)
                factor = calculos.factor_unidad(spec.unit or 'm', 'm')
                if factor is not None and (lie is not None or lse is not None):
                    a_m = (lambda v: None if v is None else round(v * factor, 6))
                    nominal, lie, lse = a_m(nominal), a_m(lie), a_m(lse)
                    res = {'nominal': nominal, 'lie': lie, 'lse': lse, 'ficha': ficha.display_name,
                           'texto': calculos.texto_especificacion(nominal, lie, lse)}
        if cache is not None:
            cache[producto.id] = res
        return res

    @api.model
    def _qb_punto(self, producto, car, tipo, origen, cache):
        """En el ancho de tela, el punto toma la especificación de tela relajada de la ficha (si la trae) en lugar de
        la del libro: de ahí salen el dictamen de cada rollo, los avisos, el Cpk, el certificado y el PPAP."""
        punto = super()._qb_punto(producto, car, tipo, origen, cache)
        if not calculos.es_ancho_de_tela(car.get('nombre')):
            return punto
        rel = self._qb_ancho_relajado(producto)
        factor = calculos.factor_unidad('m', punto.norm_unit or car.get('unidad') or 'm') if rel else None
        if factor is None:
            return punto
        nominal = (rel['nominal'] or 0.0) * factor
        lie = rel['lie'] * factor if rel['lie'] is not None else 0.0
        # Sin máximo: la máxima va en 0 (menor que la mínima), la regla de ``_qb_limites``.
        lse = rel['lse'] * factor if rel['lse'] is not None else 0.0
        if any(abs((punto[campo] or 0.0) - valor) > 1e-6
               for campo, valor in (('norm', nominal), ('tolerance_min', lie), ('tolerance_max', lse))):
            punto.write({'norm': nominal, 'tolerance_min': lie, 'tolerance_max': lse})
        return punto

    @api.model
    def _qb_volcar(self, celdas, producto, tipo, origen, ref_base, existentes, vals_origen):
        este = self.with_context(qb_volcado_producto=producto.id, qb_lotes_cache={}, qb_ancho_cache={},
                                 **SIN_CHATTER)
        partes = super(QbCalidadVolcado, este)._qb_volcar(
            celdas, producto, tipo, origen, ref_base, existentes, vals_origen)
        este._qb_completar_datos(celdas, tipo, ref_base)
        self.env['quality.check']._qb_revisar_alertas(ref_base)
        return partes

    @api.model
    def _qb_completar_datos(self, celdas, tipo, ref_base):
        """Etapa, especificación y datos del rollo en las inspecciones que salieron de este libro."""
        caracteristicas, rollos = lector.leer_captura(celdas)
        hoy = fields.Date.context_today(self)
        specs = {car['nombre']: car['spec'] or False for car in caracteristicas}
        # 1.0.7: en el ancho de tela, la especificación es la de tela relajada de la ficha (la que dictamina).
        rel = self._qb_ancho_relajado(self.env['product.product'].browse(self.env.context.get('qb_volcado_producto')))
        if rel:
            specs.update({nombre: rel['texto'] for nombre in specs if calculos.es_ancho_de_tela(nombre)})
        # Sin seguimiento ni notas en el chatter: son datos del libro, no cambios de una persona.
        checks = self.env['quality.check'].sudo().with_context(tracking_disable=True, mail_notrack=True).search(
            [('qb_libro_ref', '=like', ref_base + ' · columna %')])
        por_columna = {}
        for check in checks:
            columna, _sep, car = check.qb_libro_ref[len(ref_base) + len(' · columna '):].partition(' · ')
            por_columna.setdefault(columna, []).append((check, car))
        for rollo in rollos:
            vals = {campo: (str(rollo.get(clave)).strip() if rollo.get(clave) not in (None, '') else False)
                    for clave, campo in DATOS_ROLLO.items()}
            vals['qb_etapa'] = tipo
            # Una fecha futura es de captura (2029 por 2025): queda vacía, como el control_date de Drive (1.0.6).
            fecha = rollo.get('fecha')
            vals['qb_fecha_libro'] = fecha if isinstance(fecha, date) and fecha <= hoy else False
            for check, car in por_columna.get(lector.col_a_letras(rollo['columna']), []):
                nuevos = dict(vals, qb_especificacion=specs.get(car, False))
                cambio = {k: v for k, v in nuevos.items() if (check[k] or False) != v}
                if cambio:
                    check.write(cambio)


class QualityCheck(models.Model):
    _inherit = 'quality.check'

    qb_etapa = fields.Selection(ETAPAS, string="Etapa del libro", readonly=True, index=True, copy=False,
                                help="Libro de donde salió la medición: Rama (a la salida de la rama) o Inspección "
                                     "(tela acabada, la que va al cliente y al certificado).")
    qb_especificacion = fields.Char(string="Especificación del libro", readonly=True, copy=False,
                                    help="Como viene en el libro: «42 +5/-5», «MÁX -3». En el ancho de tela, si la ficha de acabado "
                                         "trae el ancho de tela relajada, es el de la ficha (WJ042Q22JNT160: «1.71 "
                                         "+0.03/-0.025»).")
    qb_orden_libro = fields.Char(string="Orden (libro)", readonly=True, index=True, copy=False,
                                 help="«# ORDEN» del libro, p. ej. 20023-J: folio y letra del lote de producción.")
    qb_rollo_libro = fields.Char(string="Rollo (libro)", readonly=True, copy=False)
    qb_fecha_libro = fields.Date(string="Fecha (libro)", readonly=True, index=True, copy=False,
                                 help="«FECHA» del rollo en el libro. Vacía si el libro no la trae o no se entiende: "
                                      "entonces la fecha de la medición es la de la lectura y no cuenta para avisos "
                                      "ni para el tablero de capacidad.")
    qb_maquina_tejido = fields.Char(string="Máquina de tejido", readonly=True, copy=False)
    qb_rama = fields.Char(string="Rama", readonly=True, copy=False)
    qb_operador_rama = fields.Char(string="Operador de rama", readonly=True, copy=False)
    qb_laboratorista = fields.Char(string="Laboratorista", readonly=True, copy=False)
    qb_hilo_lote = fields.Char(string="Hilo / lote", readonly=True, copy=False,
                               help="Hilos y sus lotes como los anotó el laboratorio.")
