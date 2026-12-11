# -*- coding: utf-8 -*-
"""Tablero de capacidad (Cpk) por artículo, característica, etapa y cliente, con la especificación del libro contra la
ficha técnica de acabado y contra lo medido.

Se arma cada noche (y con «Recalcular») con las mediciones de los libros de Calidad de los últimos meses (parámetro
``qb_calidad_mediciones.meses``, 6 si no está). Pp/Ppk y Cp/Cpk con el mismo cálculo que el estudio de habilidad del SGI
(``quimibond_sgi/models/sgi_capability.py``): σ total n − 1 y σ dentro por rango móvil ÷ 1.128, en el orden en que se
midieron. Con menos de 25 rollos se marca «Pocas mediciones» (la regla del PPAP).

Cliente: a quién se le entregó el artículo (o su par en kg) en la misma ventana; el principal es el de más entregas.

Rendimiento (m/kg): renglón informativo, 1000 ÷ (peso × ancho) de cada rollo de Inspección, como el «RENDIMIENTO» del
libro. El ancho del laboratorio es el total con orillas: da menos m/kg que lo pesado en la lista de empaque (el
«Rendimiento medido» de la ficha). No se usa para costear."""
from dateutil.relativedelta import relativedelta

from odoo import api, fields, models
from odoo.addons.qb_calidad_drive.models.libro import especificacion as leer_especificacion
from odoo.addons.quimibond_sgi.models.sgi_capability import capacidad as calcular_capacidad

from . import calculos
from .volcado import ETAPAS

PARAM_MESES = 'qb_calidad_mediciones.meses'
MIN_PPAP = 25
RENDIMIENTO = 'RENDIMIENTO (m/kg, calculado)'
ESTADOS_FICHA = [
    ('igual', "Igual que la ficha"),
    ('distinta', "Distinta de la ficha"),
    ('sin_tolerancia_libro', "El libro no da tolerancia"),
    ('no_comparable', "Unidades no comparables"),
    ('sin_ficha', "La ficha no lo trae"),
    ('no_aplica', "No aplica (Rama)"),
]


class QbCalidadCapacidad(models.Model):
    _name = 'qb.calidad.capacidad'
    _description = "Capacidad por característica (mediciones de Calidad)"
    _order = 'cpk_orden, product_id, etapa, caracteristica'
    _rec_name = 'caracteristica'

    product_id = fields.Many2one('product.product', string="Artículo", readonly=True, index=True)
    point_id = fields.Many2one('quality.point', string="Punto de control", readonly=True)
    caracteristica = fields.Char(string="Característica", readonly=True)
    etapa = fields.Selection(ETAPAS, string="Etapa", readonly=True)
    unidad = fields.Char(string="Unidad", readonly=True)
    especificacion = fields.Char(string="Especificación del libro", readonly=True)
    lie = fields.Float(string="LIE", digits=(16, 4), readonly=True, help="Límite inferior de especificación del libro.")
    lse = fields.Float(string="LSE", digits=(16, 4), readonly=True, help="Límite superior de especificación del libro.")
    n = fields.Integer(string="Rollos", readonly=True, help="Rollos medidos en la ventana (promedio de repeticiones).")
    pocas = fields.Boolean(string="Pocas mediciones", readonly=True,
                           help="Menos de 25 rollos: el PPAP no reporta Cpk con menos.")
    media = fields.Float(string="Media", digits=(16, 4), readonly=True, aggregator='avg')
    minimo = fields.Float(string="Mínimo", digits=(16, 4), readonly=True, aggregator='min')
    maximo = fields.Float(string="Máximo", digits=(16, 4), readonly=True, aggregator='max')
    sd = fields.Float(string="σ total", digits=(16, 4), readonly=True, aggregator=False)
    sd_dentro = fields.Float(string="σ dentro", digits=(16, 4), readonly=True, aggregator=False)
    pp = fields.Float(string="Pp", digits=(16, 2), readonly=True, aggregator='min')
    ppk = fields.Float(string="Ppk", digits=(16, 2), readonly=True, aggregator='min')
    cp = fields.Float(string="Cp", digits=(16, 2), readonly=True, aggregator='min')
    cpk = fields.Float(string="Cpk", digits=(16, 2), readonly=True, aggregator='min',
                       help="Peor Cpk del grupo en las vistas agrupadas.")
    tiene_cpk = fields.Boolean(string="Con Cpk", readonly=True)
    cpk_orden = fields.Float(string="Orden por Cpk", readonly=True, aggregator=False)
    fuera = fields.Integer(string="Rollos fuera", readonly=True)
    pct_fuera = fields.Float(string="% fuera", digits=(16, 1), readonly=True, aggregator=False)
    desde = fields.Date(string="Primera medición", readonly=True)
    hasta = fields.Date(string="Última medición", readonly=True)
    cliente_id = fields.Many2one('res.partner', string="Cliente principal", readonly=True, index=True,
                                 help="El cliente con más entregas del artículo en la ventana.")
    cliente_ids = fields.Many2many('res.partner', 'qb_calidad_capacidad_cliente_rel', 'capacidad_id', 'partner_id',
                                   string="Clientes", readonly=True)
    ficha = fields.Char(string="Ficha de acabado", readonly=True)
    ficha_estado = fields.Selection(ESTADOS_FICHA, string="Libro contra ficha", readonly=True)
    ficha_nominal = fields.Float(string="Nominal de la ficha", digits=(16, 4), readonly=True, aggregator=False,
                                 help="En la unidad del libro.")
    ficha_lie = fields.Float(string="LIE de la ficha", digits=(16, 4), readonly=True, aggregator=False)
    ficha_lse = fields.Float(string="LSE de la ficha", digits=(16, 4), readonly=True, aggregator=False)
    media_en_ficha = fields.Selection([('dentro', "Dentro"), ('fuera', "Fuera"), ('sin_rango', "Sin rango")],
                                      string="Media contra la ficha", readonly=True,
                                      help="La media medida contra el rango de la ficha (o su nominal ± la tolerancia "
                                           "del libro si la ficha no trae tolerancia).")
    rendimiento_medido = fields.Float(string="Rendimiento medido de la ficha (m/kg)", digits=(16, 4), readonly=True,
                                      aggregator=False,
                                      help="Solo en el renglón de rendimiento: lo pesado en listas de empaque y rollos "
                                           "de Inspección, que la ficha propone a Ingeniería.")
    calculado_el = fields.Datetime(string="Calculado el", readonly=True)

    # ------------------------------------------------------------------ armado
    @api.model
    def _qb_ventana(self):
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_MESES) or '6'
        meses = int(valor) if str(valor).strip().isdigit() and int(valor) > 0 else 6
        return fields.Date.context_today(self) - relativedelta(months=meses)

    @api.model
    def action_qb_recalcular(self):
        """En segundo plano (1.0.5): con decenas de miles de mediciones el cálculo pasa del tiempo de una petición de
        Odoo.sh. Lanza la acción planificada y avisa."""
        cron = self.env.ref('qb_calidad_mediciones.cron_capacidad', raise_if_not_found=False)
        if not cron:
            self._qb_recalcular()
            return {'type': 'ir.actions.client', 'tag': 'soft_reload'}
        cron.sudo()._trigger()
        return {'type': 'ir.actions.client', 'tag': 'display_notification', 'params': {
            'type': 'info', 'title': "Capacidad (Cpk) y ficha",
            'message': "Se está calculando en segundo plano; tarda unos minutos. Vuelva a abrir la lista para verlo."}}

    @api.model
    def cron_qb_recalcular(self):
        self._qb_recalcular()

    @api.model
    def _qb_recalcular(self):
        desde = self._qb_ventana()
        Check = self.env['quality.check'].sudo()
        checks = Check.search([('qb_etapa', '!=', False), ('point_id', '!=', False), ('measure', '!=', False),
                               ('qb_fecha_libro', '>=', desde), ('qb_fecha_libro', '<=', fields.Date.today())],
                              order='qb_fecha_libro, id')
        series = {}
        for check in checks:
            series.setdefault((check.product_id.id, check.point_id.id, check.qb_etapa), []).append(check)
        ahora = fields.Datetime.now()
        clientes = {}
        fichas = {}
        vals_list = []
        for (product_id, point_id, etapa), lista in series.items():
            producto = self.env['product.product'].browse(product_id)
            punto = self.env['quality.point'].browse(point_id)
            if product_id not in clientes:
                clientes[product_id] = self._qb_clientes(producto, desde)
            if product_id not in fichas:
                fichas[product_id] = self._qb_ficha(producto)
            vals = self._qb_vals(producto, punto, etapa, lista, clientes[product_id], fichas[product_id])
            vals['calculado_el'] = ahora
            vals_list.append(vals)
        for (product_id, etapa), vals in self._qb_rendimientos(series, clientes, fichas).items():
            vals['calculado_el'] = ahora
            vals_list.append(vals)
        self.sudo().search([]).unlink()
        self.sudo().create(vals_list)
        return True

    @api.model
    def _qb_clientes(self, producto, desde):
        """(principal, todos) por número de entregas del artículo o su par en kg en la ventana."""
        productos = self.env['qb.calidad.volcado']._qb_productos_del_lote(producto)
        moves = self.env['stock.move'].sudo().search([
            ('product_id', 'in', productos.ids), ('state', '=', 'done'),
            ('location_dest_id.usage', '=', 'customer'), ('date', '>=', fields.Datetime.to_datetime(desde))])
        conteo = {}
        for move in moves:
            partner = (move.picking_id.partner_id or move.partner_id).commercial_partner_id
            if partner:
                conteo.setdefault(partner.id, set()).add(move.picking_id.id or move.id)
        if not conteo:
            return False, []
        principal = max(conteo, key=lambda pid: (len(conteo[pid]), -pid))
        return principal, list(conteo)

    @api.model
    def _qb_ficha(self, producto):
        """Ficha técnica de acabado del artículo (``quimibond_ficha_tecnica_tela``), o None si no está instalado."""
        if 'ficha.tecnica.acabado' not in self.env:
            return None
        Ficha = self.env['ficha.tecnica.acabado'].sudo()
        code = (producto.default_code or '').strip()
        codes = [c for c in {code, code[1:] if code.startswith('I') else code} if c]
        return Ficha.search(['|', ('articulo', 'in', codes), ('product_acabado_id', '=', producto.id)],
                            order='id desc', limit=1) or None

    @api.model
    def _qb_vals(self, producto, punto, etapa, lista, clientes, ficha):
        medidas = [c.measure for c in lista]
        lie, lse = calculos.limites(punto.tolerance_min, punto.tolerance_max)
        cap = calcular_capacidad(medidas, lie, lse)
        caracteristica = (punto.sgi_characteristic or punto.title or punto.name or '').replace(' · RAMA', '')
        vals = {
            'product_id': producto.id, 'point_id': punto.id, 'caracteristica': caracteristica, 'etapa': etapa,
            'unidad': punto.norm_unit or lista[-1].norm_unit or False,
            'especificacion': next((c.qb_especificacion for c in reversed(lista) if c.qb_especificacion), False),
            'lie': lie or 0.0, 'lse': lse or 0.0, 'n': cap['n'], 'pocas': cap['n'] < MIN_PPAP,
            'media': cap['media'] or 0.0, 'minimo': min(medidas), 'maximo': max(medidas),
            'sd': cap['sd'] or 0.0, 'sd_dentro': cap['sd_dentro'] or 0.0,
            'pp': cap['pp'] or 0.0, 'ppk': cap['ppk'] or 0.0, 'cp': cap['cp'] or 0.0, 'cpk': cap['cpk'] or 0.0,
            'tiene_cpk': cap['cpk'] is not None, 'cpk_orden': cap['cpk'] if cap['cpk'] is not None else 99.0,
            'fuera': sum(1 for c in lista if c.quality_state == 'fail'),
            'desde': lista[0].qb_fecha_libro, 'hasta': lista[-1].qb_fecha_libro,
            'cliente_id': clientes[0] or False, 'cliente_ids': [(6, 0, clientes[1])],
        }
        vals['pct_fuera'] = 100.0 * vals['fuera'] / vals['n'] if vals['n'] else 0.0
        vals.update(self._qb_contra_ficha(caracteristica, etapa, vals, lie, lse, ficha))
        return vals

    @api.model
    def _qb_contra_ficha(self, caracteristica, etapa, vals, lie, lse, ficha):
        if etapa != 'inspeccion':
            return {'ficha_estado': 'no_aplica', 'ficha': ficha.display_name if ficha else False}
        campos = calculos.campos_ficha(caracteristica)
        datos = None
        rel = self.env['qb.calidad.volcado']._qb_ancho_relajado(self.env['product.product'].browse(
            vals['product_id'])) if ficha and calculos.es_ancho_de_tela(caracteristica) else None
        if rel and rel['nominal'] is not None:
            # 1.0.7: el ancho del libro es el de tela relajada; se compara contra ese de la ficha, no el de venta.
            datos = {'nominal': rel['nominal'], 'mas': (rel['lse'] - rel['nominal']) if rel['lse'] is not None else 0.0,
                     'menos': (rel['nominal'] - rel['lie']) if rel['lie'] is not None else 0.0, 'unidad': 'm'}
        elif ficha and campos:
            nom, mas, menos, unidad, defecto = campos
            if nom in ficha._fields:
                datos = {'nominal': ficha[nom], 'mas': ficha[mas] if mas in ficha._fields else 0.0,
                         'menos': ficha[menos] if menos in ficha._fields else 0.0,
                         'unidad': (ficha[unidad] if unidad in ficha._fields else '') or defecto}
        nominal = (lie + lse) / 2.0 if lie is not None and lse is not None else None
        # El nominal del libro es el de la especificación («1.6 +0.05/-0.02»), no el punto medio.
        if vals.get('especificacion'):
            nominal = leer_especificacion(vals['especificacion'])[0]
        res = calculos.comparar_ficha(vals['unidad'], nominal, lie, lse, datos)
        out = {'ficha': ficha.display_name if ficha else False, 'ficha_estado': res['estado'],
               'ficha_nominal': res['nominal'] or 0.0, 'ficha_lie': res['lie'] or 0.0, 'ficha_lse': res['lse'] or 0.0}
        rango = (res['lie'], res['lse']) if res['lie'] is not None else None
        if rango is None and res['nominal'] is not None and lie is not None and lse is not None \
                and nominal is not None:
            rango = (res['nominal'] - (nominal - lie), res['nominal'] + (lse - nominal))
        if rango and vals['n']:
            out['media_en_ficha'] = 'dentro' if rango[0] <= vals['media'] <= rango[1] else 'fuera'
        else:
            out['media_en_ficha'] = 'sin_rango'
        return out

    @api.model
    def _qb_rendimientos(self, series, clientes, fichas):
        """Renglón de rendimiento por artículo: 1000 ÷ (peso × ancho) de cada rollo de Inspección con los dos datos."""
        por_rollo = {}
        for (product_id, _point_id, etapa), lista in series.items():
            if etapa != 'inspeccion':
                continue
            for check in lista:
                ref, _sep, car = (check.qb_libro_ref or '').rpartition(' · ')
                if car in ('PESO', 'ANCHO DE TELA') and ref:
                    por_rollo.setdefault(product_id, {}).setdefault(ref, {'fecha': check.qb_fecha_libro})[car] = \
                        check.measure
        out = {}
        for product_id, rollos in por_rollo.items():
            datos = sorted((r for r in rollos.values() if r.get('PESO') and r.get('ANCHO DE TELA')),
                           key=lambda r: r['fecha'])
            # El ancho del libro de laboratorio va en metros; uno capturado en cm (> 10) se pasa a metros.
            valores = [calculos.rendimiento(r['PESO'], r['ANCHO DE TELA'] / 100.0 if r['ANCHO DE TELA'] > 10
                                            else r['ANCHO DE TELA']) for r in datos]
            if not valores:
                continue
            cap = calcular_capacidad(valores)
            ficha = fichas.get(product_id)
            principal, todos = clientes.get(product_id) or (False, [])
            nominal = getattr(ficha, 'rendimiento_tela_acabada', 0.0) if ficha else 0.0
            out[(product_id, 'inspeccion')] = {
                'product_id': product_id, 'caracteristica': RENDIMIENTO, 'etapa': 'inspeccion', 'unidad': 'm/kg',
                'n': cap['n'], 'pocas': cap['n'] < MIN_PPAP, 'media': cap['media'], 'minimo': min(valores),
                'maximo': max(valores), 'sd': cap['sd'] or 0.0, 'sd_dentro': cap['sd_dentro'] or 0.0,
                'tiene_cpk': False, 'cpk_orden': 99.0,
                'desde': datos[0]['fecha'], 'hasta': datos[-1]['fecha'],
                'cliente_id': principal or False, 'cliente_ids': [(6, 0, todos)],
                'ficha': ficha.display_name if ficha else False,
                'ficha_estado': 'sin_tolerancia_libro' if nominal else 'sin_ficha', 'ficha_nominal': nominal,
                'media_en_ficha': 'sin_rango',
                'rendimiento_medido': getattr(ficha, 'rendimiento_medido', 0.0) if ficha else 0.0,
                'especificacion': "1000 ÷ (peso × ancho), con orillas: informativo",
            }
        return out

    # ------------------------------------------------------------------ navegación
    def action_qb_ver_mediciones(self):
        self.ensure_one()
        domain = [('product_id', '=', self.product_id.id), ('qb_etapa', '=', self.etapa),
                  ('qb_fecha_libro', '>=', self._qb_ventana())]
        if self.point_id:
            domain.append(('point_id', '=', self.point_id.id))
        return self.env['quality.check']._qb_accion_mediciones(domain, "Mediciones: %s" % self.caracteristica)
