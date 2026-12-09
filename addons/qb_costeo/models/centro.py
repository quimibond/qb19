# -*- coding: utf-8 -*-
"""Centro de costo: un proceso con capacidad, cuentas y gente.

Un centro DIRECTO carga horas a los productos (tejido, tintorería, acabado,
entretelas, inspección). Un centro INDIRECTO (almacén, calidad,
mantenimiento, limpieza) no carga horas: su gasto se reparte entre los
directos con una llave. Entretela, importados e inspección no son casos
especiales del código: son centros con su driver.
"""
from dateutil.relativedelta import relativedelta

from odoo import api, fields, models
from odoo.exceptions import ValidationError

DRIVERS = [
    ('workorder', 'Órdenes de trabajo (horas reales)'),
    ('operacion', 'Operación de la receta (tiempo estándar)'),
    ('kg_ciclo', 'Kilos por carga × ciclo de color (tintorería)'),
    ('m_velocidad', 'Metros ÷ velocidad de rama (acabado)'),
    ('fijo_unidad', 'Horas fijas por unidad (inspección)'),
]

LLAVES = [
    ('horas', 'Horas normales de los directos'),
    ('nomina', 'Nómina de los directos'),
    ('partes_iguales', 'Partes iguales'),
]


class QbCentro(models.Model):
    _name = 'qb.centro'
    _description = 'Centro de costo'
    _order = 'sequence, code'

    code = fields.Char(required=True)
    name = fields.Char(required=True)
    sequence = fields.Integer(default=10)
    active = fields.Boolean(default=True)
    company_id = fields.Many2one(
        'res.company', required=True,
        default=lambda self: self.env.company)
    nature = fields.Selection([
        ('directo', 'Directo: carga horas al producto'),
        ('indirecto', 'Indirecto: se reparte a los directos'),
    ], required=True, default='directo')
    driver = fields.Selection(
        DRIVERS, string='Cómo mide horas',
        help='De dónde salen las horas por unidad de cada producto en este '
             'centro. Con órdenes de trabajo capturadas, el driver se vuelve '
             '«workorder» solo: el resto son estándares interinos.')
    workcenter_ids = fields.Many2many(
        'mrp.workcenter', 'qb_costeo_centro_workcenter_rel', 'centro_id',
        'workcenter_id', string='Centros de trabajo de Odoo',
        help='Sus máquinas en Odoo. Las horas reales y la capacidad normal '
             'salen de aquí; la tarifa se publica aquí.')
    department_ids = fields.Many2many(
        'hr.department', 'qb_costeo_centro_department_rel', 'centro_id',
        'department_id', string='Departamentos de RH',
        help='La nómina de fábrica (bucket «nomina») se reparte entre '
             'centros por el sueldo mensual de los empleados activos de '
             'estos departamentos.')
    publica_tarifa = fields.Boolean(
        string='Publicar tarifa a Odoo',
        help='Al cerrar un período, su tarifa $/h se escribe en «Costo por '
             'hora» de sus centros de trabajo; Odoo costea con ella las '
             'órdenes siguientes.')
    reparto_llave = fields.Selection(
        LLAVES, default='horas', string='Llave de reparto',
        help='Solo para centros indirectos: cómo se reparte su gasto entre '
             'los directos.')
    tarifa_de_id = fields.Many2one(
        'qb.centro', string='Tarifa fija de',
        domain="[('nature', '=', 'directo'), ('tarifa_de_id', '=', False), "
               "('company_id', '=', company_id), ('id', '!=', id)]",
        help='1.8.0: máquinas que comparten el gasto fijo de otro centro pero '
             'no su energía (las abridoras dentro de Acabado: la energía es el '
             'gas de las ramas). El centro no junta gasto propio (lo que traiga '
             'va al centro de la tarifa), su tarifa fija es la de ese centro y '
             'su tarifa variable es 0; sus horas no entran a la tarifa variable '
             'del otro centro. Su capacidad normal se suma a la del otro si este '
             'usa calendario (la capturada se entiende como la del grupo).')
    absorcion = fields.Selection([
        ('horas', 'Por horas (órdenes de trabajo o estándar)'),
        ('unidad', 'Por unidad producida (kg o m del departamento)'),
        ('estandar', 'Por horas estándar de lo producido'),
    ], string='Cómo absorbe el gasto', default='horas', required=True,
        help='1.12.0: «Por horas» reparte el gasto del centro entre las horas '
             'de sus máquinas (sirve donde las horas son reales: Tejido). '
             '«Por unidad producida» lo reparte entre lo que el departamento '
             'produjo: la tarifa queda en $ por kg o por m, cada producto '
             'hecho en sus tipos de operación carga 1 unidad y la hereda por '
             'receta a lo que se fabrica con él. La capacidad normal es el '
             'promedio mensual de producción de los últimos meses '
             '(parámetro «absorcion_unidad_meses»), no el calendario. '
             '1.16.0: «Por horas estándar de lo producido» reparte el gasto '
             'entre las horas que suman los artículos que el centro produjo '
             '(cantidad × horas por unidad de cada uno), no entre las horas '
             'de reloj: las horas por unidad pesan cada artículo y lo cargado '
             'cierra con el gasto real (Tejido cargaba 15 % de más).')
    horas_desde = fields.Date(
        string='Horas reales desde',
        help='1.13.0: centros por horas cuyas órdenes de trabajo solo traen '
             'tiempo capturado desde esta fecha (Tejido: mayo de 2026; antes '
             'se cerraban solas con el tiempo teórico). Los meses anteriores '
             'no usan sus órdenes de trabajo: sus horas se estiman con lo '
             'producido en «Tipos de operación que produce» × las horas por '
             'unidad medidas desde esta fecha.')
    unidad_tipo_ids = fields.Many2many(
        'stock.picking.type', 'qb_costeo_centro_tipo_rel', 'centro_id',
        'tipo_id', string='Tipos de operación que produce',
        domain="[('code', '=', 'mrp_operation')]",
        help='Absorción por unidad: las órdenes de fabricación de estos tipos '
             'son la producción del centro (Tintorería: teñido en kg; '
             'Acabado e Inspección: acabado en m). Todos deben producir en '
             'la misma unidad.')
    capacidad_h_mes = fields.Float(
        string='Capacidad normal capturada (h/mes)', digits=(16, 2),
        help='Déjelo en 0 para que salga del calendario de los centros de '
             'trabajo (horas del calendario × eficiencia). Capture un valor '
             'solo si el calendario no refleja la capacidad real, y diga '
             'por qué en el motivo.')
    capacidad_motivo = fields.Char(string='Motivo de la capacidad capturada')
    velocidad_min = fields.Float(
        string='Velocidad mínima creíble (u/h)', digits=(16, 2),
        help='Banda para las horas medidas: una orden cuya velocidad '
             '(unidades producidas ÷ horas de sus órdenes de trabajo) quede '
             'abajo de este valor se descarta como dato malo (máquina parada '
             'con la orden abierta). 0 = sin límite.')
    velocidad_max = fields.Float(
        string='Velocidad máxima creíble (u/h)', digits=(16, 2),
        help='Banda para las horas medidas: una orden más rápida que esto se '
             'descarta (horas sin capturar). 0 = sin límite.')
    kg_por_carga = fields.Float(
        string='Kg por carga', digits=(16, 2),
        help='Driver «kg_ciclo»: kilos que entran a una carga de tintorería.')
    horas_por_carga = fields.Float(
        string='Horas por carga', digits=(16, 2),
        help='Driver «kg_ciclo»: horas que dura una carga (ciclo de color '
             'promedio) mientras no haya órdenes de trabajo en tintorería.')
    velocidad_m_h = fields.Float(
        string='Velocidad (m/h)', digits=(16, 2),
        help='Driver «m_velocidad»: velocidad de rama por default cuando el '
             'producto no tiene la suya.')
    horas_por_unidad = fields.Float(
        string='Horas por unidad', digits=(16, 6),
        help='Driver «fijo_unidad»: horas fijas por unidad (inspección y '
             'empaque de importados).')
    banda_ids = fields.One2many(
        'qb.centro.banda', 'centro_id', string='Bandas por unidad',
        help='1.7.0: una banda por unidad del producto de la orden (kg, m…). '
             'Con al menos una, mandan sobre la velocidad mínima y máxima de '
             'arriba. En tintorería, la banda va en horas por orden (cada '
             'orden programada es un baño).')
    notas = fields.Text()

    _code_company_uniq = models.Constraint(
        'unique(code, company_id)', 'Ya existe un centro con ese código.')

    @api.model
    def companias_con_costeo(self):
        """Compañías con al menos un centro directo: las únicas que se
        costean. Los crons recorren solo estas (1.6.1: con todas, la primera
        compañía sin centros tumbaba el cálculo de las demás)."""
        return self.sudo().search([('nature', '=', 'directo')]).company_id

    @api.constrains('nature', 'driver', 'capacidad_h_mes', 'capacidad_motivo',
                    'tarifa_de_id', 'absorcion', 'unidad_tipo_ids',
                    'horas_desde')
    def _check_consistencia(self):
        for rec in self:
            if (rec.horas_desde and rec.absorcion == 'horas'
                    and not rec.unidad_tipo_ids):
                raise ValidationError(
                    'El centro %s tiene «Horas reales desde»: diga qué tipos '
                    'de operación son su producción, para estimar las horas '
                    'de los meses anteriores.' % rec.code)
            if rec.absorcion == 'estandar' and (
                    rec.nature != 'directo' or rec.tarifa_de_id
                    or not rec.unidad_tipo_ids):
                raise ValidationError(
                    'El centro %s absorbe por horas estándar de lo producido: '
                    'debe ser directo, con gasto propio y con los tipos de '
                    'operación que son su producción.' % rec.code)
            if rec.absorcion == 'unidad':
                if rec.nature != 'directo' or rec.tarifa_de_id:
                    raise ValidationError(
                        'El centro %s absorbe por unidad producida: debe ser '
                        'directo y con gasto propio (sin «Tarifa fija de»).'
                        % rec.code)
                if not rec.unidad_tipo_ids:
                    raise ValidationError(
                        'El centro %s absorbe por unidad producida: diga qué '
                        'tipos de operación son su producción.' % rec.code)
            if rec.nature == 'directo' and not rec.driver:
                raise ValidationError(
                    'El centro %s es directo: diga cómo mide horas.'
                    % rec.code)
            padre = rec.tarifa_de_id
            if padre and (padre == rec or padre.nature != 'directo'
                          or padre.tarifa_de_id or rec.nature != 'directo'
                          or padre.company_id != rec.company_id):
                raise ValidationError(
                    'El centro %s toma la tarifa fija de %s: los dos deben ser '
                    'directos, de la misma compañía, y %s no puede tomar a su '
                    'vez la tarifa de otro.' % (rec.code, padre.code, padre.code))
            if rec.capacidad_h_mes and not (rec.capacidad_motivo or '').strip():
                raise ValidationError(
                    'El centro %s tiene capacidad capturada: escriba el '
                    'motivo.' % rec.code)

    def _bandas(self):
        """{uom_id | None: (mínimo, máximo, por)} leídas de una vez (antes de
        abrir una consulta en el cursor). Sin filas, la banda única de
        velocidad del centro para cualquier unidad."""
        self.ensure_one()
        if not self.banda_ids:
            return {None: (self.velocidad_min, self.velocidad_max, 'velocidad')}
        return {b.uom_id.id or None: (b.minimo, b.maximo, b.por) for b in self.banda_ids}

    @staticmethod
    def fuera_de_banda(bandas, uom_id, qty, horas):
        """True si una orden (unidades `qty` en `horas`) queda fuera de la
        banda de su unidad. `por='velocidad'`: unidades por hora; `'orden'`:
        horas de la orden (el baño). Sin banda para la unidad, dentro."""
        b = bandas.get(uom_id, bandas.get(None))
        if not b or not horas:
            return False
        vmin, vmax, por = b
        v = horas if por == 'orden' else qty / horas
        return bool((vmin and v < vmin) or (vmax and v > vmax))

    # ------------------------------------------------------------------
    # Capacidad normal y horas reales
    # ------------------------------------------------------------------
    def horas_normales(self, date_from, date_to, hasta=None, excluir=None):
        """Horas normales del centro en la ventana: calendario de cada centro
        de trabajo × eficiencia, o la capturada (prorrateada por mes).

        1.19.0: `hasta` es el fin de la ventana del promedio (el período usa
        el último mes completo, igual que su gasto fijo); sin él, `date_to`.
        1.22.0: `excluir` son los meses (primer día) que no entran al
        promedio de producción; el promedio se divide entre los que quedan."""
        self.ensure_one()
        meses = _meses(date_from, date_to)
        hasta = fields.Date.to_date(hasta or date_to)
        if self.absorcion == 'unidad':
            # 1.12.0: capacidad normal = promedio mensual de producción.
            n = int(self.env['qb.parametro'].get_float(
                'absorcion_unidad_meses', 12)) or 12
            desde = hasta - relativedelta(months=n)
            rangos, n = rangos_sin(desde, hasta, excluir)
            if not n:
                return 0.0, 'promedio'
            return (sum(self.produccion_unidades(a, b) for a, b in rangos)
                    / n * meses, 'promedio')
        if self.absorcion == 'estandar':
            # 1.16.0: capacidad normal = promedio mensual de horas estándar.
            n = int(self.env['qb.parametro'].get_float(
                'absorcion_unidad_meses', 12)) or 12
            desde = hasta - relativedelta(months=n)
            rangos, n = rangos_sin(desde, hasta, excluir)
            if not n:
                return 0.0, 'promedio'
            return (sum(self.horas_estandar_producidas(a, b) for a, b in rangos)
                    / n * meses, 'promedio')
        if self.capacidad_h_mes:
            return self.capacidad_h_mes * meses, 'capturada'
        total = 0.0
        start = fields.Datetime.to_datetime(date_from)
        end = fields.Datetime.to_datetime(date_to)
        for wc in self.workcenter_ids:
            cal = wc.resource_calendar_id
            if not cal:
                continue
            horas = cal.get_work_hours_count(start, end, compute_leaves=False)
            total += horas * (wc.time_efficiency or 100.0) / 100.0
        return total, 'calendario'

    def horas_reales(self, date_from, date_to):
        """Horas trabajadas en la ventana. 1.7.0, por orden de fabricación
        terminada: las de sus órdenes de trabajo terminadas en el centro
        (`duration`); una orden sin órdenes de trabajo en el centro aporta el
        estándar de su receta × lo producido (`_estandar`, como lo calcula
        Odoo, la tintorería por baño) y, si su receta no tiene operación
        aquí, las horas propias del producto en el centro (ficha, hermano,
        configuración del centro…) × lo producido. Así el primer mes del
        flujo en kg, con pocas órdenes de trabajo, no deja la energía fuera
        de la tarifa. Parámetro `horas_reales_completar` en 0: solo órdenes
        de trabajo cuando las hay (como antes de 1.7.0).

        Fuente: «workorder», «operacion» (estándar), «producto» (horas del
        producto), «mixta» (órdenes de trabajo y estándar) o «ninguna»."""
        self.ensure_one()
        if self.absorcion == 'unidad':
            unidades = self.produccion_unidades(date_from, date_to)
            return unidades, ('unidad' if unidades else 'ninguna')
        if self.absorcion == 'estandar':
            horas = self.horas_estandar_producidas(date_from, date_to)
            return horas, ('estandar_producido' if horas else 'ninguna')
        wcs = self.workcenter_ids.ids
        if not wcs:
            return 0.0, 'ninguna'
        if (self.horas_desde and self.unidad_tipo_ids
                and fields.Date.to_date(date_to) <= self.horas_desde):
            # 1.13.0: mes anterior a las horas capturadas.
            horas = (self.produccion_unidades(date_from, date_to)
                     * self._horas_por_unidad_medidas())
            return horas, ('estimada' if horas else 'ninguna')
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT COALESCE(SUM(wo.duration), 0) / 60.0
            FROM mrp_workorder wo
            WHERE wo.workcenter_id IN %s AND wo.state = 'done'
              AND wo.date_finished >= %s AND wo.date_finished < %s
        """, (tuple(wcs), date_from, date_to))
        horas_wo = self.env.cr.fetchone()[0] or 0.0
        completar = self.env['qb.parametro'].get_float('horas_reales_completar', 1.0)
        if horas_wo and not completar:
            return horas_wo, 'workorder'
        # Órdenes terminadas sin órdenes de trabajo terminadas en el centro.
        self.env.cr.execute("""
            SELECT mo.product_id, mo.bom_id, SUM(sm.quantity)
            FROM stock_move sm
            JOIN mrp_production mo ON mo.id = sm.production_id
            WHERE sm.state = 'done' AND sm.product_id = mo.product_id
              AND mo.state = 'done' AND mo.company_id = %s
              AND mo.date_finished >= %s AND mo.date_finished < %s
              AND NOT EXISTS (
                  SELECT 1 FROM mrp_workorder wo
                  WHERE wo.production_id = mo.id AND wo.state = 'done'
                    AND wo.workcenter_id IN %s)
            GROUP BY mo.product_id, mo.bom_id
        """, (self.company_id.id, date_from, date_to, tuple(wcs)))
        filas = self.env.cr.fetchall()
        Horas = self.env['qb.producto.horas'].with_company(self.company_id)
        Prod = self.env['product.product']
        Bom = self.env['mrp.bom']
        propias = {r.product_id.id: r.horas_propias for r in Horas.search([
            ('centro_id', '=', self.id), ('horas_propias', '>', 0),
            ('product_id', 'in', list({f[0] for f in filas}))])}
        h_std = h_prod = 0.0
        for pid, bom_id, qty in filas:
            if not qty or qty <= 0:
                continue
            prod = Prod.browse(pid)
            bom = Bom.browse(bom_id) if bom_id else Horas._bom_vigente(prod)
            e = Horas._estandar(prod, bom, self) if bom else 0.0
            if e:
                h_std += e * qty
            elif pid in propias and not Horas._ops_fuera(bom, self):
                h_prod += propias[pid] * qty
        if not completar:
            h_prod = 0.0
        total = horas_wo + h_std + h_prod
        if not total:
            return 0.0, 'ninguna'
        if horas_wo:
            fuente = 'workorder' if not (h_std or h_prod) else 'mixta'
        else:
            fuente = 'operacion' if h_std else 'producto'
        return total, fuente

    def horas_capturadas(self, date_from, date_to):
        """1.20.0: el tiempo capturado en las órdenes de trabajo terminadas
        de las máquinas del centro en la ventana, para comparar contra las
        horas estándar de lo producido (variación de eficiencia).

        Devuelve (horas, órdenes, órdenes cerradas con el tiempo teórico):
        una orden cuya duración es igual a la esperada se cerró sola, sin
        tiempo medido, y no dice nada de la eficiencia."""
        self.ensure_one()
        wcs = self.workcenter_ids.ids
        if not wcs:
            return 0.0, 0, 0
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT COALESCE(SUM(wo.duration), 0) / 60.0, COUNT(*),
                   COUNT(*) FILTER (
                       WHERE COALESCE(wo.duration_expected, 0) > 0
                         AND ABS(wo.duration - wo.duration_expected) < 0.01)
            FROM mrp_workorder wo
            WHERE wo.workcenter_id IN %s AND wo.state = 'done'
              AND wo.date_finished >= %s AND wo.date_finished < %s
        """, (tuple(wcs), date_from, date_to))
        horas, n, teoricas = self.env.cr.fetchone()
        return horas or 0.0, n or 0, teoricas or 0

    def _horas_por_unidad_medidas(self):
        """1.13.0: horas por unidad producida del centro, medidas desde
        «Horas reales desde» (hasta `horas_historia_meses` meses completos,
        sin pasar del mes en curso)."""
        self.ensure_one()
        n = int(self.env['qb.parametro'].get_float(
            'horas_historia_meses', 12)) or 12
        desde = self.horas_desde
        hasta = min(desde + relativedelta(months=n),
                    fields.Date.context_today(self).replace(day=1))
        if hasta <= desde:
            return 0.0
        unidades = self.produccion_unidades(desde, hasta)
        if not unidades:
            return 0.0
        return self.horas_reales(desde, hasta)[0] / unidades

    def horas_estandar_producidas(self, date_from, date_to):
        """1.16.0: horas estándar de lo que el centro produjo en la ventana:
        Σ de lo terminado en las órdenes de sus tipos de operación × las horas
        propias por unidad del artículo en el centro (`qb.producto.horas`).
        Un artículo sin horas no suma (ni carga)."""
        self.ensure_one()
        tipos = self.unidad_tipo_ids.ids
        if not tipos:
            return 0.0
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT COALESCE(SUM(sm.quantity * h.horas_propias), 0)
            FROM stock_move sm
            JOIN mrp_production mo ON mo.id = sm.production_id
            JOIN qb_producto_horas h ON h.product_id = mo.product_id
                 AND h.centro_id = %s AND h.company_id = mo.company_id
            WHERE sm.state = 'done' AND sm.product_id = mo.product_id
              AND mo.state = 'done' AND mo.company_id = %s
              AND mo.picking_type_id IN %s
              AND mo.date_finished >= %s AND mo.date_finished < %s
        """, (self.id, self.company_id.id, tuple(tipos), date_from, date_to))
        return self.env.cr.fetchone()[0] or 0.0

    def produccion_unidades(self, date_from, date_to):
        """1.12.0, absorción por unidad: lo que el centro produjo en la
        ventana, en la unidad de sus productos: Σ de lo terminado (producto
        principal, sin subproductos) en las órdenes de fabricación hechas de
        sus tipos de operación."""
        self.ensure_one()
        tipos = self.unidad_tipo_ids.ids
        if not tipos:
            return 0.0
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT COALESCE(SUM(sm.quantity), 0)
            FROM stock_move sm
            JOIN mrp_production mo ON mo.id = sm.production_id
            WHERE sm.state = 'done' AND sm.product_id = mo.product_id
              AND mo.state = 'done' AND mo.company_id = %s
              AND mo.picking_type_id IN %s
              AND mo.date_finished >= %s AND mo.date_finished < %s
        """, (self.company_id.id, tuple(tipos), date_from, date_to))
        return self.env.cr.fetchone()[0] or 0.0

    def produccion_kg(self, date_from, date_to):
        """1.23.0: kilos de tela que el centro produjo en la ventana: lo
        terminado en las órdenes de sus tipos de operación × el peso por
        unidad de cada artículo (`qb.producto.kg`). Un artículo sin peso no
        suma (ni paga la energía por kilo)."""
        self.ensure_one()
        tipos = self.unidad_tipo_ids.ids
        if not tipos:
            return 0.0
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT mo.product_id, SUM(sm.quantity)
            FROM stock_move sm
            JOIN mrp_production mo ON mo.id = sm.production_id
            WHERE sm.state = 'done' AND sm.product_id = mo.product_id
              AND mo.state = 'done' AND mo.company_id = %s
              AND mo.picking_type_id IN %s
              AND mo.date_finished >= %s AND mo.date_finished < %s
            GROUP BY mo.product_id
        """, (self.company_id.id, tuple(tipos), date_from, date_to))
        Peso = self.env['qb.producto.kg'].with_company(self.company_id)
        Prod = self.env['product.product']
        return sum((qty or 0.0) * (Peso.kg_de(Prod.browse(pid))[0] or 0.0)
                   for pid, qty in self.env.cr.fetchall())

    def productos_unidad(self, date_from, date_to):
        """{product_id: fracción} de los productos que el centro produce.

        1.14.0: la fracción es la parte de la producción del artículo que
        pasó por el centro: lo terminado en órdenes de sus tipos de operación
        ÷ lo terminado en el tipo de operación principal del artículo (el de
        más cantidad en la ventana), con tope 1. Así 30 órdenes de
        Estiramiento por 1,596 m de una tela con 1.37 millones de metros de
        Acabado cargan 0.1 % de Entretelas y no el metro entero. Un artículo
        sin producción en la ventana entra con 1 si su receta activa es de un
        tipo del centro."""
        self.ensure_one()
        tipos = self.unidad_tipo_ids.ids
        if not tipos:
            return {}
        self.env.flush_all()
        cr = self.env.cr
        cr.execute("""
            SELECT mo.product_id, mo.picking_type_id, SUM(sm.quantity)
            FROM stock_move sm
            JOIN mrp_production mo ON mo.id = sm.production_id
            WHERE sm.state = 'done' AND sm.product_id = mo.product_id
              AND mo.state = 'done' AND mo.company_id = %s
              AND mo.date_finished >= %s AND mo.date_finished < %s
              AND mo.product_id IN (
                  SELECT DISTINCT m2.product_id FROM mrp_production m2
                  WHERE m2.state = 'done' AND m2.company_id = %s
                    AND m2.picking_type_id IN %s
                    AND m2.date_finished >= %s AND m2.date_finished < %s)
            GROUP BY mo.product_id, mo.picking_type_id
        """, (self.company_id.id, date_from, date_to,
              self.company_id.id, tuple(tipos), date_from, date_to))
        en_centro, principal = {}, {}
        for pid, tipo, qty in cr.fetchall():
            qty = qty or 0.0
            if tipo in tipos:
                en_centro[pid] = en_centro.get(pid, 0.0) + qty
            principal[pid] = max(principal.get(pid, 0.0), qty)
        res = {}
        for pid, qty in en_centro.items():
            if qty <= 0:
                continue
            res[pid] = min(1.0, qty / principal[pid]) if principal.get(pid) else 1.0
        # Recetas activas de esos tipos sin producción en la ventana.
        boms = self.env['mrp.bom'].search([
            ('picking_type_id', 'in', tipos), ('type', '=', 'normal'),
            ('company_id', 'in', (False, self.company_id.id))])
        cand = set(boms.mapped('product_id').ids)
        cand |= set(boms.filtered(lambda b: not b.product_id).mapped(
            'product_tmpl_id.product_variant_ids').ids)
        cand -= set(res)
        if cand:
            cr.execute("""
                SELECT DISTINCT mo.product_id FROM mrp_production mo
                WHERE mo.state = 'done' AND mo.company_id = %s
                  AND mo.product_id IN %s
                  AND mo.date_finished >= %s AND mo.date_finished < %s
            """, (self.company_id.id, tuple(cand), date_from, date_to))
            cand -= {r[0] for r in cr.fetchall()}
            for pid in cand:
                res[pid] = 1.0
        return res

    def nomina_mensual(self):
        """Σ sueldo mensual (hr.version vigente) de los empleados activos de
        sus departamentos. Es la llave con la que se reparte la nómina de
        fábrica del mayor; el monto real sale del mayor, no de aquí."""
        self.ensure_one()
        if not self.department_ids:
            return 0.0
        Emp = self.env['hr.employee'].sudo()
        emps = Emp.search([('department_id', 'in', self.department_ids.ids),
                           ('company_id', '=', self.company_id.id)])
        total = 0.0
        for e in emps:
            ver = e.current_version_id or e.version_id
            total += _wage_mensual(ver)
        return total


_FACTOR_MES = {
    'annually': 1 / 12.0, 'semi-annually': 1 / 6.0, 'quarterly': 1 / 3.0,
    'bi-monthly': 1 / 2.0, 'monthly': 1.0, 'semi-monthly': 2.0,
    'bi-weekly': 2.165, 'weekly': 4.33, 'daily': 30.4,
}


def _wage_mensual(version):
    if not version or 'wage' not in version._fields:
        return 0.0
    wage = version.wage or 0.0
    sched = version.schedule_pay if 'schedule_pay' in version._fields else ''
    return wage * _FACTOR_MES.get(sched or 'monthly', 1.0)


def rangos_sin(desde, hasta, excluir=None):
    """1.22.0: ([(inicio, fin)], n): los meses de [desde, hasta) que no
    están en `excluir`, juntos en rangos contiguos, y cuántos son."""
    excluir = set(excluir or ())
    desde = fields.Date.to_date(desde)
    hasta = fields.Date.to_date(hasta)
    rangos, n, m = [], 0, desde
    while m < hasta:
        sig = m + relativedelta(months=1)
        if m not in excluir:
            n += 1
            if rangos and rangos[-1][1] == m:
                rangos[-1] = (rangos[-1][0], sig)
            else:
                rangos.append((m, sig))
        m = sig
    return rangos, n


def _meses(date_from, date_to):
    d0 = fields.Date.to_date(date_from)
    d1 = fields.Date.to_date(date_to)
    return max((d1.year - d0.year) * 12 + d1.month - d0.month, 1)


class QbCentroBanda(models.Model):
    """1.7.0: banda de las horas medidas por unidad del producto de la orden.
    Las órdenes de tintorería, acabado e inspección del flujo en dos niveles
    producen kg y las de la ruta vieja, metros: una sola banda en u/h no
    sirve para las dos. En tintorería cada orden programada es un baño y su
    tiempo casi no depende de los kg: la banda va en horas por orden."""
    _name = 'qb.centro.banda'
    _description = 'Banda de velocidad por unidad'
    _order = 'centro_id, uom_id'

    centro_id = fields.Many2one('qb.centro', required=True, ondelete='cascade',
                                index=True)
    uom_id = fields.Many2one(
        'uom.uom', string='Unidad del producto',
        help='Vacía: para cualquier unidad que no tenga su propia banda.')
    por = fields.Selection([
        ('velocidad', 'Unidades por hora'),
        ('orden', 'Horas por orden (baño)')], required=True, default='velocidad')
    minimo = fields.Float(digits=(16, 2), help='0 = sin límite.')
    maximo = fields.Float(digits=(16, 2), help='0 = sin límite.')

    _centro_uom_uniq = models.Constraint(
        'unique(centro_id, uom_id)', 'Ya hay una banda para esa unidad.')
