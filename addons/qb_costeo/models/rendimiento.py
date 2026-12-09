# -*- coding: utf-8 -*-
"""Rendimiento vendible por producto: de cada 100 unidades que salen de
producción, cuántas llegan a primera calidad.

Reglas (heredadas del módulo anterior, memo del 31-ago-2026):

- Se lee `stock.move.line` (el `stock.move` apunta a la ubicación padre y
  dejaba millones de metros sin clasificar).
- Vendible = lo que entra a PT primera calidad. Merma = FE + segundas +
  desperdicio. El FE cuenta como merma: no tiene canal de venta directo.
- Se excluyen los tipos de operación de conversión de unidades y cambio de
  artículo (reetiquetan material ya clasificado).
- Solo entradas desde producción, inspección o liberación: los reingresos
  ya se clasificaron antes.
- Ventana de 12 meses; por producto si clasificó al menos el umbral de
  unidades; abajo del umbral, tasa de planta.
- Lo capturado a mano manda mientras esté vigente (un lote de desarrollo
  no es la producción normal).
- 1.7.0, flujo en dos niveles: de las entradas que salen de una orden de
  fabricación solo cuentan las de la clasificación final (tipos
  `tipos_clasificacion`, 409/411) y las de la ruta vieja; las de la orden en
  kg (tipos `tipos_kg`, 410) no, y la tela en proceso en kg («I» + código)
  nunca, aunque entre a una ubicación de primera o de merma: es un
  semielaborado. La merma de proceso (crudo → tela en kg) ya está en el
  factor del crudo de la lista A; aquí solo va lo que la clasificación
  manda a segunda, FE o desperdicio.
- 1.17.0, primera para planear sin lotes accidentados: los lotes de una tela
  salen casi todos entre 85 y 98 % de primera y unos cuantos se caen a 0-50 %
  (casi todo a FE). El percentil 10 caía en esos lotes y cada orden se
  inflaba como si fuera a salir mal (WC090Q11JNT168: 0.40 con mediana 0.93;
  NN040Q66JNT163: 0, que se volvía 1.0). Ahora un lote con menos de
  `rendimiento_plan_accidente` (0.75) × la mediana de su tela es accidentado:
  no entra al percentil, se cuenta y, si pasan de
  `rendimiento_plan_accidentes_max` (10 %) de los lotes, la tela queda en
  «Revisar» para Ingeniería. Lo capturado para planear va aparte de lo
  capturado para costear.
- 1.24.0, la FE no es pérdida total: de enero a noviembre de 2026 salieron de
  la ubicación de FE 87,522 m vendidos a clientes, a los mismos precios de
  lista que la primera, y ~92,000 m convertidos a producto en kg que se
  vende; el módulo la contaba toda como merma. Ahora la parte de la FE que
  en la ventana salió vendida o convertida a otro artículo que no es saldo
  cuenta como vendible (`fe_recuperacion`, medida por tela; con poca FE, la
  de planta). Lo que se queda en la ubicación sigue siendo merma.
- 1.24.0, rendimiento heredado: un artículo que solo se fabrica
  reetiquetando o convirtiendo otro (X140NT165 es XJ140Q21JNT165 1 a 1) y
  la tela en kg («I» + código, que se vende en kg) no se clasifican: usan
  el rendimiento de su tela. Antes llevaban 1.00 o el promedio de planta y
  la merma de esos metros no se cobraba en ningún lado.
"""
from datetime import date

from dateutil.relativedelta import relativedelta

from odoo import api, fields, models
from odoo.exceptions import UserError

from .horas import codigo_metros, es_proceso_kg

FUENTES = [
    ('manual', 'Capturado con motivo'),
    ('producto', 'Historia propia'),
    ('heredado', 'El de su tela'),
    ('planta', 'Promedio de planta'),
    ('ninguna', 'Sin dato'),
]


class QbProductoRendimiento(models.Model):
    _name = 'qb.producto.rendimiento'
    _description = 'Rendimiento vendible por producto'
    _order = 'product_id'
    _rec_name = 'product_id'

    product_id = fields.Many2one('product.product', required=True,
                                 index=True, ondelete='cascade')
    default_code = fields.Char(related='product_id.default_code', store=True)
    company_id = fields.Many2one(
        'res.company', required=True,
        default=lambda self: self.env.company)
    rendimiento = fields.Float(
        digits=(6, 4), string='Rendimiento vigente',
        help='Fracción de primera calidad que usa el costeo (0.88 = 88 %).')
    fuente = fields.Selection(FUENTES, default='ninguna', required=True)
    rendimiento_calculado = fields.Float(
        digits=(6, 4), help='El que sale de los movimientos de almacén, '
        'aunque mande el manual.')
    unidades_clasificadas = fields.Float(
        digits=(16, 2), help='Unidades que entraron a primera o merma en la '
        'ventana; abajo del umbral se usa la tasa de planta.')
    unidades_vendibles = fields.Float(
        digits=(16, 2), string='Unidades de primera',
        help='Unidades que entraron a primera calidad en la ventana.')
    # 1.24.0: la FE que se recupera cuenta como vendible.
    rendimiento_primera = fields.Float(
        digits=(6, 4), string='Solo primera',
        help='Primera ÷ clasificado, sin contar la FE que se recupera. Es el '
             'rendimiento que usaba el costeo hasta 1.23.')
    fe_unidades = fields.Float(
        digits=(16, 2), string='FE clasificada',
        help='Unidades que la clasificación mandó a FE en la ventana.')
    fe_recuperadas = fields.Float(
        digits=(16, 2), string='FE que salió vendida o convertida',
        help='Unidades que salieron de la ubicación de FE en la ventana a un '
             'cliente o a una orden de conversión o cambio de artículo que no '
             'produce saldo. Puede incluir FE clasificada antes de la ventana.')
    fe_recuperacion = fields.Float(
        digits=(6, 4), string='Recuperación de FE',
        help='Fracción de la FE que el costeo cuenta como vendible: lo que '
             'salió vendido o convertido ÷ lo clasificado a FE, con tope de 1. '
             'Sin historia propia, la de planta.')
    fe_fuente = fields.Selection(
        [('producto', 'Historia propia'), ('planta', 'Promedio de planta'),
         ('ninguna', 'Sin FE')], default='ninguna', required=True,
        string='Fuente de la recuperación')
    heredado_de_id = fields.Many2one(
        'product.product', string='Tela de la que hereda', readonly=True,
        ondelete='set null',
        help='El artículo se fabrica reetiquetando o convirtiendo esta tela '
             '(o es su tela en kg): no se clasifica y usa su rendimiento.')
    # 1.9.0: para planear. El costeo usa el rendimiento del total de metros (lo
    # esperado); para que la venta llegue completa, la clasificación final pide
    # los kg con el rendimiento que cubre la mayoría de los lotes de la tela.
    rendimiento_plan = fields.Float(
        digits=(6, 4), string='Primera para planear',
        help='Fracción de primera que alcanzan o superan los lotes normales de '
             'la tela según la cobertura (parámetro rendimiento_plan_cobertura, '
             '0.90 = 9 de cada 10; los accidentados no cuentan). La lista de '
             'clasificación final pide los kg '
             'con este valor para que la venta llegue completa. Lotes = '
             'lotes de teñido (o la orden de cada rollo en el flujo en kg).')
    plan_fuente = fields.Selection(FUENTES, default='ninguna', required=True,
                                   string='Fuente para planear')
    plan_lotes = fields.Integer(string='Lotes medidos',
                                help='Lotes de la ventana con al menos el mínimo '
                                     'de unidades, accidentados incluidos.')
    # 1.17.0
    plan_mediana = fields.Float(
        digits=(6, 4), string='Mediana de los lotes',
        help='Fracción de primera del lote de en medio. Los lotes por debajo '
             'de esta mediana × rendimiento_plan_accidente son accidentados.')
    plan_accidentes = fields.Integer(
        string='Lotes accidentados',
        help='Lotes que salieron muy abajo de la mediana de la tela (casi todo '
             'a FE, Segunda o Desperdicio). No entran a la primera para '
             'planear: se cubren con existencia o con un baño complementario.')
    plan_revisar = fields.Boolean(
        string='Revisar primera para planear',
        help='Más lotes accidentados que rendimiento_plan_accidentes_max: la '
             'tela tiene un problema de proceso que el número no arregla. '
             'Ingeniería corrige el proceso o captura la primera para planear.')
    calculado_el = fields.Datetime(readonly=True)
    # Captura manual
    rendimiento_manual = fields.Float(
        digits=(6, 4), string='Rendimiento capturado',
        help='Manda sobre el calculado del costeo mientras esté vigente. Desde '
             '1.17.0 no cambia la primera para planear: esa tiene su captura.')
    manual_motivo = fields.Char(string='Motivo')
    manual_vigente_hasta = fields.Date(
        string='Vigente hasta',
        help='Vacío = sin caducidad. Al vencer, el recálculo vuelve al '
             'calculado.')
    # 1.17.0: captura para planear, aparte de la del costeo.
    plan_manual = fields.Float(
        digits=(6, 4), string='Primera para planear capturada',
        help='Manda sobre la primera para planear calculada mientras esté '
             'vigente. No cambia el costeo.')
    plan_manual_motivo = fields.Char(string='Motivo para planear')
    plan_manual_hasta = fields.Date(
        string='Planear vigente hasta',
        help='Vacío = sin caducidad. Al vencer, el recálculo vuelve a la '
             'primera para planear calculada.')

    _product_uniq = models.Constraint(
        'unique(product_id, company_id)',
        'Ya hay un rendimiento para ese producto.')
    _rango = models.Constraint(
        'CHECK(rendimiento_manual >= 0 AND rendimiento_manual <= 1)',
        'El rendimiento capturado es una fracción entre 0 y 1.')
    _rango_plan = models.Constraint(
        'CHECK(plan_manual >= 0 AND plan_manual <= 1)',
        'La primera para planear capturada es una fracción entre 0 y 1.')

    @api.constrains('rendimiento_manual', 'manual_motivo',
                    'plan_manual', 'plan_manual_motivo')
    def _check_manual(self):
        for rec in self:
            if rec.rendimiento_manual and not (rec.manual_motivo or '').strip():
                raise UserError('Escriba el motivo del rendimiento capturado.')
            if rec.plan_manual and not (rec.plan_manual_motivo or '').strip():
                raise UserError('Escriba el motivo de la primera para planear '
                                'capturada.')

    # ------------------------------------------------------------------
    @api.model
    def _ids_param(self, key, default):
        return [int(x) for x in self.env['qb.parametro'].get_list(key, default)
                if x.strip().isdigit()]

    @api.model
    def _saldo_ids(self):
        """1.10.0: productos de saldo en kg (segundas y desperdicio) que salen
        como subproducto de la clasificación final. [0] si no hay, para SQL."""
        codigos = [c.strip() for c in self.env['qb.parametro'].get_list(
            'saldos_clasificacion', 'SALDO DE TELA TEJIDO,SALDO TEJIDO D') if c.strip()]
        ids = self.env['product.product'].with_context(active_test=False).search(
            [('default_code', 'in', codigos)]).ids if codigos else []
        return ids or [0]

    @api.model
    def _saldos_clasificacion(self, desde, hasta, por_lote=False):
        """1.10.0: {(tela, lote): unidades} de merma de los saldos en kg que
        salieron de la clasificación final de cada tela, convertidos a la
        unidad de la tela con la ficha de acabado (kg por unidad). Sin ficha no
        se convierte (no se inventa una conversión). `lote` es None si no se
        pide por lote; si no, el lote del saldo sin su número de rollo, igual
        que en `medir_lotes`."""
        merma = self._ids_param('calidad_locs_merma', '41,42,43')
        origen = self._ids_param('calidad_locs_origen', '15,36,246')
        clasif = self._ids_param('tipos_clasificacion', '409,411') or [0]
        if not (merma and origen):
            return {}
        saldos = tuple(self._saldo_ids())
        # 1.10.1: un baño sin primera ni FE sale en una orden de saldos
        # (quimibond_rollos_bitacora) cuyo producto es el propio saldo; la
        # tela es la del acabado en kg que consume esa orden (E3 de la
        # prueba en main, 2026-11-05).
        self.env.cr.execute("""
            SELECT CASE WHEN mo.product_id IN %s THEN COALESCE((
                       SELECT raw.product_id FROM stock_move raw
                        WHERE raw.raw_material_production_id = mo.id
                          AND raw.state = 'done'
                        ORDER BY raw.id LIMIT 1), mo.product_id)
                   ELSE mo.product_id END AS pid,
                   regexp_replace(COALESCE(lot.name, ''), '-[0-9]{3,}$', '') AS lote,
                   SUM(sml.quantity) AS kg
              FROM stock_move_line sml
              JOIN stock_move sm ON sm.id = sml.move_id
              JOIN mrp_production mo ON mo.id = sm.production_id
              LEFT JOIN stock_lot lot ON lot.id = sml.lot_id
             WHERE sml.state = 'done'
               AND sml.date >= %s AND sml.date < %s
               AND sml.location_dest_id IN %s
               AND sml.location_id IN %s
               AND sml.product_id IN %s
               AND mo.picking_type_id IN %s
               AND sm.company_id = %s
             GROUP BY 1, 2
        """, (saldos, desde, hasta, tuple(merma), tuple(origen), saldos,
              tuple(clasif), self.env.company.id))
        Horas = self.env['qb.producto.horas']
        Prod = self.env['product.product']
        kg_u = {}
        out = {}
        telas = {}
        for pid, lote, kg in self.env.cr.fetchall():
            if pid not in telas:
                # Orden de saldos: del acabado en kg («I» + tela) a la tela
                # en metros. Sin tela, no se cuenta.
                prod = Prod.browse(pid)
                tela = prod
                if es_proceso_kg(prod):
                    tela = Prod.search([('default_code', '=', codigo_metros(
                        prod.default_code))], limit=1)
                telas[pid] = tela.id
            pid = telas[pid]
            if not pid:
                continue
            if pid not in kg_u:
                kg_u[pid] = Horas.kg_por_unidad_ficha(Prod.browse(pid))[0]
            if not kg_u[pid] or not kg:
                continue
            clave = (pid, lote if por_lote else None)
            out[clave] = out.get(clave, 0.0) + kg / kg_u[pid]
        return out

    @api.model
    def _locs_fe(self):
        """1.24.0: ubicaciones de FE (parámetro `calidad_locs_fe`), solo las
        que además son de merma."""
        merma = set(self._ids_param('calidad_locs_merma', '41,42,43'))
        return [i for i in self._ids_param('calidad_locs_fe', '41') if i in merma]

    @api.model
    def _ventana(self, hasta=None, meses=None):
        P = self.env['qb.parametro']
        meses = meses or int(P.get_float('horas_historia_meses', 12)) or 12
        hasta = hasta or (date.today() + relativedelta(days=1))
        return hasta - relativedelta(months=meses), hasta

    @api.model
    def medir_base(self, hasta=None, meses=None):
        """1.24.0: {product_id: (primera, fe, total)} de la clasificación en
        la ventana que termina en `hasta` (exclusivo). `fe` es la parte del
        total que entró a una ubicación de FE."""
        vendible = self._ids_param('calidad_locs_vendible', '40')
        merma = self._ids_param('calidad_locs_merma', '41,42,43')
        origen = self._ids_param('calidad_locs_origen', '15,36,246')
        excluir = self._ids_param('calidad_picking_excluir', '77,147') or [0]
        tipos_kg = self._ids_param('tipos_kg', '410') or [0]
        if not (vendible and merma and origen):
            return {}
        desde, hasta = self._ventana(hasta, meses)
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT sml.product_id,
                   SUM(CASE WHEN sml.location_dest_id IN %s
                            THEN sml.quantity ELSE 0 END) AS vend,
                   SUM(CASE WHEN sml.location_dest_id IN %s
                            THEN sml.quantity ELSE 0 END) AS fe,
                   SUM(sml.quantity) AS total
              FROM stock_move_line sml
              JOIN stock_move sm ON sm.id = sml.move_id
              LEFT JOIN mrp_production mo ON mo.id = sm.production_id
             WHERE sml.state = 'done'
               AND sml.date >= %s AND sml.date < %s
               AND sml.location_dest_id IN %s
               AND sml.location_id IN %s
               AND (sm.picking_type_id IS NULL
                    OR sm.picking_type_id NOT IN %s)
               AND (mo.id IS NULL OR mo.picking_type_id IS NULL
                    OR mo.picking_type_id NOT IN %s)
               AND NOT (sml.product_id IN %s
                        AND COALESCE(mo.picking_type_id, 0) IN %s)
               AND sm.company_id = %s
             GROUP BY sml.product_id
        """, (tuple(vendible), tuple(self._locs_fe() or [0]), desde, hasta,
              tuple(vendible + merma),
              tuple(origen), tuple(excluir), tuple(tipos_kg), tuple(self._saldo_ids()),
              tuple(self._ids_param('tipos_clasificacion', '409,411') or [0]),
              self.env.company.id))
        filas = self.env.cr.fetchall()
        Prod = self.env['product.product']
        datos = {pid: (v or 0.0, fe or 0.0, t or 0.0) for pid, v, fe, t in filas
                 if not es_proceso_kg(Prod.browse(pid))}
        # 1.10.0: segundas y desperdicio salen de la clasificación como saldo
        # en kg; cuentan como merma de su tela, en la unidad de la tela.
        for (pid, _lote), unidades in self._saldos_clasificacion(desde, hasta).items():
            v, fe, t = datos.get(pid, (0.0, 0.0, 0.0))
            datos[pid] = (v, fe, t + unidades)
        return datos

    @api.model
    def medir_fe_recuperada(self, hasta=None, meses=None):
        """1.24.0: {product_id: unidades} que salieron de las ubicaciones de
        FE en la ventana a un cliente o a una orden de conversión de unidades
        o cambio de artículo (`fe_tipos_conversion`) que no produce saldo. Es
        la FE que sí se vende: como FE al precio de lista o como otro
        artículo. Lo que va a reproceso, inspección, cuarentena o ajuste no
        cuenta."""
        fe = self._locs_fe()
        if not fe:
            return {}
        conv = self._ids_param('fe_tipos_conversion', '77,147') or [0]
        desde, hasta = self._ventana(hasta, meses)
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT sml.product_id, SUM(sml.quantity)
              FROM stock_move_line sml
              JOIN stock_move sm ON sm.id = sml.move_id
              JOIN stock_location ld ON ld.id = sml.location_dest_id
              LEFT JOIN mrp_production mo ON mo.id = sm.raw_material_production_id
             WHERE sml.state = 'done'
               AND sml.date >= %s AND sml.date < %s
               AND sml.location_id IN %s
               AND sm.company_id = %s
               AND (ld.usage = 'customer'
                    OR (mo.id IS NOT NULL AND mo.picking_type_id IN %s
                        AND mo.product_id NOT IN %s))
             GROUP BY sml.product_id
        """, (desde, hasta, tuple(fe), self.env.company.id, tuple(conv),
              tuple(self._saldo_ids())))
        return {pid: q or 0.0 for pid, q in self.env.cr.fetchall()}

    @api.model
    def _recuperacion_fe(self, base, recuperada):
        """1.24.0: ({product_id: (fracción, fuente)}, fracción de planta). Por
        tela si tiene historia propia (clasificó al menos
        `rendimiento_min_unidades`); abajo, la de planta (toda la FE que
        salió vendida o convertida ÷ toda la FE clasificada). Tope de 1: en
        la ventana puede salir FE clasificada antes."""
        min_u = self.env['qb.parametro'].get_float('rendimiento_min_unidades', 10000.0)
        tot_fe = sum(fe for _v, fe, _t in base.values())
        tot_rec = sum(q for pid, q in recuperada.items() if base.get(pid, (0, 0, 0))[1] > 0)
        planta = min(tot_rec / tot_fe, 1.0) if tot_fe else 0.0
        out = {}
        for pid, (_v, fe, t) in base.items():
            if fe <= 0:
                out[pid] = (0.0, 'ninguna')
            elif t >= min_u:
                out[pid] = (min(recuperada.get(pid, 0.0) / fe, 1.0), 'producto')
            else:
                out[pid] = (planta, 'planta')
        return out, planta

    @api.model
    def medir(self, hasta=None, meses=None):
        """{product_id: (vendible, total)} en la ventana que termina en
        `hasta` (exclusivo), más la tasa de planta. 1.24.0: vendible =
        primera + la FE que se recupera."""
        base = self.medir_base(hasta, meses)
        if not base:
            return {}, 1.0
        rec, _planta_fe = self._recuperacion_fe(
            base, self.medir_fe_recuperada(hasta, meses))
        datos = {pid: (v + rec[pid][0] * fe, t) for pid, (v, fe, t) in base.items()}
        tot_v = sum(v for v, _t in datos.values())
        tot_t = sum(t for _v, t in datos.values())
        return datos, (tot_v / tot_t if tot_t else 1.0)

    @api.model
    def _tela_origen(self, product, _vistos=None):
        """1.24.0: la tela de la que un artículo hereda el rendimiento, o
        vacío. (a) La tela en kg («I» + código) hereda de su tela en metros.
        (b) Un artículo cuya receta vigente es de reetiquetado
        (`tipos_reetiquetado`: conversión de unidades, cambio de artículo) con
        un solo componente almacenable hereda de ese componente: no tiene
        otra ruta (`_bom_vigente` deja esas recetas al final). Si el
        componente también hereda, se sigue la cadena. `recalcular` solo usa
        la herencia cuando la tela clasificó al menos tantas unidades como el
        artículo."""
        Prod = self.env['product.product']
        Horas = self.env['qb.producto.horas']
        vistos = _vistos or set()
        if not product or product.id in vistos:
            return Prod
        vistos.add(product.id)
        padre = Prod
        if es_proceso_kg(product):
            padre = Prod.search([
                ('default_code', '=', codigo_metros(product.default_code))], limit=1)
        else:
            bom = Horas._bom_vigente(product)
            if bom and bom.picking_type_id.id in Horas._tipos(
                    'tipos_reetiquetado', '77,147,78,106,107'):
                comps = bom.bom_line_ids.filtered(
                    lambda l: not l._skip_bom_line(product)
                    and l.product_id.type != 'service').mapped('product_id')
                if len(comps) == 1 and comps != product:
                    padre = comps
        if not padre:
            return Prod
        return self._tela_origen(padre, vistos) or padre

    @api.model
    def medir_lotes(self, hasta=None, meses=None):
        """1.9.0: {product_id: [fracción de primera de cada lote]} en la
        ventana. Mismos filtros que `medir`; el lote es el lote de producción:
        el de teñido en la ruta vieja («20361 J2») o, en el flujo en kg, la
        orden de cada rollo (el lote «<orden>-0001» sin su número de rollo).
        Lotes con menos de `rendimiento_plan_min_lote` unidades no cuentan
        (retazos y reprocesos)."""
        P = self.env['qb.parametro']
        vendible = self._ids_param('calidad_locs_vendible', '40')
        merma = self._ids_param('calidad_locs_merma', '41,42,43')
        origen = self._ids_param('calidad_locs_origen', '15,36,246')
        excluir = self._ids_param('calidad_picking_excluir', '77,147') or [0]
        tipos_kg = self._ids_param('tipos_kg', '410') or [0]
        if not (vendible and merma and origen):
            return {}
        min_lote = P.get_float('rendimiento_plan_min_lote', 500.0)
        meses = meses or int(P.get_float('horas_historia_meses', 12)) or 12
        hasta = hasta or (date.today() + relativedelta(days=1))
        desde = hasta - relativedelta(months=meses)
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT sml.product_id,
                   regexp_replace(COALESCE(lot.name, ''), '-[0-9]{3,}$', '') AS lote,
                   SUM(CASE WHEN sml.location_dest_id IN %s
                            THEN sml.quantity ELSE 0 END) AS vend,
                   SUM(sml.quantity) AS total
              FROM stock_move_line sml
              JOIN stock_move sm ON sm.id = sml.move_id
              JOIN stock_lot lot ON lot.id = sml.lot_id
              LEFT JOIN mrp_production mo ON mo.id = sm.production_id
             WHERE sml.state = 'done'
               AND sml.date >= %s AND sml.date < %s
               AND sml.location_dest_id IN %s
               AND sml.location_id IN %s
               AND (sm.picking_type_id IS NULL
                    OR sm.picking_type_id NOT IN %s)
               AND (mo.id IS NULL OR mo.picking_type_id IS NULL
                    OR mo.picking_type_id NOT IN %s)
               AND NOT (sml.product_id IN %s
                        AND COALESCE(mo.picking_type_id, 0) IN %s)
               AND sm.company_id = %s
             GROUP BY 1, 2
        """, (tuple(vendible), desde, hasta, tuple(vendible + merma),
              tuple(origen), tuple(excluir), tuple(tipos_kg), tuple(self._saldo_ids()),
              tuple(self._ids_param('tipos_clasificacion', '409,411') or [0]),
              self.env.company.id))
        filas = self.env.cr.fetchall()
        Prod = self.env['product.product']
        por_lote = {(pid, lote): [v or 0.0, t or 0.0] for pid, lote, v, t in filas}
        for clave, unidades in self._saldos_clasificacion(desde, hasta, por_lote=True).items():
            por_lote.setdefault(clave, [0.0, 0.0])[1] += unidades
        out = {}
        for (pid, _lote), (v, t) in por_lote.items():
            if not t or t < min_lote:
                continue
            out.setdefault(pid, []).append(v / t)
        return {pid: lotes for pid, lotes in out.items()
                if not es_proceso_kg(Prod.browse(pid))}

    @api.model
    def _cubre(self, fracciones, cobertura):
        """El valor que alcanzan o superan `cobertura` de los lotes: con 0.90,
        el que dejan abajo solo 1 de cada 10 (percentil 10, sin interpolar)."""
        orden = sorted(fracciones)
        if not orden:
            return 0.0
        # 1e-9: (1 - 0.9) × 10 da 0.999… en punto flotante.
        idx = int((1.0 - cobertura) * len(orden) + 1e-9)
        return orden[min(max(idx, 0), len(orden) - 1)]

    @api.model
    def _separar_accidentes(self, fracciones, umbral):
        """1.17.0: (normales, accidentados, mediana). Accidentado = lote con
        menos de `umbral` × la mediana de la tela."""
        if not fracciones:
            return [], [], 0.0
        orden = sorted(fracciones)
        n = len(orden)
        mediana = (orden[n // 2] if n % 2 else
                   (orden[n // 2 - 1] + orden[n // 2]) / 2.0)
        # 1e-9: 0.75 × 0.8 da 0.6000…01 en punto flotante.
        limite = umbral * mediana - 1e-9
        normales = [f for f in fracciones if f >= limite]
        accidentes = [f for f in fracciones if f < limite]
        return normales, accidentes, mediana

    @api.model
    def recalcular(self, products=None, hasta=None):
        """Recalcula el rendimiento de `products` (default: los que tienen
        historia o captura manual). Devuelve las filas."""
        P = self.env['qb.parametro']
        company = self.env.company
        min_u = P.get_float('rendimiento_min_unidades', 10000.0)
        base = self.medir_base(hasta)
        recuperada = self.medir_fe_recuperada(hasta)
        rec_fe, _planta_fe = self._recuperacion_fe(base, recuperada)
        datos = {pid: (v + rec_fe[pid][0] * fe, t) for pid, (v, fe, t) in base.items()}
        tot_t = sum(t for _v, t in datos.values())
        planta = (sum(v for v, _t in datos.values()) / tot_t) if tot_t else 1.0
        lotes = self.medir_lotes(hasta)
        cobertura = min(max(P.get_float('rendimiento_plan_cobertura', 0.90), 0.5), 1.0)
        min_lotes = int(P.get_float('rendimiento_plan_min_lotes', 8)) or 1
        umbral = min(max(P.get_float('rendimiento_plan_accidente', 0.75), 0.0), 1.0)
        acc_max = P.get_float('rendimiento_plan_accidentes_max', 0.10)
        separados = {pid: self._separar_accidentes(fs, umbral)
                     for pid, fs in lotes.items()}
        planta_plan = self._cubre(
            [f for norm, _a, _m in separados.values() for f in norm],
            cobertura) or planta
        hoy = fields.Date.today()
        existentes = {r.product_id.id: r for r in self.search(
            [('company_id', '=', company.id)])}
        Prod = self.env['product.product']
        if products is None:
            ids = set(datos) | set(existentes) | set(lotes)
            # 1.24.0: lo que hereda de su tela necesita fila aunque nunca se
            # haya clasificado.
            calculables = self.env['qb.producto.horas']._productos_a_calcular()
        else:
            ids = set(products.ids)
            calculables = products
        origen = {}
        for p in calculables | Prod.browse(list(ids)):
            tela = self._tela_origen(p)
            if tela:
                origen[p.id] = tela.id
        ids |= set(origen)
        # Primero las telas con historia propia: las que heredan leen su fila.
        if products is not None:
            ids |= {t for t in origen.values() if t not in existentes}
        ahora = fields.Datetime.now()
        filas = self.browse()
        propios = {}
        for pid in sorted(ids, key=lambda i: i in origen):
            rec = existentes.get(pid)
            v, t = datos.get(pid, (0.0, 0.0))
            if t >= min_u:
                calc, fuente = (v / t if t else 1.0), 'producto'
            elif t > 0:
                calc, fuente = planta, 'planta'
            else:
                calc, fuente = planta, 'planta'
            manual = rec and rec.rendimiento_manual and (
                not rec.manual_vigente_hasta or rec.manual_vigente_hasta >= hoy)
            vigente = rec.rendimiento_manual if manual else calc
            fuente = 'manual' if manual else fuente
            # 1.24.0: lo reetiquetado, lo convertido y la tela en kg usan el
            # rendimiento vigente de su tela si ésta lo tiene medido o
            # capturado. Lo capturado en el propio artículo manda.
            tela_id = origen.get(pid)
            heredado = False
            # Si el artículo clasifica más que su tela (un importado que se
            # inspecciona ya con su código), su historia es la buena.
            if tela_id and not manual and \
                    base.get(tela_id, (0, 0, 0.0))[2] >= t:
                padre = propios.get(tela_id)
                if padre is None and tela_id in existentes:
                    e = existentes[tela_id]
                    padre = (e.rendimiento, e.fuente)
                if padre and padre[1] in ('producto', 'manual') and padre[0]:
                    vigente, fuente, heredado = padre[0], 'heredado', tela_id
            propios[pid] = (vigente, fuente)
            v0, fe0, _t0 = base.get(pid, (0.0, 0.0, 0.0))
            fs = lotes.get(pid, [])
            normales, accidentes, mediana = separados.get(pid, ([], [], 0.0))
            plan_manual = rec and rec.plan_manual and (
                not rec.plan_manual_hasta or rec.plan_manual_hasta >= hoy)
            # 1.17.1: el mínimo de lotes cuenta todos los lotes medidos. Con
            # el mínimo sobre los normales, una tela con muchos accidentes
            # (WD038Q46JNG163: 12 lotes, 5 caídos, mediana 0.58) caía al
            # valor de planta (0.84) y planeaba menos merma que la real.
            propio = (self._cubre(normales, cobertura)
                      if len(fs) >= min_lotes and normales else 0.0)
            if plan_manual:
                plan, plan_fuente = rec.plan_manual, 'manual'
            elif propio:
                plan, plan_fuente = propio, 'producto'
            else:
                # Pocos lotes, o una tela cuyos lotes salen todos en 0: el
                # valor de planta, nunca 1.0 por un cálculo en cero.
                plan, plan_fuente = planta_plan, 'planta'
            revisar = bool(len(fs) >= min_lotes
                           and len(accidentes) > acc_max * len(fs))
            vals = {
                'rendimiento_calculado': calc,
                'rendimiento': vigente,
                'fuente': fuente,
                'heredado_de_id': heredado,
                'rendimiento_primera': (v0 / t) if t else 0.0,
                'fe_unidades': fe0,
                'fe_recuperadas': recuperada.get(pid, 0.0) if fe0 else 0.0,
                'fe_recuperacion': rec_fe.get(pid, (0.0, 'ninguna'))[0],
                'fe_fuente': rec_fe.get(pid, (0.0, 'ninguna'))[1],
                'rendimiento_plan': plan or 1.0, 'plan_fuente': plan_fuente,
                'plan_lotes': len(fs),
                'plan_mediana': mediana, 'plan_accidentes': len(accidentes),
                'plan_revisar': revisar,
                'unidades_clasificadas': t, 'unidades_vendibles': v0,
                'calculado_el': ahora,
            }
            if rec:
                rec.write(vals)
            else:
                rec = self.create(dict(vals, product_id=pid, company_id=company.id))
            filas |= rec
        return filas

    @api.model
    def planta(self, hasta=None):
        return self.medir(hasta)[1]

    @api.model
    def para(self, product, hasta=None):
        """Rendimiento de un producto para costear: la fila vigente; sin
        fila, la tasa de planta. Devuelve (fracción, fuente)."""
        rec = self.search([('product_id', '=', product.id),
                           ('company_id', '=', self.env.company.id)], limit=1)
        if rec and rec.fuente != 'ninguna':
            return rec.rendimiento or 1.0, rec.fuente
        return self.planta(hasta), 'planta'

    @api.model
    def plan_para(self, product):
        """1.9.0: (fracción de primera para planear, fuente). Sin fila, 1.0 y
        'ninguna': sin dato no se infla la orden."""
        rec = self.search([('product_id', '=', product.id),
                           ('company_id', '=', self.env.company.id)], limit=1)
        if rec and rec.rendimiento_plan and rec.plan_fuente != 'ninguna':
            return rec.rendimiento_plan, rec.plan_fuente
        return 1.0, 'ninguna'

    @api.model
    def cron_recalcular(self):
        for company in self.env['res.company'].search([]):
            self.with_company(company).recalcular()

    def action_recalcular_todo(self):
        self.recalcular()
        return {
            'type': 'ir.actions.act_window',
            'name': 'Rendimiento vendible',
            'res_model': 'qb.producto.rendimiento',
            'view_mode': 'list,form',
        }
