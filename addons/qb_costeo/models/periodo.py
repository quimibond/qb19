# -*- coding: utf-8 -*-
"""Período de costeo: tarifas por centro, capacidad ociosa y compuerta de
cierre.

Por cada centro directo:

    pool_fijo      = gasto fijo del centro en el mayor, suavizado N meses
                     (+ su parte de la nómina de fábrica y de los indirectos)
    pool_variable  = energía y consumibles del centro, mes real; desde
                     1.18.0 la energía con reparto «Por metros producidos»
                     carga $/m (gasto ÷ metros de N meses) × metros del mes
    tarifa_fija    = pool_fijo ÷ horas normales
    tarifa_var     = pool_variable ÷ horas reales
    tarifa         = tarifa_fija + tarifa_var
    ociosidad      = pool_fijo − tarifa_fija × horas reales   (IAS 2)

1.19.0, capacidad normal: la ventana del promedio (gasto fijo, producción
normal, energía por metro y operación) termina en el último mes completo:
un mes que no ha terminado no entra a su propia tarifa. Con capacidad normal
por promedio de producción, un mes arriba del promedio ya no baja la tarifa:
absorbe de más y queda como variación de volumen favorable. El gasto real
del mes se compara con lo absorbido:

    pool_fijo_mes      = gasto fijo real del mes (mismos repartos)
    absorbido          = tarifa_fija × horas reales
    variacion_volumen  = pool_fijo − absorbido     (+ ociosidad, − sobreabsorción)
    variacion_gasto    = pool_fijo_mes − pool_fijo (+ gastó más que su promedio)
    pool_fijo_mes − absorbido = variacion_volumen + variacion_gasto

Al cerrar, la tarifa se publica en «Costo por hora» de los centros de
trabajo de Odoo y Odoo costea con ella las órdenes del mes siguiente.
"""
from datetime import date

from dateutil.relativedelta import relativedelta

from markupsafe import Markup

from odoo import api, fields, models
from odoo.exceptions import UserError

from .centro import rangos_sin


class QbPeriodo(models.Model):
    _name = 'qb.periodo'
    _description = 'Período de costeo'
    _inherit = ['mail.thread']
    _order = 'period desc'
    _rec_name = 'period'

    period = fields.Date(required=True, index=True,
                         help='Primer día del mes.')
    company_id = fields.Many2one(
        'res.company', required=True,
        default=lambda self: self.env.company)
    state = fields.Selection([
        ('borrador', 'Borrador'), ('cerrado', 'Cerrado')],
        default='borrador', required=True, tracking=True)
    calculado_el = fields.Datetime(readonly=True)
    cerrado_el = fields.Datetime(readonly=True)
    cerrado_por = fields.Many2one('res.users', readonly=True)
    reaperturas = fields.Integer(readonly=True)
    motivo_reapertura = fields.Char()
    tarifa_ids = fields.One2many('qb.tarifa', 'periodo_id', string='Tarifas')
    costo_ids = fields.One2many('qb.costo.unitario', 'periodo_id',
                                string='Costo por producto')
    costos_calculado_el = fields.Datetime(readonly=True)
    costos_ventas = fields.Float(
        string='Ventas costeadas', readonly=True, digits=(16, 2))
    costos_total = fields.Float(
        string='Costo total de lo vendido', readonly=True, digits=(16, 2))
    costos_margen_neto = fields.Float(
        string='Margen neto $', readonly=True, digits=(16, 2))
    costos_margen_neto_pct = fields.Float(
        string='Margen neto %', readonly=True, digits=(6, 2))
    costos_calidad_pct = fields.Float(
        string='Ventas con dato de calidad alta %', readonly=True,
        digits=(6, 1),
        help='Parte de las ventas del mes cuyo costo salió de horas medidas '
             'o estándar, sin validaciones abiertas. Es el indicador CO-04.')
    costos_n = fields.Integer(string='Productos costeados', readonly=True)
    # 1.11.0: capa de absorción (conversión que le falta al inventario);
    # 1.11.1: en neto por categoría.
    energia_ids = fields.One2many(
        'qb.periodo.energia', 'periodo_id', string='Energía por metro',
        help='1.18.0: cómo se repartió la energía clasificada por metros '
             'producidos: gasto, metros, $/m y lo cargado a cada centro.')
    capa_ids = fields.One2many('qb.capa.absorcion', 'periodo_id',
                               string='Capa de absorción')
    capa_categoria_ids = fields.One2many(
        'qb.capa.absorcion.categoria', 'periodo_id',
        string='Capa por categoría')
    capa_calculada_el = fields.Datetime(
        string='Capa calculada el', readonly=True)
    capa_valor_odoo = fields.Float(
        string='Inventario en Odoo', readonly=True, digits=(16, 2),
        help='Valor en Odoo, al último día del período, de los productos que '
             'entran a la capa (parámetro capa_categorias).')
    capa_valor_completo = fields.Float(
        string='Inventario medido a costo completo', readonly=True,
        digits=(16, 2),
        help='Lo que el módulo puede medir, a costo vendible del módulo.')
    capa_total = fields.Float(
        string='Conversión a capitalizar', readonly=True, digits=(16, 2),
        help='Saldo que debe tener la cuenta de conversión capitalizada al '
             'cierre del período: por categoría, la diferencia neta contra '
             'Odoo acotada entre 0 y la conversión del módulo.')
    capa_sin_costo_valor = fields.Float(
        string='Inventario sin medir', readonly=True, digits=(16, 2),
        help='Valor en Odoo de lo que el módulo no puede medir (sin costo o '
             'sin fabricación). Si es grande, la capa se queda corta.')

    suavizado_fijo_meses = fields.Integer(
        default=lambda self: int(self.env['qb.parametro'].get_float(
            'suavizado_fijo_meses', 12)),
        help='Meses promediados para el gasto fijo (la renta y la nómina '
             'llegan a saltos al mayor; la tarifa no debe saltar con ellas).')
    meses_excluidos = fields.Char(
        string='Meses fuera de los promedios', readonly=True,
        help='1.22.0: meses de la ventana que no entraron al gasto fijo, a '
             'la producción normal, a la energía por metro ni a la '
             'operación de este período, con su motivo. Se definen en '
             'Configuración de costos → Meses fuera de los promedios.')
    ventas_month = fields.Float(
        string='Ventas/mes (suavizadas)', readonly=True, digits=(16, 2))
    operacion_month = fields.Float(
        string='Operación/mes (suavizada)', readonly=True, digits=(16, 2))
    op_base = fields.Selection(
        [('precio', '% del precio'), ('costo', '% sobre el costo')],
        string='Base de la operación', required=True,
        default=lambda self: self._op_base_default(),
        help='1.19.0: sobre qué se cobra el gasto de administración y ventas '
             'a cada unidad. «% del precio»: administración y ventas ÷ ventas '
             '(como antes). «% sobre el costo»: administración y ventas ÷ '
             'costo vendible de lo vendido, en los mismos meses; no depende '
             'del precio. Parámetro operacion_base.')
    op_pct = fields.Float(
        string='Operación %', readonly=True, digits=(16, 6),
        help='Fracción que cada unidad paga de oficinas y vendedores, sobre '
             'la base de la operación (precio o costo), suavizada.')
    op_pct_ventas = fields.Float(
        string='Operación % de ventas', readonly=True, digits=(16, 6),
        help='1.19.0: administración y ventas ÷ ventas en la ventana, sea '
             'cual sea la base (referencia).')
    op_meses = fields.Integer(
        string='Meses de la operación', readonly=True,
        help='1.19.0: meses con costo que entraron a la tasa sobre el costo.')
    operacion_ventana = fields.Float(
        string='Operación de la ventana', readonly=True, digits=(16, 2),
        help='1.19.0: gasto de administración y ventas de los meses de la '
             'tasa sobre el costo.')
    costo_vendido_ventana = fields.Float(
        string='Costo vendible de lo vendido (ventana)', readonly=True,
        digits=(16, 2),
        help='1.19.0: Σ costo vendible × cantidad vendida de esos meses, '
             'cada uno con el costeo de su período.')
    pool_fijo_total = fields.Float(readonly=True, digits=(16, 2))
    pool_variable_total = fields.Float(readonly=True, digits=(16, 2))
    ociosidad_total = fields.Float(
        readonly=True, digits=(16, 2),
        help='Costo fijo de la capacidad parada en todos los centros. Va al '
             'resultado del mes, no al producto.')
    variacion_volumen_total = fields.Float(
        string='Variación de volumen', readonly=True, digits=(16, 2),
        help='1.19.0: Σ gasto fijo promedio − lo absorbido a tarifa normal. '
             'Positiva: capacidad ociosa; negativa: el mes produjo arriba '
             'de lo normal y absorbió de más. Va al resultado del mes.')
    variacion_gasto_total = fields.Float(
        string='Variación de gasto', readonly=True, digits=(16, 2),
        help='1.19.0: Σ gasto fijo real del mes − gasto fijo promedio. '
             'Positiva: el mes gastó más que su promedio (aguinaldo, '
             'mantenimiento mayor). Va al resultado del mes. Volumen + gasto '
             '= gasto real del mes − lo absorbido: así el mes cuadra con el '
             'mayor aunque la tarifa sea la normal.')
    variacion_eficiencia_total = fields.Float(
        string='Variación de eficiencia', readonly=True, digits=(16, 2),
        help='1.20.0: Σ (horas capturadas − horas estándar) × tarifa de los '
             'centros por horas estándar. Informativa: el producto carga el '
             'estándar y el mes ya cuadra con volumen + gasto.')
    ventana_hasta = fields.Date(
        string='Promedios hasta', readonly=True,
        help='1.19.0: último día de la ventana de los promedios (gasto fijo, '
             'producción normal, energía por metro y operación). Si el mes '
             'no ha terminado es el fin del mes anterior: los días que van '
             'del mes no entran a su tarifa.')
    sin_clasificar = fields.Float(
        string='Gasto sin clasificar', readonly=True, digits=(16, 2),
        help='Saldo del mes en cuentas de resultados que nadie clasificó. '
             'Debe ser 0: es gasto invisible para el costeo.')
    bloqueos = fields.Text(
        string='Qué impide cerrar', readonly=True,
        help='Vacío = se puede cerrar. Cada línea es una condición de la '
             'compuerta que no se cumple.')
    notas = fields.Text()

    _period_company_uniq = models.Constraint(
        'unique(period, company_id)', 'Ya existe ese período.')

    @api.model
    def _op_base_default(self):
        base = self.env['qb.parametro'].get_text('operacion_base', 'precio')
        return base if base in ('precio', 'costo') else 'precio'

    # ------------------------------------------------------------------
    # Ventana y mayor
    # ------------------------------------------------------------------
    @property
    def date_from(self):
        return date(self.period.year, self.period.month, 1)

    @property
    def date_to(self):
        return self.date_from + relativedelta(months=1)

    def _fin_ventana(self):
        """1.19.0: fin (exclusivo) de la ventana de los promedios: el fin
        del período si el mes ya terminó; si no, su primer día (la ventana
        acaba en el último mes completo). Así un mes recién abierto no
        promedia unos días de gasto como si fueran el mes entero."""
        self.ensure_one()
        hoy = fields.Date.context_today(self)
        return self.date_to if self.date_to <= hoy else self.date_from

    def _refs_excluidas_sql(self):
        """Asientos que no se reparten (cierre anual, enajenaciones), por
        referencia; igual que el módulo anterior."""
        refs = self.env['qb.parametro'].get_list(
            'refs_fuera_de_costeo', 'CIERRE ANUAL,ENAJENACI')
        if not refs:
            return 'TRUE', ()
        conds = ' AND '.join(['COALESCE(am.ref, \'\') NOT ILIKE %s'] * len(refs))
        return conds, tuple('%%%s%%' % r for r in refs)

    def _gasto_por_clase(self, date_from, date_to):
        """{(bucket, centro_id): monto} del mayor en la ventana, con el % de
        cada clasificación. Positivo = gasto; las ventas salen positivas
        también (se invierte el crédito)."""
        self.ensure_one()
        cond, params = self._refs_excluidas_sql()
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT c.bucket, c.centro_id,
                   SUM(CASE WHEN c.bucket = 'ventas' THEN -aml.balance
                            ELSE aml.balance END * c.pct / 100.0)
            FROM account_move_line aml
            JOIN account_move am ON am.id = aml.move_id
            JOIN qb_cuenta_clase c ON c.account_id = aml.account_id
                                  AND c.company_id = aml.company_id
            WHERE aml.parent_state = 'posted'
              AND aml.company_id = %s
              AND aml.date >= %s AND aml.date < %s
              AND c.reparto = 'pct'
              AND """ + cond + """
            GROUP BY c.bucket, c.centro_id
        """, (self.company_id.id, date_from, date_to) + params)
        return {(b, cid): m or 0.0 for b, cid, m in self.env.cr.fetchall()}

    def _gasto_por_cuenta(self, account_ids, date_from, date_to):
        """1.18.0: {account_id: gasto} del mayor en la ventana, sin
        porcentaje (para la energía repartida por metros)."""
        self.ensure_one()
        if not account_ids:
            return {}
        cond, params = self._refs_excluidas_sql()
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT aml.account_id, SUM(aml.balance)
            FROM account_move_line aml
            JOIN account_move am ON am.id = aml.move_id
            WHERE aml.parent_state = 'posted'
              AND aml.company_id = %s
              AND aml.account_id IN %s
              AND aml.date >= %s AND aml.date < %s
              AND """ + cond + """
            GROUP BY aml.account_id
        """, (self.company_id.id, tuple(account_ids), date_from, date_to)
            + params)
        return {a: m or 0.0 for a, m in self.env.cr.fetchall()}

    def _energia_por_metros(self, centros_validos):
        """1.18.0: reparte la energía clasificada «Por metros producidos».

        Por cada cuenta, $/m = gasto de la cuenta ÷ metros producidos por los
        centros de sus filas, los dos en los últimos `energia_metros_meses`
        meses (como la hoja de Mantenimiento: luz ÷ metros totales, gas ÷
        metros de Acabado). Cada centro carga ese $/m × sus metros del mes,
        así la tarifa variable de todos sale con el mismo $/m. Devuelve
        ({centro_id: monto}, [vals de qb.periodo.energia])."""
        self.ensure_one()
        filas = self.env['qb.cuenta.clase'].search([
            ('company_id', '=', self.company_id.id),
            ('bucket', '=', 'energia'), ('reparto', 'in', ('metros', 'kg'))])
        if not filas:
            return {}, []
        meses = int(self.env['qb.parametro'].get_float(
            'energia_metros_meses', 12)) or 1
        fin = self._fin_ventana()
        d0 = fin - relativedelta(months=meses)
        cuentas = filas.mapped('account_id')
        rangos, meses = rangos_sin(d0, fin, self._meses_excluidos())
        gasto_ventana = {}
        for a, b in rangos:
            for k, v in self._gasto_por_cuenta(cuentas.ids, a, b).items():
                gasto_ventana[k] = gasto_ventana.get(k, 0.0) + v
        gasto_mes = self._gasto_por_cuenta(
            cuentas.ids, self.date_from, self.date_to)
        # 1.23.0: una cuenta por kilos mide la producción en kg de tela.
        u_ventana, u_mes = {}, {}
        for base, metodo in (('metros', 'produccion_unidades'),
                             ('kg', 'produccion_kg')):
            for c in filas.filtered(lambda f: f.reparto == base).mapped('centro_id'):
                medir = getattr(c, metodo)
                u_ventana[base, c.id] = sum(medir(a, b) for a, b in rangos)
                u_mes[base, c.id] = medir(self.date_from, self.date_to)
        cargo, lineas = {}, []
        for cuenta in cuentas:
            mias = filas.filtered(lambda f: f.account_id == cuenta)
            base = mias[0].reparto
            centros = mias.mapped('centro_id').filtered(
                lambda c: c.id in centros_validos)
            metros = sum(u_ventana[base, c.id] for c in centros)
            monto = gasto_ventana.get(cuenta.id, 0.0)
            factor = monto / metros if metros else 0.0
            for c in mias.mapped('centro_id'):
                valido = c.id in centros_validos
                cargado = factor * u_mes[base, c.id] if valido else 0.0
                # Por kilos no entra a la tarifa del centro: cada producto
                # paga $/kg × sus kilos (`factores_kg`).
                if valido and base == 'metros':
                    cargo[c.id] = cargo.get(c.id, 0.0) + cargado
                lineas.append({
                    'periodo_id': self.id, 'account_id': cuenta.id,
                    'centro_id': c.id, 'meses': meses, 'base': base,
                    'fecha_desde': d0, 'fecha_hasta': fin,
                    'gasto_mes': gasto_mes.get(cuenta.id, 0.0),
                    'gasto_ventana': monto,
                    'metros_ventana': metros,
                    'factor': factor,
                    'metros_centro_ventana': u_ventana[base, c.id],
                    'metros_mes': u_mes[base, c.id],
                    'cargado': cargado,
                    'excluido': not valido,
                })
        return cargo, lineas

    def _gasto_sin_clasificar(self, date_from, date_to):
        self.ensure_one()
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT COALESCE(SUM(aml.balance), 0)
            FROM account_move_line aml
            JOIN account_account aa ON aa.id = aml.account_id
            LEFT JOIN qb_cuenta_clase c ON c.account_id = aml.account_id
                                       AND c.company_id = aml.company_id
            WHERE aml.parent_state = 'posted'
              AND aml.company_id = %s
              AND aml.date >= %s AND aml.date < %s
              AND c.id IS NULL
              AND aa.account_type IN ('expense_direct_cost', 'expense',
                                      'expense_depreciation')
        """, (self.company_id.id, date_from, date_to))
        return self.env.cr.fetchone()[0] or 0.0

    def _suavizado(self, meses):
        """Gasto mensual promedio de los `meses` completos que terminan en
        el período (o en el mes anterior, si el período no ha terminado):
        {(bucket, centro_id): monto/mes}."""
        fin = self._fin_ventana()
        d0 = fin - relativedelta(months=meses)
        rangos, n = rangos_sin(d0, fin, self._meses_excluidos())
        tot = {}
        for a, b in rangos:
            for k, v in self._gasto_por_clase(a, b).items():
                tot[k] = tot.get(k, 0.0) + v
        return {k: v / n for k, v in tot.items()} if n else {}

    def factores_kg(self):
        """1.23.0: {centro_id: $/kg} de la energía repartida por kilos: lo
        que paga, por cada kilo suyo, un producto que pasa por el centro."""
        self.ensure_one()
        out = {}
        for e in self.energia_ids:
            if e.base == 'kg' and not e.excluido:
                out[e.centro_id.id] = out.get(e.centro_id.id, 0.0) + e.factor
        return out

    def _meses_excluidos(self):
        """1.22.0: {primer día} de los meses que Dirección sacó de los
        promedios (Configuración de costos → Meses fuera de los promedios)."""
        self.ensure_one()
        return set(self.env['qb.mes.excluido'].search(
            [('company_id', '=', self.company_id.id)]).mapped('period'))

    # ------------------------------------------------------------------
    # Cálculo
    # ------------------------------------------------------------------
    def action_calcular(self):
        for rec in self:
            if rec.state == 'cerrado':
                raise UserError(
                    'El período %s está cerrado. Reábralo con motivo para '
                    'recalcularlo.' % rec.period)
            rec._calcular()
        return True

    def _calcular(self):
        self.ensure_one()
        Centro = self.env['qb.centro']
        centros = Centro.search([('company_id', '=', self.company_id.id)])
        directos = centros.filtered(lambda c: c.nature == 'directo')
        if not directos:
            raise UserError('No hay centros directos configurados.')

        fin = self._fin_ventana()
        excluidos = self._meses_excluidos()
        fijo = self._suavizado(self.suavizado_fijo_meses or 1)
        real = self._gasto_por_clase(self.date_from, self.date_to)

        # 1.8.0: un centro con «Tarifa fija de» no junta gasto ni entra a los
        # repartos: lo suyo va al centro de la tarifa y cobra solo su tarifa
        # fija (las abridoras con Acabado; la energía es de las ramas).
        dependientes = directos.filtered(
            lambda c: c.tarifa_de_id in directos and not c.tarifa_de_id.tarifa_de_id)
        padre_de = {c.id: c.tarifa_de_id.id for c in dependientes}
        horas_dep = {}
        for c in dependientes:
            hn, hn_fuente = c.horas_normales(self.date_from, self.date_to,
                                             hasta=fin, excluir=excluidos)
            hr, hr_fuente = c.horas_reales(self.date_from, self.date_to)
            horas_dep[c.id] = (hn, hn_fuente, hr, hr_fuente)
        directos -= dependientes
        # 1.12.0: un centro que absorbe por unidad producida cobra por kg o
        # por m; las horas de sus dependientes no le suman capacidad ni
        # absorben su gasto, y con centros en unidades distintas las horas
        # normales ya no sirven de llave de reparto: se usa la nómina directa.
        por_unidad = {c.id for c in directos if c.absorcion == 'unidad'}

        # Horas y nómina por centro directo (llaves de reparto).
        datos = {}
        for c in directos:
            hn, hn_fuente = c.horas_normales(self.date_from, self.date_to,
                                             hasta=fin, excluir=excluidos)
            hr, hr_fuente = c.horas_reales(self.date_from, self.date_to)
            datos[c.id] = {
                'horas_normales': hn, 'horas_fuente': hn_fuente,
                'horas_reales': hr, 'horas_reales_fuente': hr_fuente,
                'nomina': c.nomina_mensual(),
                'fijo': 0.0, 'variable': 0.0, 'indirecto': 0.0,
                'fijo_mes': 0.0, 'indirecto_mes': 0.0,
            }

        def repartir(monto, llave, destino):
            pesos = {cid: d[llave] for cid, d in datos.items()}
            if llave == 'partes_iguales' or not sum(pesos.values()):
                pesos = {cid: 1.0 for cid in datos}
            total = sum(pesos.values())
            for cid, p in pesos.items():
                datos[cid][destino] += monto * p / total

        llave_horas = 'nomina' if por_unidad else 'horas_normales'
        llave_default = {
            'horas': llave_horas, 'nomina': 'nomina',
            'partes_iguales': 'partes_iguales'}
        # 1. Gasto con centro. Fijo y nómina vienen suavizados; la energía,
        #    del mes real. Lo que trae centro directo va directo; lo que trae
        #    centro indirecto se junta para repartir; lo que no trae centro se
        #    reparte entre los directos (nómina por sueldos, el resto por
        #    horas normales).
        #    1.19.0: el fijo del mes real se reparte igual (destino
        #    «fijo_mes») para la variación de gasto.
        pools_indirectos = {}
        fuentes = [('fijo', 'fijo', fijo), ('nomina', 'fijo', fijo),
                   ('energia', 'variable', real),
                   ('fijo', 'fijo_mes', real), ('nomina', 'fijo_mes', real)]
        for bucket, destino, origen in fuentes:
            for (b, cid), monto in origen.items():
                if b != bucket:
                    continue
                cid = padre_de.get(cid, cid)
                if cid in datos:
                    datos[cid][destino] += monto
                elif cid:
                    k = (cid, 'indirecto_mes' if destino == 'fijo_mes'
                         else 'indirecto')
                    pools_indirectos[k] = pools_indirectos.get(k, 0.0) + monto
                elif bucket == 'nomina':
                    repartir(monto, 'nomina', destino)
                else:
                    repartir(monto, llave_horas, destino)
        # 1b. 1.18.0: energía repartida por metros producidos (luz, gas).
        cargo, lineas_energia = self._energia_por_metros(
            {c.id for c in directos
             if c.absorcion in ('unidad', 'estandar')})
        for cid, monto in cargo.items():
            datos[cid]['variable'] += monto
        self.energia_ids.unlink()
        self.env['qb.periodo.energia'].create(lineas_energia)
        # 2. Indirectos → directos con la llave de cada centro.
        for (cid, destino), monto in pools_indirectos.items():
            centro = Centro.browse(cid)
            repartir(monto, llave_default.get(centro.reparto_llave, llave_horas),
                     destino)

        # 3. Tarifas.
        self.tarifa_ids.unlink()
        Tarifa = self.env['qb.tarifa']
        tot_fijo = tot_var = tot_ocio = tot_vol = tot_gasto = tot_efic = 0.0
        tarifa_fija_de = {}
        for c in directos:
            d = datos[c.id]
            pool_fijo = d['fijo'] + d['indirecto']
            pool_fijo_mes = d['fijo_mes'] + d['indirecto_mes']
            hn = d['horas_normales']
            hr = d['horas_reales']
            # El gasto fijo es de todas sus máquinas: con calendario, la
            # capacidad normal suma la de sus dependientes (la capturada ya
            # es la del grupo).
            deps = [h for cid, h in horas_dep.items()
                    if padre_de[cid] == c.id and c.id not in por_unidad]
            if d['horas_fuente'] == 'calendario':
                hn += sum(h[0] for h in deps)
            elif d['horas_fuente'] == 'promedio' and deps and hr:
                # 1.23.1: con capacidad normal por promedio de producción
                # (horas estándar), la capacidad de los dependientes no es
                # la de su calendario: se toma lo que trabajaron, en la
                # misma proporción normal/real del centro. Sin esto sus
                # horas absorbían la tarifa completa encima del gasto ya
                # repartido entre las horas del centro (cobro doble).
                hn += sum(h[2] for h in deps) * hn / hr
            # Lo que trabajan sus centros dependientes absorbe la misma tarifa
            # fija: cuenta para la capacidad superada y no es ociosidad.
            hr_abs = hr + sum(h[2] for h in deps)
            superada = bool(hn) and hr_abs > hn
            if superada and d['horas_fuente'] != 'promedio':
                # Calendario o capturada: una capacidad teórica rebasada
                # está desactualizada; se usa la real. 1.19.0: con capacidad
                # normal por promedio de producción no: un mes bueno absorbe
                # de más (variación de volumen favorable) y la tarifa no
                # baja por un mes.
                hn = hr_abs
            tarifa_fija = pool_fijo / hn if hn else 0.0
            tarifa_var = d['variable'] / hr if hr else 0.0
            tarifa_fija_de[c.id] = tarifa_fija
            absorbido = tarifa_fija * hr_abs
            var_volumen = pool_fijo - absorbido if hn else 0.0
            var_gasto = pool_fijo_mes - pool_fijo
            ociosidad = max(var_volumen, 0.0)
            # 1.20.0: con horas estándar, el tiempo capturado en las órdenes
            # de trabajo no cambia el costo del producto: se compara contra
            # el estándar y la diferencia es la variación de eficiencia.
            capt = n_ot = n_teo = 0
            var_efic = 0.0
            if c.absorcion == 'estandar':
                capt, n_ot, n_teo = c.horas_capturadas(
                    self.date_from, self.date_to)
                if capt and hr:
                    var_efic = (capt - hr) * (tarifa_fija + tarifa_var)
            tot_efic += var_efic
            Tarifa.create({
                'horas_capturadas': capt, 'ot_terminadas': n_ot,
                'ot_teoricas': n_teo, 'variacion_eficiencia': var_efic,
                'periodo_id': self.id, 'centro_id': c.id,
                'pool_fijo': pool_fijo, 'pool_variable': d['variable'],
                'nomina_llave': d['nomina'],
                'horas_normales': hn, 'horas_fuente': d['horas_fuente'],
                'horas_reales': hr,
                'horas_reales_fuente': d['horas_reales_fuente'],
                'tarifa_fija': tarifa_fija, 'tarifa_variable': tarifa_var,
                'ociosidad': ociosidad, 'capacidad_superada': superada,
                'pool_fijo_mes': pool_fijo_mes, 'absorbido': absorbido,
                'variacion_volumen': var_volumen,
                'variacion_gasto': var_gasto,
            })
            tot_fijo += pool_fijo
            tot_var += d['variable']
            tot_ocio += ociosidad
            tot_vol += var_volumen
            tot_gasto += var_gasto
        for c in dependientes:
            hn, hn_fuente, hr, hr_fuente = horas_dep[c.id]
            Tarifa.create({
                'periodo_id': self.id, 'centro_id': c.id,
                'pool_fijo': 0.0, 'pool_variable': 0.0, 'nomina_llave': 0.0,
                'horas_normales': hn, 'horas_fuente': hn_fuente,
                'horas_reales': hr, 'horas_reales_fuente': hr_fuente,
                'tarifa_fija': (0.0 if padre_de[c.id] in por_unidad
                                else tarifa_fija_de.get(padre_de[c.id], 0.0)),
                'tarifa_variable': 0.0, 'ociosidad': 0.0,
                'capacidad_superada': False,
            })

        # 4. Operación como % de ventas (con base «costo», la tasa se fija al
        #    calcular los costos: necesita el costo de lo vendido).
        suav = self._suavizado(self._meses_operacion())
        ventas = sum(v for (b, _c), v in suav.items() if b == 'ventas')
        operacion = sum(v for (b, _c), v in suav.items() if b == 'operacion')
        op_ventas = operacion / ventas if ventas else 0.0
        vals_op = {'op_pct_ventas': op_ventas}
        if self.op_base == 'precio':
            vals_op.update(op_pct=op_ventas, op_meses=0, operacion_ventana=0.0,
                           costo_vendido_ventana=0.0)
        d0x = fin - relativedelta(months=max(
            self.suavizado_fijo_meses or 1, self._meses_operacion()))
        fuera = self.env['qb.mes.excluido'].search(
            [('company_id', '=', self.company_id.id),
             ('period', '>=', d0x), ('period', '<', fin)], order='period')
        self.write(dict(
            vals_op,
            meses_excluidos='; '.join(
                '%s: %s' % (m.period.strftime('%Y-%m'), m.motivo)
                for m in fuera) or False,
            calculado_el=fields.Datetime.now(),
            ventas_month=ventas, operacion_month=operacion))
        self.write({
            'pool_fijo_total': tot_fijo, 'pool_variable_total': tot_var,
            'ociosidad_total': tot_ocio,
            'variacion_volumen_total': tot_vol,
            'variacion_gasto_total': tot_gasto,
            'variacion_eficiencia_total': tot_efic,
            'ventana_hasta': fin - relativedelta(days=1),
            'sin_clasificar': self._gasto_sin_clasificar(
                self.date_from, self.date_to),
        })
        self.bloqueos = '\n'.join(self._bloqueos_cierre()) or False
        return True

    def action_calcular_costos(self):
        """Costo por producto del período con las tarifas ya calculadas.
        Recalcula antes horas, MP, rendimiento y peso para que el costo
        lea datos del día."""
        for rec in self:
            if rec.state == 'cerrado':
                raise UserError(
                    'El período %s está cerrado. Reábralo con motivo para '
                    'recalcularlo.' % rec.period)
            if not rec.calculado_el:
                rec._calcular()
            rec._calcular_costos()
        return True

    def action_calcular_capa(self):
        """1.11.0: capa de absorción del período con los costos ya
        calculados. No crea asientos: el saldo lo registra Contabilidad. Se
        puede recalcular con el período cerrado, porque no cambia tarifas ni
        costos."""
        for rec in self:
            if not rec.costos_calculado_el:
                raise UserError(
                    'Calcule primero los costos del período %s.' % rec.period)
            filas = self.env['qb.capa.absorcion'].calcular_periodo(rec)
            medidas = filas.filtered(
                lambda f: f.estado in ('falta', 'cubierto'))
            rec.write({
                'capa_calculada_el': fields.Datetime.now(),
                'capa_valor_odoo': sum(filas.mapped('valor_odoo')),
                'capa_valor_completo': sum(medidas.mapped('valor_completo')),
                'capa_total': sum(self.env['qb.capa.absorcion.categoria'].search(
                    [('periodo_id', '=', rec.id)]).mapped('capitalizable')),
                'capa_sin_costo_valor': sum(
                    (filas - medidas).mapped('valor_odoo')),
            })
        return True

    def action_ver_capa(self):
        self.ensure_one()
        action = self.env['ir.actions.act_window']._for_xml_id(
            'qb_costeo.action_qb_capa_absorcion')
        action['domain'] = [('periodo_id', '=', self.id)]
        action['context'] = {'search_default_group_categ': 1}
        return action

    def action_ver_capa_categoria(self):
        self.ensure_one()
        action = self.env['ir.actions.act_window']._for_xml_id(
            'qb_costeo.action_qb_capa_absorcion_categoria')
        action['domain'] = [('periodo_id', '=', self.id)]
        return action

    def _meses_operacion(self):
        P = self.env['qb.parametro']
        meses_op = int(P.get_float('suavizado_operacion_meses', 12)) or 1
        if P.get_float('suavizado_operacion_anio', 1.0):
            # 1.13.0: solo los meses del año del período (el cierre del año
            # anterior no pesa sobre los márgenes de este).
            meses_op = min(meses_op, self.period.month)
        return meses_op

    def _fijar_operacion_costo(self, vendido_este):
        """1.19.0, base «costo»: op_pct = administración y ventas ÷ costo
        vendible de lo vendido, en los meses de la ventana que tienen costo.
        `vendido_este` es el de este período (recién calculado); los demás
        meses se leen de sus costos guardados (costo total − operación). El
        mes de este período entra solo si ya terminó."""
        self.ensure_one()
        fin = self._fin_ventana()
        d0 = fin - relativedelta(months=self._meses_operacion())
        otros = self.search([('company_id', '=', self.company_id.id),
                             ('period', '>=', d0), ('period', '<', fin),
                             ('period', 'not in', list(self._meses_excluidos())),
                             ('id', '!=', self.id)])
        vendido = {}
        if otros:
            self.env.flush_all()
            self.env.cr.execute("""
                SELECT periodo_id, SUM(costo_total_periodo - op_total)
                FROM qb_costo_unitario
                WHERE periodo_id IN %s AND precio_prom > 0
                GROUP BY periodo_id
            """, (tuple(otros.ids),))
            vendido = {pid: v or 0.0 for pid, v in self.env.cr.fetchall()}
        meses = [p for p in otros if vendido.get(p.id)]
        den = sum(vendido[p.id] for p in meses)
        if self.date_from < fin and vendido_este:
            meses.append(self)
            den += vendido_este
        num = 0.0
        for p in meses:
            gasto = self._gasto_por_clase(p.date_from, p.date_to)
            num += sum(v for (b, _c), v in gasto.items() if b == 'operacion')
        self.write({
            'op_pct': num / den if den else 0.0,
            'op_meses': len(meses), 'operacion_ventana': num,
            'costo_vendido_ventana': den,
        })

    def _calcular_costos(self, refrescar=True):
        self.ensure_one()
        env = self.with_company(self.company_id).env
        if refrescar:
            env['qb.producto.horas'].recalcular()
            env['qb.producto.rendimiento'].recalcular(hasta=self.date_to)
            env['qb.producto.kg'].recalcular()
        filas = env['qb.costo.unitario'].calcular_periodo(self)
        vendidas = filas.filtered(lambda f: f.qty_vendida > 0 and f.precio_prom)
        ventas = sum(vendidas.mapped('ventas_total'))
        costo = sum(vendidas.mapped('costo_total_periodo'))
        alta = sum(vendidas.filtered(lambda f: f.calidad == 'alta')
                   .mapped('ventas_total'))
        self.write({
            'costos_calculado_el': fields.Datetime.now(),
            'costos_ventas': ventas, 'costos_total': costo,
            'costos_margen_neto': ventas - costo,
            'costos_margen_neto_pct': 100 * (ventas - costo) / ventas if ventas else 0.0,
            'costos_calidad_pct': 100 * alta / ventas if ventas else 0.0,
            'costos_n': len(filas),
        })
        self.bloqueos = '\n'.join(self._bloqueos_cierre()) or False
        return filas

    # ------------------------------------------------------------------
    # Compuerta de cierre
    # ------------------------------------------------------------------
    def _bloqueos_cierre(self):
        """Lista de razones por las que el período NO puede cerrar. Vacía =
        cierra. Otros módulos agregan las suyas con super()."""
        self.ensure_one()
        P = self.env['qb.parametro']
        out = []
        if not self.calculado_el:
            out.append('No se ha calculado.')
            return out
        if not self.costos_calculado_el:
            out.append('No se ha calculado el costo por producto.')
        elif self.op_base == 'costo' and not self.costo_vendido_ventana:
            out.append('La operación va sobre el costo y no hay costo de lo '
                       'vendido en la ventana: calcule los costos de los '
                       'meses anteriores.')
        for t in self.tarifa_ids:
            if t.centro_id.tarifa_de_id:
                continue    # 1.8.0: sin gasto propio; cobra la tarifa fija del otro
            if not t.horas_normales:
                out.append('El centro %s no tiene horas normales (sin '
                           'calendario ni capacidad capturada).'
                           % t.centro_id.code)
            if t.horas_reales_fuente == 'ninguna':
                out.append('El centro %s no tiene horas reales ni estándar '
                           'en el mes.' % t.centro_id.code)
        for e in self.energia_ids.filtered(
                lambda e: e.gasto_ventana and not e.metros_ventana):
            out.append('La cuenta %s se reparte por metros o kilos y sus '
                       'centros no produjeron en la ventana (o sus artículos '
                       'no tienen peso): su gasto no se carga.'
                       % e.account_id.code)
            break
        for e in self.energia_ids.filtered('excluido'):
            out.append('El centro %s está en el reparto por metros o kilos '
                       'de la cuenta %s pero no es directo con producción '
                       'propia: no carga energía.' % (e.centro_id.code,
                                              e.account_id.code))
        mal = self.env['qb.cuenta.clase'].cuentas_mal_repartidas(
            self.company_id)
        if mal:
            out.append('Cuentas cuyo reparto no suma 100 %%: %s'
                       % ', '.join(mal.mapped('code')[:10]))
        tol = P.get_float('sin_clasificar_tolerancia', 1000.0)
        if abs(self.sin_clasificar) > tol:
            out.append('Hay $%s de gasto en cuentas sin clasificar.'
                       % '{:,.0f}'.format(self.sin_clasificar))
        top = self._productos_top()
        if top:
            abiertas = self.env['qb.producto.validacion'].search([
                ('product_id', 'in', top.ids), ('estado', '=', 'abierta')])
            if abiertas:
                codes = sorted({v.product_id.default_code or v.product_id.name
                                for v in abiertas})
                out.append('Validaciones abiertas en productos principales: '
                           + ', '.join(codes[:10])
                           + (' …' if len(codes) > 10 else ''))
        return out

    def conciliacion_mano_de_obra(self):
        """1.7.0: lo que Odoo capitalizó de fabricación en el mes contra lo
        que costaría a la tarifa del período, por centro directo.

        Odoo capitaliza en cada orden de fabricación Σ duración real de sus
        órdenes de trabajo × costo por hora (el de la orden de trabajo al
        terminarla o, si no lo guardó, el del centro de trabajo): es la
        tarifa publicada. Cada orden de trabajo se cuenta una sola vez
        aunque su máquina esté en dos centros de costo; la orden en kg y la
        de clasificación en metros tienen órdenes de trabajo distintas
        (tintorería, rama e inspección en la de kg; clasificación en la de
        metros), así que la mano de obra de la tela no se suma dos veces: la
        de metros recibe la de kg dentro del costo del componente.

        {centro_code: {'horas', 'capitalizado', 'costs_hour_prom',
        'tarifa', 'a_tarifa', 'diferencia'}}. Una diferencia distinta de 0
        en un período cerrado y publicado dice que alguien cambió el costo
        por hora a mano o que la orden se cerró con la tarifa anterior."""
        self.ensure_one()
        tarifas = {t.centro_id.id: t.tarifa for t in self.tarifa_ids}
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT DISTINCT ON (wo.id) wo.id, c.id, c.code, wo.duration / 60.0,
                   COALESCE(NULLIF(wo.costs_hour, 0), wc.costs_hour, 0)
            FROM mrp_workorder wo
            JOIN mrp_workcenter wc ON wc.id = wo.workcenter_id
            JOIN qb_costeo_centro_workcenter_rel rel ON rel.workcenter_id = wo.workcenter_id
            JOIN qb_centro c ON c.id = rel.centro_id
            WHERE wo.state = 'done' AND c.nature = 'directo' AND c.company_id = %s
              AND c.absorcion != 'unidad'
              AND wo.date_finished >= %s AND wo.date_finished < %s
            ORDER BY wo.id, c.id
        """, (self.company_id.id, self.date_from, self.date_to))
        out = {}
        for _wo, cid, code, horas, costo_h in self.env.cr.fetchall():
            d = out.setdefault(code, {'horas': 0.0, 'capitalizado': 0.0,
                                      'tarifa': tarifas.get(cid, 0.0)})
            d['horas'] += horas or 0.0
            d['capitalizado'] += (horas or 0.0) * (costo_h or 0.0)
        for d in out.values():
            d['a_tarifa'] = d['horas'] * d['tarifa']
            d['diferencia'] = d['capitalizado'] - d['a_tarifa']
            d['costs_hour_prom'] = d['capitalizado'] / d['horas'] if d['horas'] else 0.0
        return out

    def _productos_top(self):
        """Los N productos de mayor venta del mes (parámetro
        `top_productos`), desde el mayor."""
        self.ensure_one()
        n = int(self.env['qb.parametro'].get_float('top_productos', 20))
        self.env.flush_all()
        self.env.cr.execute("""
            SELECT aml.product_id
            FROM account_move_line aml
            JOIN account_account aa ON aa.id = aml.account_id
            WHERE aml.parent_state = 'posted' AND aml.company_id = %s
              AND aml.date >= %s AND aml.date < %s
              AND aa.account_type = 'income' AND aml.product_id IS NOT NULL
            GROUP BY aml.product_id
            ORDER BY SUM(-aml.balance) DESC
            LIMIT %s
        """, (self.company_id.id, self.date_from, self.date_to, n))
        return self.env['product.product'].browse(
            [r[0] for r in self.env.cr.fetchall()])

    def action_cerrar(self):
        for rec in self:
            if rec.state == 'cerrado':
                continue
            bloqueos = rec._bloqueos_cierre()
            rec.bloqueos = '\n'.join(bloqueos) or False
            if bloqueos:
                raise UserError(
                    'El período %s no puede cerrar:\n- %s'
                    % (rec.period, '\n- '.join(bloqueos)))
            rec.write({'state': 'cerrado', 'cerrado_el': fields.Datetime.now(),
                       'cerrado_por': self.env.user.id})
            rec.message_post(body='Período cerrado: tarifas congeladas.')
            rec._publicar_tarifas()
        return True

    def action_reabrir(self):
        for rec in self:
            if rec.state != 'cerrado':
                continue
            if not (rec.motivo_reapertura or '').strip():
                raise UserError(
                    'Escriba el motivo antes de reabrir %s: reabrir cambia '
                    'tarifas que Odoo ya usó.' % rec.period)
            rec.write({'state': 'borrador',
                       'reaperturas': rec.reaperturas + 1})
            rec.message_post(body='Período reabierto (%d). Motivo: %s'
                             % (rec.reaperturas, rec.motivo_reapertura))
        return True

    # ------------------------------------------------------------------
    # Publicación a Odoo
    # ------------------------------------------------------------------
    def _publicar_tarifas(self):
        self.ensure_one()
        lineas = []
        for t in self.tarifa_ids.filtered(
                lambda t: t.centro_id.publica_tarifa
                and t.centro_id.absorcion != 'unidad'):
            for wc in t.centro_id.workcenter_ids:
                antes = wc.costs_hour
                wc.costs_hour = round(t.tarifa, 2)
                lineas.append('%s: $%.2f → $%.2f/h'
                              % (wc.name, antes, wc.costs_hour))
            t.publicada = True
        if lineas:
            self.message_post(body=Markup('Tarifas publicadas a Odoo:<br/>')
                              + Markup('<br/>').join(lineas))
        return lineas

    def action_publicar_tarifas(self):
        self.ensure_one()
        if self.state != 'cerrado':
            raise UserError('Solo se publican las tarifas de un período '
                            'cerrado: Odoo costea con ellas.')
        self._publicar_tarifas()
        return True

    # ------------------------------------------------------------------
    @api.model
    def para_cotizar(self, company=None):
        """El período con el que se cotiza: el último cerrado."""
        company = company or self.env.company
        return self.search([('company_id', '=', company.id),
                            ('state', '=', 'cerrado')],
                           order='period desc', limit=1)

    @api.model
    def cron_calcular_mes_en_curso(self):
        """Diario: recalcula el mes anterior si sigue en borrador y el mes
        en curso (solo informa; se cotiza con el último cerrado)."""
        hoy = fields.Date.today()
        for company in self.env['qb.centro'].companias_con_costeo():
            for meses in (1, 0):
                p = date(hoy.year, hoy.month, 1) - relativedelta(months=meses)
                rec = self.search([('period', '=', p),
                                   ('company_id', '=', company.id)], limit=1)
                if not rec:
                    rec = self.create({'period': p, 'company_id': company.id})
                if rec.state == 'borrador':
                    rec = rec.with_company(company)
                    rec._calcular()
                    rec._calcular_costos(refrescar=(meses == 1))


class QbTarifa(models.Model):
    _name = 'qb.tarifa'
    _description = 'Tarifa por centro y período'
    _order = 'periodo_id desc, centro_id'
    _rec_name = 'centro_id'

    periodo_id = fields.Many2one('qb.periodo', required=True,
                                 ondelete='cascade', index=True)
    period = fields.Date(related='periodo_id.period', store=True)
    state = fields.Selection(related='periodo_id.state', store=True)
    centro_id = fields.Many2one('qb.centro', required=True)
    pool_fijo = fields.Float(
        digits=(16, 2),
        help='Gasto fijo del centro por mes, suavizado: lo suyo del mayor, '
             'más su parte de la nómina de fábrica y de los indirectos.')
    pool_variable = fields.Float(
        digits=(16, 2), help='Energía y consumibles del centro, mes real.')
    nomina_llave = fields.Float(
        digits=(16, 2), string='Nómina (llave)',
        help='Σ sueldo mensual de sus departamentos; solo llave de reparto.')
    horas_normales = fields.Float(digits=(16, 2))
    horas_fuente = fields.Selection([
        ('calendario', 'Calendario de Odoo × eficiencia'),
        ('capturada', 'Capturada en el centro'),
        ('promedio', 'Promedio mensual de producción (unidades)')],
        readonly=True)
    horas_reales = fields.Float(digits=(16, 2))
    horas_reales_fuente = fields.Selection([
        ('workorder', 'Órdenes de trabajo'),
        ('operacion', 'Estándar de la receta × producido'),
        ('mixta', 'Órdenes de trabajo + estándar de las órdenes sin ellas'),
        ('producto', 'Horas del producto × producido'),
        ('unidad', 'Unidades producidas en el mes'),
        ('estandar_producido', 'Horas estándar de lo producido en el mes'),
        ('estimada', 'Producción × horas por unidad medidas después'),
        ('ninguna', 'Sin datos')], readonly=True)
    utilizacion_pct = fields.Float(compute='_compute_utilizacion',
                                   digits=(6, 1))
    tarifa_fija = fields.Float(digits=(16, 4), string='Tarifa fija $/h')
    tarifa_variable = fields.Float(digits=(16, 4),
                                   string='Tarifa variable $/h')
    tarifa = fields.Float(compute='_compute_tarifa', store=True,
                          digits=(16, 4), string='Tarifa $/h')
    ociosidad = fields.Float(
        digits=(16, 2),
        help='Pool fijo − tarifa fija × horas reales: lo que la capacidad '
             'parada costó este mes.')
    capacidad_superada = fields.Boolean(
        help='Horas reales arriba de las normales: la capacidad normal está '
             'desactualizada. Se usó la real como denominador (IAS 2).')
    publicada = fields.Boolean(readonly=True)
    pool_fijo_mes = fields.Float(
        string='Gasto fijo real del mes', digits=(16, 2),
        help='1.19.0: el gasto fijo del centro en el mes, sin promediar, con '
             'los mismos repartos de nómina e indirectos.')
    absorbido = fields.Float(
        string='Absorbido', digits=(16, 2),
        help='1.19.0: tarifa fija × horas (o unidades) reales del mes: lo que '
             'el producto se llevó del gasto fijo.')
    variacion_volumen = fields.Float(
        string='Variación de volumen', digits=(16, 2),
        help='1.19.0: gasto fijo promedio − absorbido. Positiva: capacidad '
             'ociosa; negativa: produjo arriba de lo normal.')
    variacion_gasto = fields.Float(
        string='Variación de gasto', digits=(16, 2),
        help='1.19.0: gasto fijo real del mes − gasto fijo promedio.')

    horas_capturadas = fields.Float(
        string='Horas capturadas', digits=(16, 2),
        help='1.20.0: centros por horas estándar: el tiempo de las órdenes '
             'de trabajo terminadas en sus máquinas en el mes. No entra al '
             'costo del producto; se compara contra las horas estándar.')
    ot_terminadas = fields.Integer(
        string='Órdenes de trabajo',
        help='1.20.0: órdenes de trabajo terminadas en el mes en las '
             'máquinas del centro.')
    ot_teoricas = fields.Integer(
        string='Cerradas con tiempo teórico',
        help='1.20.0: órdenes de trabajo cuya duración es igual a la '
             'esperada: se cerraron sin tiempo medido. Mientras sean la '
             'mayoría, la eficiencia del centro no dice nada.')
    eficiencia_pct = fields.Float(
        string='Eficiencia %', compute='_compute_eficiencia', digits=(6, 1),
        help='1.20.0: horas estándar de lo producido ÷ horas capturadas. '
             'Arriba de 100: produjo más rápido que el estándar.')
    variacion_eficiencia = fields.Float(
        string='Variación de eficiencia', digits=(16, 2),
        help='1.20.0: (horas capturadas − horas estándar) × tarifa. '
             'Positiva: las máquinas tardaron más que el estándar y ese '
             'tiempo costó esto. Es informativa: el producto carga el '
             'estándar.')

    @api.depends('horas_capturadas', 'horas_reales')
    def _compute_eficiencia(self):
        for rec in self:
            rec.eficiencia_pct = (100.0 * rec.horas_reales
                                  / rec.horas_capturadas
                                  if rec.horas_capturadas else 0.0)

    @api.depends('tarifa_fija', 'tarifa_variable')
    def _compute_tarifa(self):
        for rec in self:
            rec.tarifa = rec.tarifa_fija + rec.tarifa_variable

    @api.depends('horas_normales', 'horas_reales')
    def _compute_utilizacion(self):
        for rec in self:
            rec.utilizacion_pct = (100.0 * rec.horas_reales
                                   / rec.horas_normales
                                   if rec.horas_normales else 0.0)


class QbPeriodoEnergia(models.Model):
    """1.18.0: la fuente de la energía por metro, una fila por cuenta y
    centro: de qué gasto y de qué metros sale el $/m que carga el centro."""
    _name = 'qb.periodo.energia'
    _description = 'Energía por metro del período'
    _order = 'periodo_id desc, account_id, centro_id'
    _rec_name = 'account_id'

    periodo_id = fields.Many2one('qb.periodo', required=True,
                                 ondelete='cascade', index=True)
    period = fields.Date(related='periodo_id.period', store=True)
    company_id = fields.Many2one(related='periodo_id.company_id', store=True)
    account_id = fields.Many2one('account.account', string='Cuenta',
                                 required=True)
    centro_id = fields.Many2one('qb.centro', string='Centro', required=True)
    base = fields.Selection(
        [('metros', 'Metros'), ('kg', 'Kilos')], string='Se reparte por',
        default='metros', required=True,
        help='1.23.0: con «Kilos», las columnas de metros son kilos de tela '
             'y el factor es $/kg; no entra a la tarifa del centro: cada '
             'producto lo paga por sus kilos.')
    meses = fields.Integer(string='Meses del $/m')
    fecha_desde = fields.Date(string='Desde',
                              help='Primer día de la ventana del $/m.')
    fecha_hasta = fields.Date(
        string='Hasta (exclusivo)',
        help='1.19.0: fin de la ventana del $/m: el fin del período o, si '
             'el mes no ha terminado, su primer día.')
    gasto_mes = fields.Float(
        string='Gasto del mes', digits=(16, 2), aggregator='max',
        help='Saldo de la cuenta en el mes del período (referencia).')
    gasto_ventana = fields.Float(
        string='Gasto de la ventana', digits=(16, 2), aggregator='max',
        help='Saldo de la cuenta en los meses de la ventana.')
    metros_ventana = fields.Float(
        string='Producción de la ventana (m o kg)', digits=(16, 0), aggregator='max',
        help='Metros producidos en la ventana por todos los centros de la '
             'cuenta (los tipos de operación de cada centro).')
    factor = fields.Float(
        string='$ por m o por kg', digits=(16, 4), aggregator='avg',
        help='Gasto de la ventana ÷ metros de la ventana.')
    metros_centro_ventana = fields.Float(
        string='Producción del centro (ventana)', digits=(16, 0))
    metros_mes = fields.Float(string='Producción del centro (mes)',
                              digits=(16, 0))
    cargado = fields.Float(
        string='Cargado al centro', digits=(16, 2),
        help='$/m × metros del centro en el mes: entra al pool variable.')
    excluido = fields.Boolean(
        help='El centro no es directo por unidad producida (o cobra la '
             'tarifa de otro): no carga esta energía.')

    def action_ver_apuntes(self):
        """Los apuntes contables de la cuenta en la ventana."""
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window',
            'name': '%s · %s' % (self.account_id.display_name, self.period),
            'res_model': 'account.move.line',
            'view_mode': 'list,form',
            'domain': [('account_id', '=', self.account_id.id),
                       ('company_id', '=', self.company_id.id),
                       ('parent_state', '=', 'posted'),
                       ('date', '>=', self.fecha_desde),
                       ('date', '<', self.fecha_hasta or self.periodo_id.date_to)],
        }

    def action_ver_produccion(self):
        """Las órdenes de fabricación cuyos metros cuentan en la ventana."""
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window',
            'name': 'Producción de %s' % self.centro_id.name,
            'res_model': 'mrp.production',
            'view_mode': 'list,form',
            'domain': [('state', '=', 'done'),
                       ('company_id', '=', self.company_id.id),
                       ('picking_type_id', 'in',
                        self.centro_id.unidad_tipo_ids.ids),
                       ('date_finished', '>=', self.fecha_desde),
                       ('date_finished', '<', self.fecha_hasta or self.periodo_id.date_to)],
        }
