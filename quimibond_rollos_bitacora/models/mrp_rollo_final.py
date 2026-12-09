# -*- coding: utf-8 -*-
"""Rollo final: lo que sale de la revisadora (diseño 2026-11-03, Dirección General, §4.1).

Inspección es la única estación (D8): corta o junta rollos de Rama del mismo baño (D3, D6), pesa cada rollo final con
la tara de Inspección, le pone metros, calidad y defectos, le asigna su lote (``M<orden en metros>-NNNN``, D4) e
imprime la etiqueta final. No mueve inventario: los rollos finales quedan «inspeccionados» y se registran en la orden
en metros cuando el supervisor cierra la orden en kg con el botón nativo (D7, D9; ``mrp_production_inspeccion``).
"""
import re

from odoo import api, fields, models, _
from odoo.exceptions import UserError

from .mrp_rollo_bitacora import (
    CALIDAD_CORTA, CALIDADES_EN_METROS, CLASIFICACIONES, COLORES, LIBRAS_POR_KG, PARAM_INSPECCION_IMPRIME, SUFIJO_CODIGO,
    YARDAS_POR_METRO)

# Calidad → (parámetro de la ubicación, nombre por defecto, unidad en que sale). 3.15.0 (José, 2026-11-08; diseño §2, §8
# paso 13 y §16): PQ, FE y Segunda son la tela en metros (14, 15 y 16); solo el desperdicio es subproducto en kg (17).
# Sustituye a D5 del spec 2026-11-03 («segundas y desperdicio en kg»).
DESTINO_CALIDAD = {
    'PQ': ('quimibond_rollos_bitacora.ubicacion_pq', '14 PRODUCTO TERMINADO PQ', 'm'),
    'FE': ('quimibond_rollos_bitacora.ubicacion_fe', '15 PRODUCTO TERMINADO FE', 'm'),
    'SEGUNDA': ('quimibond_rollos_bitacora.ubicacion_segunda', '16 PRODUCTO TERMINADO SEGUNDAS', 'm'),
    'DESP': ('quimibond_rollos_bitacora.ubicacion_desperdicio', '17 PRODUCTO TERMINADO DESPERDICIO', 'kg'),
}
# Saldos en kg: los mismos parámetros que usan las fichas para ponerlos de subproducto en la lista en metros.
SALDO_CALIDAD = {
    'SEGUNDA': ('quimibond_ficha_tecnica_tela.saldo_segunda', 'SALDO DE TELA TEJIDO'),
    'DESP': ('quimibond_ficha_tecnica_tela.saldo_desperdicio', 'SALDO TEJIDO D'),
}
# 3.28.0 (junta del piloto, 2026-11-26): el rollo de tramos clasificado como Desperdicio se registra con el código
# DESPERDICIO TEJIDO (el mismo subproducto que pesa Rama). Si no existe, se usa el saldo de las fichas.
# 3.30.0 (junta del piloto, 2026-11-26): todos los rollos clasificados entran a «Toluca/Stock/Liberación» con su clasificación
# y sus defectos; Almacén los traspasa a mano a 14, 15, 16, 17 o 31. Con el interruptor en 0 se conserva el flujo anterior
# (cada rollo a la ubicación de su calidad).
PARAM_INGRESO_LIBERACION = 'quimibond_rollos_bitacora.ingreso_liberacion'
PARAM_UBICACION_LIBERACION = 'quimibond_rollos_bitacora.ubicacion_liberacion'
UBICACION_LIBERACION = 'Liberación'
PARAM_PRODUCTO_DESPERDICIO = 'quimibond_rollos_bitacora.producto_desperdicio'
PRODUCTO_DESPERDICIO = 'DESPERDICIO TEJIDO'
PARAM_ALERTA_MERMA_PCT = 'quimibond_rollos_bitacora.alerta_merma_inspeccion_pct'
# 3.3.5: la primera y la FE de una orden de desarrollo van al almacén de desarrollos (los saldos siguen a 16 y 17).
DESTINO_DESARROLLO = ('quimibond_rollos_bitacora.ubicacion_desarrollo', '31 DESARROLLOS TOLUCA')


class MrpRolloFinal(models.Model):
    _name = 'mrp.rollo.final'
    _description = 'Rollo final (Inspección)'
    _order = 'production_id desc, secuencia'
    _rec_name = 'name'

    name = fields.Char('Rollo final (lote)', required=True, readonly=True, index=True, copy=False)
    secuencia = fields.Integer('No. de rollo', required=True, readonly=True)
    production_id = fields.Many2one('mrp.production', 'Orden (kg)', required=True, readonly=True, index=True,
                                    ondelete='cascade', help='El baño: solo se juntan rollos de la misma orden en kg.')
    production_m_id = fields.Many2one('mrp.production', 'Orden (m)', readonly=True, index=True,
                                      help='La orden en metros que abastece la orden en kg (MTO); da el nombre del lote '
                                           'y registra el rollo al cerrar el baño. Vacía en un baño para venta en kg '
                                           '(3.2.0): el rollo queda como el acabado en kg, con lote K<orden en kg>.')
    production_saldo_id = fields.Many2one('mrp.production', 'Orden de saldos', readonly=True, index=True,
                                          help='3.2.0: baño sin primera ni FE; sus saldos salen de esta orden.')
    bitacora_ids = fields.Many2many('mrp.rollo.bitacora', 'mrp_rollo_final_bitacora_rel', 'final_id', 'bitacora_id',
                                    'Rollos de Rama', readonly=True)
    company_id = fields.Many2one(related='production_id.company_id', store=True)
    # 3.22.0: rollo de FE o Segunda que junta los tramos quitados a otros rollos (sin rollos de Rama propios).
    tramo_ids = fields.One2many('mrp.rollo.tramo', 'rollo_final_id', 'Tramos juntados', readonly=True)
    es_tramos = fields.Boolean('Rollo de tramos', readonly=True, copy=False, index=True,
                               help='Se formó juntando los tramos quitados a varios rollos con defectos.')

    kg_bruto = fields.Float('Peso bruto (kg)', digits=(12, 4), readonly=True)
    tara = fields.Float('Tara de Inspección (kg)', digits=(12, 4), readonly=True)
    kg_neto = fields.Float('Kg netos', digits=(12, 4), readonly=True)
    captura_manual = fields.Boolean('Captura manual', readonly=True)
    motivo_manual = fields.Char('Motivo de captura manual', readonly=True)
    metros = fields.Float('Metros', digits=(12, 2), readonly=True)
    no_empalmes = fields.Integer('No. de empalmes', readonly=True)
    clasificacion = fields.Selection(CLASIFICACIONES, 'Calidad (Inspección, preliminar)', required=True, readonly=True,
                                     help='La calidad con la que Inspección clasifica el rollo. La definitiva la confirma o '
                                          'la cambia Clasificación final en Empaque (3.10.0).')
    defecto_ids = fields.Many2many('calidad.defecto.tela', 'mrp_rollo_final_defecto_rel', 'final_id', 'defecto_id',
                                   'Defectos', readonly=True)
    siglas_defectos = fields.Char('Siglas de defectos', compute='_compute_siglas_defectos')
    workcenter_id = fields.Many2one('mrp.workcenter', 'Revisadora', readonly=True)
    operador = fields.Char('Operador de Inspección', readonly=True)
    siglas_operador = fields.Char('Siglas del operador', readonly=True)
    fecha = fields.Datetime('Inspeccionado el', readonly=True)
    zpl_etiqueta = fields.Text('ZPL etiqueta final', readonly=True, copy=False)
    zpl_etiqueta_preliminar = fields.Text('ZPL etiqueta preliminar', readonly=True, copy=False)

    estado = fields.Selection([('inspeccionado', 'Inspeccionado, sin registrar'),
                               ('clasificado', 'Clasificado en Empaque'), ('registrado', 'Registrado')],
                              'Estado', default='inspeccionado', required=True, readonly=True)
    product_id = fields.Many2one('product.product', 'Producto registrado', readonly=True,
                                 help='La tela (PQ, FE y Segunda, en metros) o el saldo (Desperdicio, en kg).')
    lot_id = fields.Many2one('stock.lot', 'Lote registrado', readonly=True, copy=False)
    lot_kg_id = fields.Many2one(
        'stock.lot', 'Lote en kg (Ubic. 10)', readonly=True, copy=False,
        help='3.18.0: lote del acabado en kg con que este rollo entró a la Ubic. 10 al cerrar el baño; la orden en metros '
             'consume ese lote con los kg de Inspección.')
    location_dest_id = fields.Many2one('stock.location', 'Ubicación', readonly=True)

    # 3.3.0: alerta 2 del v5.4 §9.1 (metros contra kg × rendimiento de acabado de la ficha), guardada al capturar.
    metros_teoricos = fields.Float('Metros teóricos', digits=(12, 2), readonly=True,
                                   help='Kg netos × rendimiento de tela acabada de la ficha, al capturar el rollo.')
    alerta_metros = fields.Boolean('Alerta de metros', readonly=True,
                                   help='Los metros capturados se apartan de los teóricos más que la alerta 2 de Ajustes '
                                        'de Manufactura (%).')

    # ------------------------------------------------------------------ 3.10.0: Clasificación final (Empaque)
    # Inspección clasifica de forma preliminar en la orden en kg; Empaque, ya en la orden en metros, confirma o cambia
    # la calidad según Calidad (Dirección, 2026-11-07). Estos campos los llena la estación de Empaque (A3.3); la
    # orden en metros registra con los valores «de registro»: los de Empaque si los hay, si no los de Inspección.
    clasificacion_final = fields.Selection(
        CLASIFICACIONES, 'Calidad definitiva (Empaque)', readonly=True, copy=False, index=True,
        help='La calidad que confirma o cambia Clasificación final. Vacía mientras Empaque no clasifique el rollo.')
    kg_bruto_final = fields.Float('Peso bruto en Empaque (kg)', digits=(12, 4), readonly=True, copy=False)
    tara_final = fields.Float('Tara en Empaque (kg)', digits=(12, 4), readonly=True, copy=False)
    kg_neto_final = fields.Float('Kg netos en Empaque', digits=(12, 4), readonly=True, copy=False,
                                 help='Si Empaque pesa el rollo, este peso manda; si no, el de Inspección.')
    metros_final = fields.Float('Metros definitivos (Empaque)', digits=(12, 2), readonly=True, copy=False)
    motivo_ajuste_final = fields.Char('Motivo del cambio en Empaque', readonly=True, copy=False)
    defecto_final_ids = fields.Many2many(
        'calidad.defecto.tela', 'mrp_rollo_final_defecto_final_rel', 'final_id', 'defecto_id',
        'Defectos definitivos (Empaque)', readonly=True, copy=False)
    siglas_defectos_final = fields.Char('Siglas de defectos definitivos', compute='_compute_siglas_defectos_final')
    workcenter_final_id = fields.Many2one('mrp.workcenter', 'Centro de Clasificación final', readonly=True, copy=False)
    operador_final = fields.Char('Operador de Clasificación final', readonly=True, copy=False)
    siglas_operador_final = fields.Char('Siglas del operador de Empaque', readonly=True, copy=False)
    fecha_final = fields.Datetime('Clasificado en Empaque el', readonly=True, copy=False)
    # 3.21.0 (Junta de Calidad, 2026-11-13): al liberar la orden, control de calidad registra la calidad final de cada
    # rollo PQ que revisó. Empaque la ve junto a la de Inspección y arranca con ella (puede cambiarla).
    clasificacion_lab = fields.Selection(
        CLASIFICACIONES, 'Calidad final (laboratorio)', readonly=True, copy=False,
        help='Calidad con la que control de calidad liberó el rollo PQ. Vacía si no pasó por liberación.')
    defecto_lab_ids = fields.Many2many(
        'calidad.defecto.tela', 'mrp_rollo_final_defecto_lab_rel', 'final_id', 'defecto_id',
        'Defectos (laboratorio)', readonly=True, copy=False)
    motivo_lab = fields.Char('Causa del cambio (laboratorio)', readonly=True, copy=False)
    liberado_lab = fields.Boolean(
        'Liberado por laboratorio', readonly=True, copy=False, index=True,
        help='3.31.0 (junta del piloto 26-nov-2026): laboratorio libera los rollos PQ de uno en uno; Empaque solo '
             'clasifica y la orden en metros solo registra los rollos liberados.')
    operador_lab = fields.Char('Liberó (laboratorio)', readonly=True, copy=False)
    fecha_lab = fields.Datetime('Liberado por laboratorio el', readonly=True, copy=False)
    exceso_rama_kg = fields.Float(
        'Exceso contra Rama (kg)', digits=(12, 4), readonly=True, copy=False,
        help='3.24.0: kg que Inspección suma de más contra el rollo de Rama al registrar este rollo (este rollo, lo ya '
             'registrado del mismo rollo de Rama y los tramos, menos lo que pesó Rama). Cero si no sobró. Se guarda aunque '
             'quede dentro de la tolerancia, para medir la diferencia entre básculas en reporte.')
    exceso_rama_pct = fields.Float('Exceso contra Rama (%)', digits=(12, 3), readonly=True, copy=False)
    exceso_rama_motivo = fields.Char('Motivo del exceso contra Rama', readonly=True, copy=False)
    # 3.34.0: tablas de metraje y empalmes por cliente (P-I01-07 y P-I01-08).
    metraje_id = fields.Many2one('mrp.rollo.metraje', 'Cliente (metraje)', readonly=True, copy=False,
                                 help='Renglón de la tabla de metraje contra el que se validó el rollo.')
    motivo_excepcion = fields.Char(
        'Motivo de la excepción', readonly=True, copy=False,
        help='3.34.0: el operador registró el rollo con metros o empalmes fuera de la tabla del cliente y explicó por qué.')
    reetiquetado = fields.Boolean(
        'Reetiquetado', compute='_compute_valores_registro', store=True,
        help='Empaque cambió la calidad que Inspección había puesto: hay que reimprimir la etiqueta final.')
    clasificacion_registro = fields.Selection(
        CLASIFICACIONES, 'Calidad de registro', compute='_compute_valores_registro', store=True,
        help='Con la que se registra en inventario: la definitiva de Empaque si existe, si no la de Inspección.')
    kg_registro = fields.Float('Kg de registro', digits=(12, 4), compute='_compute_valores_registro', store=True,
                               help='Los kg de Empaque si pesó el rollo; si no, los de Inspección.')
    metros_registro = fields.Float('Metros de registro', digits=(12, 2), compute='_compute_valores_registro',
                                   store=True, help='Los metros de Empaque si ya clasificó el rollo; si no, los de Inspección.')

    _unique_nombre = models.Constraint('unique(name, company_id)', 'Ese rollo final ya existe.')
    _check_kg = models.Constraint('CHECK(kg_neto > 0)', 'Los kg netos del rollo final deben ser mayores a cero.')
    # 3.6.2: el Desperdicio sale en kg y puede no tener metros (pedacería, orillas); Primera, FE y Segunda sí los llevan.
    _check_metros = models.Constraint("CHECK(metros > 0 OR (clasificacion = 'DESP' AND metros >= 0))",
                                      'Los metros del rollo final deben ser mayores a cero (salvo en Desperdicio).')

    @api.depends('defecto_ids.clave')
    def _compute_siglas_defectos(self):
        for rollo in self:
            rollo.siglas_defectos = ' '.join(rollo.defecto_ids.sorted('clave').mapped('clave'))

    @api.depends('defecto_final_ids.clave')
    def _compute_siglas_defectos_final(self):
        for rollo in self:
            rollo.siglas_defectos_final = ' '.join(rollo.defecto_final_ids.sorted('clave').mapped('clave'))

    @api.depends('clasificacion', 'kg_neto', 'metros', 'clasificacion_final', 'kg_neto_final', 'metros_final')
    def _compute_valores_registro(self):
        """3.10.0: lo que manda al registrar es lo de Empaque si ya clasificó el rollo y, si no, lo de Inspección. El peso
        de Empaque solo cuenta si Empaque pesó (mayor a cero)."""
        for rollo in self:
            clasificado = bool(rollo.clasificacion_final)
            rollo.reetiquetado = clasificado and rollo.clasificacion_final != rollo.clasificacion
            rollo.clasificacion_registro = rollo.clasificacion_final or rollo.clasificacion
            rollo.kg_registro = rollo.kg_neto_final if (clasificado and rollo.kg_neto_final > 0) else rollo.kg_neto
            rollo.metros_registro = rollo.metros_final if clasificado else rollo.metros

    # ------------------------------------------------------------------ reglas
    def _actualizar_lote_inventario(self):
        """3.30.0 (junta del piloto): el lote del rollo en inventario guarda su clasificación y, si es FE, Segunda o
        Desperdicio, las siglas de los defectos que le asignaron al inspeccionarlo y clasificarlo."""
        for rollo in self.filtered('lot_id'):
            clasif = rollo.clasificacion_registro or rollo.clasificacion
            siglas = (rollo.siglas_defectos_final if rollo.clasificacion_final else rollo.siglas_defectos) \
                if clasif != 'PQ' else False
            rollo.lot_id.sudo().write({'clasificacion_rollo': clasif, 'siglas_defectos_rollo': siglas or False})

    @api.model
    def _ingreso_liberacion(self):
        """3.30.0: ¿los rollos clasificados entran a Liberación? (interruptor de Ajustes). 3.33.0 (Dirección, 2026-12-03):
        se retira Liberación, así que por defecto no; la tela entra a la Ubic. 10 y Almacén la pasa a su calidad con el
        traslado ENTRADA PRODUCTO TERMINADO."""
        valor = self.env['ir.config_parameter'].sudo().get_param(PARAM_INGRESO_LIBERACION)
        return (valor if valor not in (None, False) else '0').strip() not in ('0', 'False', 'false', '')

    @api.model
    def _ubicacion_liberacion(self):
        """«Toluca/Stock/Liberación» (parámetro ``ubicacion_liberacion``): se busca por nombre y gana la más corta."""
        nombre = (self.env['ir.config_parameter'].sudo().get_param(PARAM_UBICACION_LIBERACION)
                  or UBICACION_LIBERACION).strip()
        ubicaciones = self.env['stock.location'].search([('name', '=ilike', nombre), ('usage', '=', 'internal')])
        if not ubicaciones:
            raise UserError(_('No existe la ubicación «%(u)s» (Toluca/Stock/%(u)s) donde entran los rollos clasificados: '
                              'créala en Inventario → Configuración → Ubicaciones (parámetro %(p)s).',
                              u=nombre, p=PARAM_UBICACION_LIBERACION))
        return ubicaciones.sorted(lambda u: (len(u.complete_name), u.id))[:1]

    @api.model
    def _ubicacion_calidad(self, clasificacion, desarrollo=False):
        """Donde entra un rollo clasificado: «Liberación» (3.30.0) o, con el interruptor apagado, la ubicación de su
        calidad (``_ubicacion_almacen``)."""
        if self._ingreso_liberacion():
            return self._ubicacion_liberacion()
        return self._ubicacion_almacen(clasificacion, desarrollo)

    @api.model
    def _ubicacion_almacen(self, clasificacion, desarrollo=False):
        """Ubicación interna de la calidad (§4.3), por parámetro; se busca por nombre y gana la más corta (en producción
        hay ubicaciones con el mismo prefijo, «15 PRODUCTO TERMINADO FE TOLUCA15»).

        3.3.5: con ``desarrollo`` (la orden en metros o la orden en kg marcada «Orden de Desarrollo»), la primera y la FE
        van a «31 DESARROLLOS TOLUCA» (parámetro ``ubicacion_desarrollo``); los saldos en kg siguen a 16 y 17. Antes el
        campo existía pero ningún ruteo lo leía y los desarrollos entraban a 14 (prueba 5 en main, 2026-11-05)."""
        clave, defecto, _unidad = DESTINO_CALIDAD[clasificacion]
        if desarrollo and clasificacion in ('PQ', 'FE'):
            clave, defecto = DESTINO_DESARROLLO
        nombre = (self.env['ir.config_parameter'].sudo().get_param(clave) or defecto).strip()
        ubicaciones = self.env['stock.location'].search([('name', '=ilike', nombre + '%'), ('usage', '=', 'internal')])
        if not ubicaciones:
            raise UserError(_('No existe la ubicación «%(u)s» para la calidad %(c)s (parámetro %(p)s).',
                              u=nombre, c=clasificacion, p=clave))
        return ubicaciones.sorted(lambda u: (len(u.complete_name), u.id))[:1]

    @api.model
    def _producto_saldo(self, clasificacion):
        if clasificacion == 'DESP':
            codigo = (self.env['ir.config_parameter'].sudo().get_param(PARAM_PRODUCTO_DESPERDICIO)
                      or PRODUCTO_DESPERDICIO).strip()
            producto = self.env['product.product'].search([('default_code', '=', codigo)], limit=1)
            if producto:
                return producto
        clave, defecto = SALDO_CALIDAD[clasificacion]
        codigo = (self.env['ir.config_parameter'].sudo().get_param(clave) or defecto).strip()
        producto = self.env['product.product'].search([('default_code', '=', codigo)], limit=1)
        if not producto:
            raise UserError(_('No existe el saldo «%(s)s» para la calidad %(c)s (parámetro %(p)s).',
                              s=codigo, c=clasificacion, p=clave))
        return producto

    @api.model
    def _productos_saldo(self):
        """3.3.0: los productos de saldo que existan (Segunda y Desperdicio)."""
        productos = self.env['product.product']
        for clasificacion in SALDO_CALIDAD:
            clave, defecto = SALDO_CALIDAD[clasificacion]
            codigo = (self.env['ir.config_parameter'].sudo().get_param(clave) or defecto).strip()
            productos |= productos.search([('default_code', '=', codigo)], limit=1)
        productos |= productos.search([('default_code', '=', PRODUCTO_DESPERDICIO)], limit=1)
        return productos

    @api.model
    @api.model
    def _siguiente_secuencia(self, orden_m, orden_kg=None):
        """Consecutivo por baño (orden en kg), 3.5.0: el lote lleva el número de baño, así que cada baño tiene su serie
        aunque varios abastezcan una orden en metros. `orden_m` queda por compatibilidad."""
        # 3.3.5: sin huecos. Al anular un rollo de en medio su número queda libre y el siguiente lo toma; un rollo anulado
        # no tiene lote (solo se registra al cerrar el baño), así que el nombre no choca.
        # 3.34.2: los tramos (``<baño>-T001``) llevan su propio consecutivo y no gastan números de rollo final.
        usados = set(self.search([('production_id', '=', orden_kg.id)]).filtered(
            lambda r: not r._es_tramo_t()).mapped('secuencia')) if orden_kg else set()
        secuencia = 1
        while secuencia in usados:
            secuencia += 1
        return secuencia

    @api.model
    def _nombre_lote(self, orden_m, secuencia, orden_kg=None):
        """Lote del rollo final = número de baño + «F» + No. de rollo: «J00002-F001» (3.18.0; antes «J00002-001», igual que
        el rollo de Rama). Es el que queda en inventario y va en la etiqueta final. La «F» lo distingue del lote del rollo
        de Rama («J00002-0001»), que es del mismo producto."""
        return '%s-F%03d' % ((orden_kg.numero_bano if orden_kg else False) or _('(baño)'), secuencia)

    def _es_tramo_t(self):
        """Rollo de tramos con el código propio «<baño>-T001» (3.34.2)."""
        self.ensure_one()
        return bool(self.es_tramos and re.search(r'-T\d+$', self.name or ''))

    @api.model
    def _siguiente_tramo(self, orden_kg):
        """3.34.2 (pruebas en piso, 2026-12-09): los rollos de tramos (FE, Segunda y Desperdicio) llevan su propio consecutivo
        «T001», «T002», … por baño y no toman número del consecutivo de rollos finales (F001, …)."""
        usados = set(self.search([('production_id', '=', orden_kg.id), ('es_tramos', '=', True)]).filtered(
            lambda r: r._es_tramo_t()).mapped('secuencia')) if orden_kg else set()
        numero = 1
        while numero in usados:
            numero += 1
        return numero

    @api.model
    def _nombre_tramo(self, orden_kg, numero):
        return '%s-T%03d' % ((orden_kg.numero_bano if orden_kg else False) or _('(baño)'), numero)

    @api.model
    def _nombre_desperdicio_tramos(self, orden_kg):
        """Compatibilidad: el siguiente código de tramo («<baño>-T001»)."""
        return self._nombre_tramo(orden_kg, self._siguiente_tramo(orden_kg))

    # ------------------------------------------------------------------ anular (3.3.0)
    def _revertir_rama(self):
        """Deja pendientes de inspección los rollos de Rama de estos rollos finales, quitando lo que la estación les
        copió."""
        for rama in self.bitacora_ids:
            rama.write({'estado_inspeccion': 'pendiente', 'clasificacion_inicial': False, 'metros_insp': 0.0,
                        'no_empalmes': 0, 'defecto_ids': [(5, 0, 0)], 'workcenter_insp_id': False,
                        'operador_insp': False, 'fecha_registro_insp': False})

    def _es_desperdicio_tramos_abierto(self):
        """3.31.4: un rollo de Desperdicio de JUNTAR TRAMOS se registra en el subproducto al crearse; mientras el baño no
        cierre se puede anular y el subproducto lo revierte."""
        self.ensure_one()
        return self.es_tramos and self.clasificacion == 'DESP' and self.production_id.state not in ('done', 'cancel')

    def action_anular(self):
        """3.3.0: corrige una captura de Inspección antes de cerrar el baño. Borra el rollo final y deja pendientes sus
        rollos de Rama (con sus otros rollos registrados, si los hay) para volver a inspeccionarlos. Solo el responsable de
        Manufactura; un rollo ya registrado no se anula (ya está en inventario)."""
        if not self.env.user.has_group('mrp.group_mrp_manager'):
            raise UserError(_('Solo el responsable de Manufactura anula un rollo final.'))
        registrados = self.filtered(lambda r: r.estado == 'registrado' and not r._es_desperdicio_tramos_abierto())
        if registrados:
            raise UserError(_('El rollo final %s ya está registrado en inventario; no se anula.',
                              ', '.join(registrados.mapped('name'))))
        cerradas = self.production_id.filtered(lambda p: p.state in ('done', 'cancel'))
        if cerradas:
            raise UserError(_('El baño %s ya cerró; no se anulan sus rollos finales.', ', '.join(cerradas.mapped('name'))))
        for rollo in self:
            rollo.production_id.message_post(body=_(
                'Rollo final %(r)s anulado por %(u)s (%(c)s, %(kg).2f kg, %(m).2f m); sus rollos de Rama %(rama)s quedan '
                'pendientes de inspección.', r=rollo.name, u=self.env.user.name, c=rollo.clasificacion,
                kg=rollo.kg_neto, m=rollo.metros,
                rama=', '.join(rollo.bitacora_ids.mapped('name')) or ', '.join(rollo.tramo_ids.bitacora_id.mapped('name'))))
        # Al anular un rollo de una división, el rollo de Rama queda abierto y sus otros rollos siguen capturados.
        self.unlink()
        return {'type': 'ir.actions.act_window_close'}

    def unlink(self):
        """3.3.0: un rollo final registrado no se borra; uno sin registrar deja pendientes sus rollos de Rama."""
        if self.filtered(lambda r: r.estado == 'registrado' and not r._es_desperdicio_tramos_abierto()):
            raise UserError(_('Un rollo final registrado en inventario no se borra.'))
        for rollo in self.filtered(lambda r: r.estado == 'registrado'):
            rollo.production_id._tramos_revertir_desperdicio(rollo)  # 3.31.4: el subproducto vuelve a su peso anterior
        self._revertir_rama()
        # 3.22.0: los tramos de un rollo de tramos anulado vuelven a quedar pendientes de juntar (con write, para que
        # se recalcule el contador de la orden; el ondelete del campo solo actúa en la base).
        self.tramo_ids.write({'rollo_final_id': False})
        for orden in self.production_id:
            orden._historial_pesaje_borrar(self.filtered(lambda r: r.production_id == orden).mapped('name'))
        return super().unlink()

    # ------------------------------------------------------------------ etiqueta
    def _datos_etiqueta(self):
        self.ensure_one()
        producto = self.production_m_id.product_id or self.production_id.product_id
        codigo = producto.default_code or ''
        Ficha = self.env.get('ficha.tecnica.acabado')
        ficha = None
        if Ficha is not None:
            ficha = Ficha.search(['|', ('product_acabado_id', '=', producto.id), ('product_proceso_id', '=', producto.id)],
                                 order='id desc', limit=1)
        if codigo.upper().startswith('I'):
            codigo_tela = codigo[1:]  # posiciones del código sin la «I» (DAT P-D02-01)
        else:
            codigo_tela = codigo
        ancho = ficha.ancho_acabado if ficha and 'ancho_acabado' in ficha._fields else 0
        if not ancho and codigo_tela[11:14].isdigit():
            ancho = int(codigo_tela[11:14])
        return {'codigo': codigo, 'color': COLORES.get(codigo_tela[9:11].upper(), codigo_tela[9:11]), 'ancho': ancho}

    def _zpl_etiqueta_subproducto(self, kg):
        """3.31.3 (prueba del piloto, 2026-12-01): un rollo de Desperdicio (JUNTAR TRAMOS) es el subproducto DESPERDICIO
        TEJIDO, no la tela: su etiqueta es la del desperdicio (producto, nombre, fecha, lote y kg, código de barras del
        lote), como la del desperdicio de Rama. 3.31.4: el lote es el del mes de la orden (``<baño>-<mm-aaaa>``), el mismo
        del desperdicio de Rama, con que el subproducto se registró al juntar los tramos."""
        self.ensure_one()
        return self.production_id._zpl_etiqueta_desperdicio(
            self.product_id or self._producto_saldo('DESP'), self.lot_id or self, kg, self.fecha)

    def _zpl_etiqueta(self):
        """Etiqueta final con los datos del rollo final (3.25.0, 10 x 7.6 cm): PQ con peso neto y bruto; FE, Segunda y
        Desperdicio con kilos y libras (el código del producto lleva «..», «.» o «*»). Un solo código de barras:
        metros-peso neto-lote-rollo. Sin color, ancho ni segundo código con los defectos: la clasificación y las siglas de
        los defectos quedan en el inventario del rollo. Acomodo en `mrp.rollo.bitacora._zpl_final_acomodo`.
        3.31.3: el Desperdicio lleva la etiqueta del subproducto DESPERDICIO TEJIDO."""
        self.ensure_one()
        if (self.clasificacion_registro or self.clasificacion) == 'DESP':
            return self._zpl_etiqueta_subproducto(self.kg_registro or self.kg_neto)
        datos = self._datos_etiqueta()
        # 3.12.0: la etiqueta final lleva lo definitivo: lo que Empaque confirmó o cambió; sin clasificar, lo de Inspección.
        clasificado = bool(self.clasificacion_final)
        clasif = self.clasificacion_registro or self.clasificacion
        metros, kg_neto = self.metros_registro, self.kg_registro
        kg_bruto = self.kg_bruto_final if (clasificado and self.kg_neto_final > 0) else self.kg_bruto
        pnc = clasif != 'PQ'
        fecha = fields.Datetime.context_timestamp(self, self.fecha or fields.Datetime.now())
        of = self.name.rsplit('-', 1)[0]
        rollo = ('T%03d' if self._es_tramo_t() else '%03d') % self.secuencia  # 3.34.2: T001 no choca con el rollo 001
        etiqueta = {
            'codigo': '%s%s' % (datos['codigo'], SUFIJO_CODIGO.get(clasif, '')),
            'metros': '%.2f' % metros,
            'yardas': '%.2f' % (metros * YARDAS_POR_METRO),
            'izq': ('KILOS', '%.2f' % kg_neto) if pnc else ('PESO NETO', '%.2f' % kg_neto),
            'der': ('LIBRAS', '%.2f' % (kg_neto * LIBRAS_POR_KG)) if pnc else ('PESO BRUTO', '%.2f' % kg_bruto),
            'lote': of,
            'rollo': rollo,
            'codigo_barras': '%.2f-%.2f-%s-%s' % (metros, kg_neto, of, rollo),
            'fecha': fecha.strftime('%d/%m/%y  %I:%M %p'),
            'siglas': self.siglas_operador or '',
        }
        return self.env['mrp.rollo.bitacora']._zpl_final_acomodo(clasif, etiqueta)

    def _zpl_etiqueta_preliminar(self):
        """Etiqueta preliminar de Inspección (10 x 7.6 cm): artículo, orden de trabajo, fecha, revisadora, kg,
        metros, la calidad en un recuadro y el código de barras del lote (que ya lleva el número de rollo). 3.31.3: el
        Desperdicio lleva la etiqueta del subproducto DESPERDICIO TEJIDO."""
        self.ensure_one()
        if self.clasificacion == 'DESP':
            return self._zpl_etiqueta_subproducto(self.kg_neto)
        fecha = fields.Datetime.context_timestamp(self, self.fecha or fields.Datetime.now())
        return self.env['mrp.rollo.bitacora']._zpl_preliminar_acomodo([
            'ARTICULO: %s' % self._datos_etiqueta()['codigo'],
            'ORDEN: %s' % (self.production_id.name or ''),
            'FECHA: %s' % fecha.strftime('%d/%m/%Y %H:%M'),
            'CENTRO: %s' % (self.workcenter_id.name or ''),
        ], ['KG: %.2f' % self.kg_neto, 'M: %.2f' % self.metros], self.name, CALIDAD_CORTA.get(self.clasificacion, ''))

    @api.model
    def _accion_al_confirmar(self):
        """Qué etiqueta sale al confirmar un rollo en la revisadora: la preliminar (por defecto) o la final (parámetro `inspeccion_imprime` = `final`). La otra se imprime con su botón o desde Imprimir."""
        return self.env['ir.config_parameter'].sudo().get_param(PARAM_INSPECCION_IMPRIME, 'preliminar')

    def action_imprimir_etiqueta(self):
        if not all(self.mapped('zpl_etiqueta')):
            raise UserError(_('Hay rollos sin etiqueta final.'))
        return self.env.ref('quimibond_rollos_bitacora.action_report_etiqueta_rollo_final').report_action(self)

    def action_imprimir_etiqueta_preliminar(self):
        # Los rollos de antes de 3.4.0 no la guardaron: el reporte la arma al vuelo.
        return self.env.ref('quimibond_rollos_bitacora.action_report_etiqueta_rollo_preliminar').report_action(self)


class MrpRolloBitacoraFinal(models.Model):
    _inherit = 'mrp.rollo.bitacora'

    rollo_final_insp_ids = fields.Many2many('mrp.rollo.final', 'mrp_rollo_final_bitacora_rel', 'bitacora_id',
                                            'final_id', 'Rollos finales', readonly=True)
    tramo_ids = fields.One2many('mrp.rollo.tramo', 'bitacora_id', 'Tramos quitados', readonly=True)
