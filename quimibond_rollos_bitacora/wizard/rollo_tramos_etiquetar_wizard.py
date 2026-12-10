# -*- coding: utf-8 -*-
"""ETIQUETAR TRAMOS (3.34.0, pruebas en piso con operadores, 2026-12-08).

Lo defectuoso que la revisadora retira de los rollos ya no se registra como tramo de un rollo de Rama (se retiró «QUITAR
TRAMO»): se junta aparte y al final de la orden se pesa y se etiqueta. El botón está siempre junto a INSPECCIONAR, pregunta
qué tramo se va a pesar (FE, Segunda o Desperdicio) y se puede usar las veces que haga falta; cada tramo de FE o Segunda
toma el siguiente número de rollo final (``<baño>-F00n``). Los metros los captura el operador (con alerta contra los
teóricos de la ficha). El Desperdicio se registra como DESPERDICIO TEJIDO: sus kg se suman al lote mensual del desperdicio de
Rama del baño y su etiqueta es la del desperdicio. No se mueve inventario (D7).
"""
from odoo import api, fields, models, _
from odoo.exceptions import UserError

from .pesaje_manual import modo_por_defecto, motivo_por_defecto
from ..models.mrp_rollo_bitacora import CLASIFICACIONES_CAPTURA, PARAM_ALERTA_DIFERENCIA_PCT

# 3.28.0 (junta del piloto, 2026-11-26): los tramos también pueden clasificarse como Desperdicio (DESPERDICIO TEJIDO).
CALIDADES_TRAMOS = [c for c in CLASIFICACIONES_CAPTURA if c[0] in ('FE', 'SEGUNDA')] + [('DESP', 'Desperdicio')]


class RolloTramosEtiquetarWizard(models.TransientModel):
    _name = 'rollo.tramos.etiquetar.wizard'
    _inherit = ['scale.wizard.mixin', 'rollo.acceso.mixin']
    clave_acceso = 'juntar_tramos'  # la clave de acceso por botón no cambia (empleados ya autorizados)
    _description = 'Inspección: etiquetar tramos de FE, Segunda o Desperdicio'

    production_id = fields.Many2one('mrp.production', 'Orden (kg)', required=True, readonly=True)
    workorder_id = fields.Many2one('mrp.workorder', 'Operación de Inspección', required=True, readonly=True)
    product_id = fields.Many2one(related='production_id.product_id', string='Artículo')
    workcenter_id = fields.Many2one(
        'mrp.workcenter', 'Revisadora', required=True, default=lambda self: self._default_workcenter(),
        domain="[('ft_tipo_id.name', '=', 'Inspección')]")
    empleado_numero = fields.Char('Número de empleado', required=True)
    empleado_nombre = fields.Char('Operador', compute='_compute_empleado')

    clasificacion = fields.Selection(CALIDADES_TRAMOS, 'Tramo de', required=True,
                                     help='Qué tramo se va a pesar: FE, Segunda o Desperdicio (se etiqueta DESPERDICIO TEJIDO).')
    con_tara = fields.Boolean('Lleva tara', default=True,
                              help='Desmárcalo si el rollo armado no lleva tubo ni empaque: el peso neto es el bruto.')
    kg_bruto = fields.Float('Peso bruto (kg)', digits=(12, 4))
    tara_kg = fields.Float('Tara de Inspección (kg)', compute='_compute_pesos', digits=(12, 4))
    tara_faltante = fields.Boolean(compute='_compute_pesos')
    kg_neto = fields.Float('Peso neto (kg)', compute='_compute_pesos', digits=(12, 4))
    motivo_manual = fields.Char('Motivo de la captura manual', default=lambda self: motivo_por_defecto(self))
    weighing_mode = fields.Selection(default=lambda self: modo_por_defecto(self))
    metros = fields.Float('Metros del tramo', digits=(12, 2),
                          help='Los captura el operador en FE y Segunda. En Desperdicio no se capturan: se calculan con kg netos '
                               '× rendimiento de tela acabada de la ficha (3.34.3).')
    no_empalmes = fields.Integer('No. de empalmes')
    defecto_ids = fields.Many2many('calidad.defecto.tela', 'rollo_tramos_etiquetar_defecto_rel', 'wizard_id', 'defecto_id',
                                   'Defectos', domain="[('tipo_tela', '=', 'tejido_acabado')]")
    metros_teoricos = fields.Float('Metros teóricos', compute='_compute_alertas', digits=(12, 2))
    lote_name = fields.Char('Lote del tramo', compute='_compute_lote')
    alertas = fields.Text('Alertas', compute='_compute_alertas')

    @api.model
    def _default_workcenter(self):
        return self.env['mrp.workorder'].browse(self.env.context.get('default_workorder_id')).workcenter_id.id or False

    @api.depends('empleado_numero')
    def _compute_empleado(self):
        for wiz in self:
            emp = self.env['hr.employee']._qb_operador(wiz.empleado_numero)
            wiz.empleado_nombre = emp.name if emp else (_('EMPLEADO NO ENCONTRADO') if wiz.empleado_numero else False)

    @api.depends('product_id', 'kg_bruto', 'con_tara')
    def _compute_pesos(self):
        Tara = self.env['mrp.tara.producto']
        for wiz in self:
            if not wiz.con_tara:  # 3.28.0: hay rollos sin tubo ni empaque
                wiz.tara_faltante = False
                wiz.tara_kg = 0.0
                wiz.kg_neto = wiz.kg_bruto
                continue
            tara = Tara._buscar_tara(wiz.product_id, 'clasificacion_final') if wiz.product_id else Tara
            wiz.tara_faltante = bool(wiz.product_id) and not tara
            wiz.tara_kg = tara.tara_kg
            wiz.kg_neto = wiz.kg_bruto - tara.tara_kg if tara else 0.0

    @api.depends('production_id', 'clasificacion')
    def _compute_lote(self):
        Final = self.env['mrp.rollo.final']
        for wiz in self:
            # 3.34.2: todos los tramos llevan su propio consecutivo «<baño>-T001», no el de rollos finales.
            wiz.lote_name = Final._nombre_tramo(wiz.production_id, Final._siguiente_tramo(wiz.production_id)) \
                if wiz.production_id else False

    def _rendimiento_acabado(self):
        self.ensure_one()
        Ficha = self.env.get('ficha.tecnica.acabado')
        if Ficha is None or 'rendimiento_tela_acabada' not in Ficha._fields or not self.product_id:
            return 0.0
        ficha = Ficha.search([('product_proceso_id', '=', self.product_id.id)], order='id desc', limit=1)
        return ficha.rendimiento_tela_acabada or 0.0

    @api.depends('kg_neto', 'metros', 'clasificacion')
    def _compute_alertas(self):
        limite = float(self.env['ir.config_parameter'].sudo().get_param(PARAM_ALERTA_DIFERENCIA_PCT, 3.0))
        for wiz in self:
            wiz.metros_teoricos = 0.0
            wiz.alertas = False
            if wiz.kg_neto <= 0:
                continue
            rendimiento = wiz._rendimiento_acabado()
            wiz.metros_teoricos = wiz.kg_neto * rendimiento if rendimiento else 0.0
            if wiz.clasificacion == 'DESP':
                continue  # 3.34.3: el Desperdicio no captura metros; se calculan (metros_teoricos), sin alerta.
            if wiz.metros_teoricos and wiz.metros and abs(wiz.metros - wiz.metros_teoricos) > wiz.metros_teoricos * limite / 100.0:
                wiz.alertas = _('%(m).2f m contra %(t).2f m teóricos (%(kg).2f kg × %(r).4f m/kg de la ficha): revisa los '
                                'metros o el peso.', m=wiz.metros, t=wiz.metros_teoricos, kg=wiz.kg_neto, r=rendimiento)

    def _validar(self):
        self.ensure_one()
        orden = self.production_id
        if orden.state in ('done', 'cancel'):
            raise UserError(_('La orden %s ya está cerrada o cancelada: no se etiquetan tramos.', orden.name))
        if not self.clasificacion:
            raise UserError(_('Elige qué tramo vas a pesar: FE, Segunda o Desperdicio.'))
        if self.tara_faltante:
            raise UserError(_(
                'No hay tara de Inspección para %s. Captúrala en Manufactura → Configuración → Taras por producto '
                '(operación «Clasificación final») o desmarca «Lleva tara» si este tramo no lleva tubo ni empaque.',
                self.product_id.display_name))
        if self.kg_bruto <= 0:
            raise UserError(_('Captura el peso bruto del tramo.'))
        if self.kg_neto <= 0:
            raise UserError(_('El peso bruto (%(b).4f kg) no supera la tara (%(t).4f kg).', b=self.kg_bruto,
                              t=self.tara_kg))
        if self.weighing_mode == 'manual' and not (self.motivo_manual or '').strip():
            raise UserError(_('Captura el motivo de la captura manual del peso.'))
        if self.metros <= 0 and self.clasificacion != 'DESP':  # el Desperdicio no captura metros (3.34.3)
            raise UserError(_('Captura los metros del tramo.'))
        if not self.defecto_ids:
            raise UserError(_('Captura al menos un defecto: un tramo de %s necesita la causa.',
                              dict(CALIDADES_TRAMOS).get(self.clasificacion)))
        emp = self.env['hr.employee']._qb_operador_requerido(self.empleado_numero, 'juntar_tramos')
        if emp and not emp.siglas:
            raise UserError(_('El operador %s no tiene siglas: captúralas en el empleado (van en la etiqueta).', emp.name))
        self.env['mrp.inspeccion.restriccion']._validar_centro(self.workcenter_id, self.product_id)
        return emp

    def action_confirmar(self):
        self.ensure_one()
        orden_kg = self.production_id
        orden_m = orden_kg._insp_orden_metros()
        ordenes = (orden_m | orden_kg).ids
        self.env.cr.execute('SELECT id FROM mrp_production WHERE id IN %s FOR UPDATE', [tuple(ordenes)])
        self.env.invalidate_all()
        emp = self._validar()
        Final = self.env['mrp.rollo.final']
        orden_kg._asignar_numero_bano()
        es_desp = self.clasificacion == 'DESP'
        # 3.34.2: el tramo (FE, Segunda o Desperdicio) no gasta un número del consecutivo de rollos finales: lleva el suyo,
        # «<baño>-T001», «T002», …
        secuencia = Final._siguiente_tramo(orden_kg)
        nombre = Final._nombre_tramo(orden_kg, secuencia)
        ahora = fields.Datetime.now()
        operador = ' - '.join(filter(None, [self.empleado_numero, emp.name or False]))
        subproducto = {}
        if es_desp:
            producto, lote = orden_kg._tramos_registrar_desperdicio(self.kg_neto, nombre)
            subproducto = {'estado': 'registrado', 'product_id': producto.id, 'lot_id': lote.id or False,
                           'location_dest_id': Final._ubicacion_almacen('DESP').id}
        rollo = Final.create(dict(subproducto, **{
            'name': nombre,
            'secuencia': secuencia,
            'production_id': orden_kg.id,
            'production_m_id': orden_m.id or False,
            'es_tramos': True,
            'kg_bruto': self.kg_bruto,
            'tara': self.tara_kg,
            'kg_neto': self.kg_neto,
            'captura_manual': self.weighing_mode == 'manual',
            'motivo_manual': (self.motivo_manual or False) if self.weighing_mode == 'manual' else False,
            # 3.34.3: en Desperdicio los metros son los teóricos (kg netos × rendimiento de la ficha; 0 si no hay rendimiento).
            'metros': max(self.metros_teoricos if self.clasificacion == 'DESP' else self.metros, 0.0),
            'no_empalmes': self.no_empalmes,
            'clasificacion': self.clasificacion,
            'defecto_ids': [(6, 0, self.defecto_ids.ids)],
            'workcenter_id': self.workcenter_id.id,
            'operador': operador,
            'siglas_operador': emp.siglas or False,
            'fecha': ahora,
            'metros_teoricos': self.metros_teoricos,
        }))
        rollo.zpl_etiqueta = rollo._zpl_etiqueta()
        rollo.zpl_etiqueta_preliminar = rollo._zpl_etiqueta_preliminar()
        orden_kg._historial_pesaje(self.workcenter_id, rollo.name, self.kg_bruto, self.tara_kg, rollo.kg_neto, operador,
                                   fecha=ahora)
        orden_kg.message_post(body=_(
            'Tramo %(r)s (%(c)s, %(kg).2f kg, %(m).2f m) etiquetado por %(o)s.', r=rollo.name,
            c=dict(CALIDADES_TRAMOS).get(self.clasificacion), kg=rollo.kg_neto, m=rollo.metros, o=operador))
        if Final._accion_al_confirmar() == 'final':
            accion = rollo.action_imprimir_etiqueta()
        else:
            accion = rollo.action_imprimir_etiqueta_preliminar()
        accion.update({'close_on_report_download': True})
        return accion
