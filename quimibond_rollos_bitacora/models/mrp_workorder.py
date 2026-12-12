# -*- coding: utf-8 -*-
from odoo import api, fields, models, _
from odoo.exceptions import UserError

# 3.22.0: asistentes de Inspección que se abren aunque la operación siga «bloqueada» con Rama pesando rollos.
MODELOS_INSPECCION = ('rollo.inspeccion.estacion.wizard', 'rollo.tramos.etiquetar.wizard')
# 3.35.0: métodos nativos que controla el permiso por empleado.
METODOS_OPERACION = {'iniciar': 'button_start', 'pausar': 'button_pending', 'terminar': 'button_finish'}


class MrpWorkorder(models.Model):
    _inherit = 'mrp.workorder'

    es_rama = fields.Boolean('Es operación de Rama', compute='_compute_es_rama')
    es_inspeccion = fields.Boolean('Es operación de Inspección', compute='_compute_es_inspeccion')
    es_clasificacion = fields.Boolean('Es operación de Clasificación final', compute='_compute_es_clasificacion')
    empaque_pendiente = fields.Boolean(
        'Orden en metros en Clasificación final', related='production_id.clasificacion_empaque_pendiente',
        help='Con la Clasificación final en Empaque activa, la orden en metros tiene rollos que le pasó un baño y '
             'todavía no se registran: Empaque los clasifica y pesa el desperdicio desde esta operación.')

    clasificacion_disponible = fields.Boolean(
        'Empaque tiene rollos que clasificar', related='production_id.clasificacion_disponible',
        help='3.32.0: con liberación parcial, CLASIFICAR se muestra mientras haya un rollo que Empaque pueda clasificar.')

    control_operacion = fields.Boolean(
        'Operación con control por empleado', compute='_compute_control_operacion',
        help='3.35.0: con el control de operaciones encendido (Ajustes de Manufactura), iniciar, pausar y terminar piden '
             'el número de empleado. Los administradores de Manufactura no tienen control.')

    liberacion_pendiente = fields.Boolean(
        'Pendiente de liberación de laboratorio', related='production_id.liberacion_lab_pendiente',
        help='3.20.0: la orden en metros tiene rollos PQ por revisar y laboratorio todavía no la libera para Empaque.')

    @api.depends_context('uid')
    def _compute_control_operacion(self):
        Permiso = self.env['mrp.operacion.permiso']
        aplica = Permiso._control_activo() and not Permiso._es_admin()
        for wo in self:
            wo.control_operacion = aplica

    def _qb_control_directo(self, clave):
        """3.35.0: con el control encendido, la interfaz no puede llamar directo a iniciar, pausar o terminar: tiene que
        pasar por el asistente del número de empleado (que llama con ``qb_op_ok``). Lo interno de Odoo no se bloquea."""
        if self.env.context.get('qb_op_ok'):
            return
        Permiso = self.env['mrp.operacion.permiso']
        if not Permiso._control_activo() or Permiso._es_admin():
            return
        if Permiso._llamada_directa_ui(self._name, tuple(METODOS_OPERACION.values())):
            raise UserError(_(
                'Las operaciones se controlan por empleado. Usa los botones ▶ Iniciar, ⏸ Pausar o ✓ Terminar de la '
                'operación: te piden tu número de empleado.'))

    def _abrir_wizard_operacion(self, accion):
        self.ensure_one()
        titulos = {'iniciar': _('Iniciar operación'), 'pausar': _('Pausar operación'), 'terminar': _('Terminar operación')}
        return {
            'type': 'ir.actions.act_window',
            'name': titulos[accion],
            'res_model': 'mrp.operacion.wizard',
            'view_mode': 'form',
            'target': 'new',
            'context': {'default_workorder_id': self.id, 'default_accion': accion},
        }

    def action_op_iniciar(self):
        return self._abrir_wizard_operacion('iniciar')

    def action_op_pausar(self):
        return self._abrir_wizard_operacion('pausar')

    def action_op_terminar(self):
        return self._abrir_wizard_operacion('terminar')

    def button_pending(self):
        self._qb_control_directo('pausar')
        return super().button_pending()

    @api.depends('workcenter_id.name', 'workcenter_id.ft_tipo_id.name')
    def _compute_es_rama(self):
        """Rama = centro de tipo de máquina «Acabado» (fichas técnicas, §3) o, si no tiene tipo,
        de nombre RAMA."""
        for wo in self:
            centro = wo.workcenter_id
            tipo = centro.ft_tipo_id
            wo.es_rama = (tipo.name == 'Acabado') if tipo else 'RAMA' in (centro.name or '').upper()

    @api.depends('workcenter_id.name', 'workcenter_id.ft_tipo_id.name')
    def _compute_es_inspeccion(self):
        """Inspección = centro de tipo de máquina «Inspección» o, sin tipo, de nombre INSPECCION."""
        for wo in self:
            centro = wo.workcenter_id
            tipo = centro.ft_tipo_id
            wo.es_inspeccion = (tipo.name == 'Inspección') if tipo else 'INSPEC' in (centro.name or '').upper()

    @api.depends('workcenter_id.name', 'name')
    def _compute_es_clasificacion(self):
        """Clasificación final = operación en el centro EMPAQUE (diseño §3) o de nombre CLASIFIC…"""
        for wo in self:
            wo.es_clasificacion = 'EMPAQUE' in (wo.workcenter_id.name or '').upper() \
                or 'CLASIFIC' in (wo.name or '').upper()

    def action_clasificar_rollo(self):
        """Clasificación final = estación de Empaque de la orden en metros (3.12.0)."""
        self.ensure_one()
        if not self.es_clasificacion:
            raise UserError(_('Esta operación no es de Clasificación final.'))
        return self.production_id.with_context(default_workorder_id=self.id).action_clasificar_empaque()

    def action_liberar_empaque(self):
        """3.20.0: laboratorio libera la orden en metros para Empaque desde la operación CLASIFICACION."""
        self.ensure_one()
        if not self.es_clasificacion:
            raise UserError(_('Esta operación no es de Clasificación final.'))
        return self.production_id.with_context(default_workorder_id=self.id).action_liberar_empaque()

    def _abrir_ventana_operacion(self, es_tipo, modelo, titulo, nombre_operacion):
        """Abre un wizard desde la lista de operaciones (mismo patrón que PESAR en pesaje_rollos_tejido)."""
        self.ensure_one()
        if not es_tipo:
            raise UserError(_('Esta operación no es de %s.', nombre_operacion))
        if self.state not in ('ready', 'progress') and not self._insp_en_paralelo(es_tipo, modelo):
            raise UserError(_(
                'La operación de %s de %s no está lista (estado actual: %s). Termina primero las operaciones '
                'anteriores.', nombre_operacion, self.production_id.name,
                dict(self._fields['state'].selection).get(self.state)))
        self.production_id._asignar_numero_bano()  # 3.5.0: los lotes del baño llevan su número
        return {
            'type': 'ir.actions.act_window',
            'name': titulo,
            'res_model': modelo,
            'view_mode': 'form',
            'target': 'new',
            'context': {'default_production_id': self.production_id.id, 'default_workorder_id': self.id},
        }

    def _insp_en_paralelo(self, es_tipo, modelo):
        """3.3.5: Inspección empieza mientras Rama sigue. En Odoo 19 la operación pasa sola de «bloqueada» a «por hacer»
        en cuanto Rama produce (cada pesaje sube ``qty_produced`` de Rama; prueba en main, 2026-11-05); esto cubre el
        caso de una operación que siguiera bloqueada con rollos pesados. La operación de Inspección no termina mientras Rama
        siga abierta ni sin rollos registrados (``button_finish``)."""
        self.ensure_one()
        return (modelo in MODELOS_INSPECCION and es_tipo and self.state == 'blocked'
                and self.production_id.state in ('confirmed', 'progress', 'to_close')
                and bool(self.production_id.rollo_bitacora_ids))

    def button_start(self, *args, **kwargs):
        self._qb_control_directo('iniciar')
        # 3.5.0: el baño recibe su número al empezar su primera operación (Tintorería lo usa al cargar el jet).
        self.production_id.filtered(lambda o: any(o.workorder_ids.mapped('es_rama')))._asignar_numero_bano()
        return super().button_start(*args, **kwargs)

    def action_pesar_rollo_rama(self):
        return self._abrir_ventana_operacion(
            self.es_rama, 'rollo.pesaje.rama.wizard', _('Pesar rollo (Rama)'), 'Rama')

    def action_pesar_desperdicio_rama(self):
        return self._abrir_ventana_operacion(
            self.es_rama, 'rollo.desperdicio.rama.wizard', _('Pesar desperdicio (Rama)'), 'Rama')

    def action_inspeccionar_rollo(self):
        # 3.1.0: Inspección como estación única (diseño 2026-11-03): pesa, corta o junta, clasifica y etiqueta.
        return self._abrir_ventana_operacion(
            self.es_inspeccion, 'rollo.inspeccion.estacion.wizard', _('Inspeccionar rollo'), 'Inspección')

    def action_etiquetar_tramos(self):
        # 3.34.0: pesa y etiqueta los tramos del baño (FE, Segunda o Desperdicio Tejido), al final de la orden.
        return self._abrir_ventana_operacion(
            self.es_inspeccion, 'rollo.tramos.etiquetar.wizard', _('Etiquetar tramos'), 'Inspección')

    def _validar_clasificacion_empaque(self):
        """3.14.0 (A3.4b): la operación CLASIFICACION de la orden en metros no termina con rollos por clasificar en
        Empaque. El cierre de la orden valida lo mismo antes de terminar sus operaciones."""
        for wo in self.filtered('es_clasificacion'):
            orden = wo.production_id
            if not orden._insp_orden_m_en_empaque():
                continue
            # 3.31.0: los PQ sin liberar no se clasifican; pasan a la orden en metros pendiente al cerrar.
            sin_clasificar = orden.rollo_final_m_ids.filtered(lambda r: r.estado == 'inspeccionado') \
                - orden._rollos_pq_por_revisar()
            if sin_clasificar:
                raise UserError(_(
                    'Faltan %(n)s rollos por clasificar en Empaque en %(m)s: %(r)s. Confirma o cambia la calidad de cada '
                    'uno en «CLASIFICAR» antes de terminar la operación.', n=len(sin_clasificar), m=orden.name,
                    r=', '.join(sin_clasificar.sorted('secuencia').mapped('name')[:10])))

    def button_finish(self):
        self._qb_control_directo('terminar')
        self._validar_clasificacion_empaque()
        # 3.6.1: Rama de un baño del flujo nuevo no termina sin rollos pesados.
        self.filtered('es_rama').production_id._validar_rollos_pesados()
        # §10: la operación de Inspección debe terminar todos los rollos registrados en Rama.
        for wo in self.filtered('es_inspeccion'):
            # 3.3.5: con Inspección en paralelo, no termina mientras Rama siga pesando rollos.
            # El cierre nativo de la orden termina todas sus operaciones juntas: ahí Rama también termina y no se frena.
            rama = wo.production_id.workorder_ids.filtered(
                lambda w: w.es_rama and w.state not in ('done', 'cancel') and w not in self)
            if rama:
                raise UserError(_('Inspección de %(o)s no termina mientras Rama siga abierta (%(r)s): pueden salir más '
                                  'rollos. Termina primero Rama.', o=wo.production_id.name,
                                  r=', '.join(rama.mapped('name'))))
            wo.production_id._validar_rollos_inspeccionados()
        return super().button_finish()
