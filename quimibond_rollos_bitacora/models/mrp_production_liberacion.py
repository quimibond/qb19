# -*- coding: utf-8 -*-
"""Liberación de laboratorio para Empaque (3.20.0, José 2026-11-12).

En la orden en metros (OP-M), el laboratorio de control de calidad revisa los rollos que Inspección clasificó como PQ y
confirma que la orden quedó liberada para que Empaque registre la clasificación final. La revisión se hace en el libro de
hoja de cálculo de Inspección (módulo ``quimibond_hojas_calidad``); aquí solo vive la liberación:

- La libera quien teclea su número de empleado, como en los pesajes. Más adelante se validará que el empleado tenga el
  puesto autorizado (``rollo.liberacion.lab.wizard._validar_puesto``); por ahora basta el número.
- Una orden sin rollos PQ por revisar no necesita liberación: Empaque clasifica directo.
- Mientras la liberación esté pendiente, CLASIFICAR no abre y la orden en metros no cierra.
"""
from odoo import api, fields, models, _
from odoo.exceptions import UserError


class MrpProduction(models.Model):
    _inherit = 'mrp.production'

    liberada_lab = fields.Boolean('Liberada por laboratorio', readonly=True, copy=False)
    liberada_lab_operador = fields.Char('Liberada por', readonly=True, copy=False)
    liberada_lab_fecha = fields.Datetime('Liberada el', readonly=True, copy=False)
    liberacion_lab_pendiente = fields.Boolean(
        'Pendiente de liberación de laboratorio', compute='_compute_liberacion_lab_pendiente',
        help='La orden en metros tiene rollos PQ por revisar en laboratorio y todavía no se libera para Empaque.')

    @api.depends('state', 'liberada_lab', 'rollo_final_m_ids.clasificacion', 'rollo_final_m_ids.estado',
                 'rollo_final_m_ids.liberado_lab')
    def _compute_liberacion_lab_pendiente(self):
        for orden in self:
            orden.liberacion_lab_pendiente = bool(
                not orden.liberada_lab and orden._insp_orden_m_en_empaque() and orden._rollos_pq_por_revisar())

    # 3.32.0 (prueba del piloto, 2026-12-01): seguimiento de la liberación orden por orden.
    liberacion_pq_total = fields.Integer('Rollos PQ', compute='_compute_liberacion_avance',
                                         help='Rollos que Inspección clasificó como PQ en esta orden en metros.')
    liberacion_liberados = fields.Integer('Liberados', compute='_compute_liberacion_avance',
                                          help='Rollos PQ que laboratorio ya liberó para Empaque.')
    liberacion_por_liberar = fields.Integer('Por liberar', compute='_compute_liberacion_avance',
                                            help='Rollos PQ que esperan a laboratorio.')
    liberacion_estado = fields.Selection(
        [('sin', 'Sin liberar'), ('parcial', 'Parcial'), ('liberada', 'Liberada')], 'Liberación',
        compute='_compute_liberacion_avance')
    clasificacion_disponible = fields.Boolean(
        'Empaque tiene rollos que clasificar', compute='_compute_clasificacion_disponible',
        help='Hay al menos un rollo que Empaque puede clasificar: de otra calidad que PQ o PQ ya liberado por laboratorio.')

    @api.depends('rollo_final_m_ids.clasificacion', 'rollo_final_m_ids.estado', 'rollo_final_m_ids.liberado_lab')
    def _compute_liberacion_avance(self):
        for orden in self:
            pq = orden.rollo_final_m_ids.filtered(lambda r: r.clasificacion == 'PQ')
            liberados = pq.filtered('liberado_lab')
            orden.liberacion_pq_total = len(pq)
            orden.liberacion_liberados = len(liberados)
            orden.liberacion_por_liberar = len(pq) - len(liberados)
            orden.liberacion_estado = ('sin' if not liberados else 'liberada' if len(liberados) == len(pq) else 'parcial')

    @api.depends('state', 'liberada_lab', 'rollo_final_m_ids.clasificacion', 'rollo_final_m_ids.estado',
                 'rollo_final_m_ids.liberado_lab')
    def _compute_clasificacion_disponible(self):
        for orden in self:
            disponible = False
            if orden._insp_orden_m_en_empaque():
                clasificables = orden.rollo_final_m_ids.filtered(lambda r: r.estado == 'inspeccionado') \
                    - orden._rollos_pq_por_revisar()
                disponible = bool(clasificables)
            orden.clasificacion_disponible = disponible

    @api.model
    def _ordenes_en_liberacion(self):
        """Órdenes en metros abiertas que tienen rollos PQ (sin liberar, con
        liberación parcial o ya liberadas y por cerrar)."""
        ordenes = self.search([('state', 'not in', ('done', 'cancel')), ('rollo_final_m_ids', '!=', False)])
        return ordenes.filtered('liberacion_pq_total')

    @api.model
    def action_lista_ordenes_liberacion(self):
        """Calidad → Órdenes en liberación: avance de la liberación de cada orden en metros abierta."""
        return {
            'type': 'ir.actions.act_window',
            'name': _('Órdenes en liberación'),
            'res_model': 'mrp.production',
            'view_mode': 'list',
            'views': [(self.env.ref('quimibond_rollos_bitacora.mrp_production_liberacion_list').id, 'list')],
            'domain': [('id', 'in', self.sudo()._ordenes_en_liberacion().ids)],
            'context': {'create': False, 'edit': False, 'delete': False},
            'target': 'current',
        }

    @api.model
    def _ordenes_clasificacion(self, solo_liberacion_pendiente=False, solo_no_liberadas=False):
        """Órdenes en metros abiertas con operación de Clasificación final (las que laboratorio revisa y libera).
        ``solo_liberacion_pendiente``: solo las que tienen rollos PQ por revisar sin liberar (Liberar para Empaque).
        ``solo_no_liberadas``: las que laboratorio aún no libera (Revisión tela acabada, Junta de Calidad 2026-11-13)."""
        operaciones = self.env['mrp.workorder'].search([
            ('state', 'not in', ('done', 'cancel')), ('production_id.state', 'not in', ('done', 'cancel'))])
        ordenes = operaciones.filtered('es_clasificacion').production_id
        if solo_liberacion_pendiente:
            ordenes = ordenes.filtered('liberacion_lab_pendiente')
        if solo_no_liberadas:
            ordenes = ordenes.filtered(lambda o: not o.liberada_lab)
        return ordenes

    def _rollos_pq_por_revisar(self):
        """Rollos finales que Inspección clasificó como PQ y Empaque todavía no clasifica: son los que revisa laboratorio.
        Los que Empaque ya clasificó no cuentan (órdenes en curso al desplegar esta versión). 3.31.0: tampoco los que
        laboratorio ya liberó (liberaciones parciales, rollo por rollo)."""
        self.ensure_one()
        return self.rollo_final_m_ids.filtered(
            lambda r: r.estado == 'inspeccionado' and r.clasificacion == 'PQ' and not r.liberado_lab).sorted('secuencia')

    def _validar_liberacion_lab(self):
        """3.31.0: CLASIFICAR abre si hay algún rollo que Empaque pueda clasificar (de otra calidad que PQ o ya liberado);
        si todos esperan a laboratorio, avisa."""
        for orden in self:
            if not orden.liberacion_lab_pendiente:
                continue
            por_revisar = orden._rollos_pq_por_revisar()
            clasificables = orden.rollo_final_m_ids.filtered(lambda r: r.estado == 'inspeccionado') - por_revisar
            if not clasificables:
                raise UserError(_(
                    'La orden %(o)s tiene %(n)s rollos PQ por revisar en laboratorio. Laboratorio debe liberarlos con '
                    '«LIBERAR PARA EMPAQUE» (puede ser rollo por rollo) antes de clasificar.', o=orden.name,
                    n=len(por_revisar)))

    def action_liberar_empaque(self):
        """Abre la ventana con la que laboratorio libera la orden en metros para Empaque."""
        self.ensure_one()
        if self.state in ('done', 'cancel'):
            raise UserError(_('La orden %s ya está cerrada o cancelada.', self.name))
        if self.liberada_lab:
            raise UserError(_('La orden %(o)s ya fue liberada por %(p)s.', o=self.name, p=self.liberada_lab_operador))
        if not self.liberacion_lab_pendiente:
            raise UserError(_('La orden %s no tiene rollos PQ por revisar: no necesita liberación.', self.name))
        return {
            'type': 'ir.actions.act_window',
            'name': _('Liberar para Empaque'),
            'res_model': 'rollo.liberacion.lab.wizard',
            'view_mode': 'form',
            'target': 'new',
            'context': {'default_production_id': self.id, **(
                {'default_workorder_id': self.env.context['default_workorder_id']}
                if self.env.context.get('default_workorder_id') else {})},
        }

    def action_clasificar_empaque(self):
        self._validar_liberacion_lab()
        return super().action_clasificar_empaque()

    def button_mark_done(self):
        # Mismo criterio que el cierre desde Empaque (3.11.0): la llamada interna de ese cierre ya pasó por aquí.
        # 3.31.0: con rollos PQ sin liberar el cierre es parcial (los liberados entran al inventario y los demás pasan a
        # una orden en metros pendiente); la validación está en el cierre de Empaque.
        return super().button_mark_done()
