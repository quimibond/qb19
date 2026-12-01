# -*- coding: utf-8 -*-
from odoo import api, models, _
from odoo.exceptions import UserError


class MrpProduction(models.Model):
    _inherit = 'mrp.production'

    def _hoja_orden_m_abierta(self):
        """3.2.0 (junta del piloto 26-nov-2026): una orden en kg se ofrece para registrar rollos mientras no se cierre la
        orden en metros que abastece (o, si no abastece ninguna, mientras ella misma siga abierta)."""
        self.ensure_one()
        if self.state == 'cancel':
            return False
        terminado = self.move_finished_ids.filtered(lambda m: m.product_id == self.product_id)
        ordenes_m = self.rollo_final_kg_ids.production_m_id | terminado.move_dest_ids.raw_material_production_id
        if not ordenes_m:
            return self.state != 'done'
        return bool(ordenes_m.filtered(lambda p: p.state not in ('done', 'cancel')))

    @api.model
    def _ordenes_rama(self):
        """Órdenes en kg con la operación de Rama en proceso o terminada cuya orden en metros sigue abierta (Junta de
        Calidad, 2026-11-13; 3.2.0: ya no se ocultan al cerrar la orden en kg, sino al cerrar la de metros)."""
        operaciones = self.env['mrp.workorder'].search([
            ('state', 'in', ('progress', 'done')), ('production_id.state', '!=', 'cancel')])
        return operaciones.filtered('es_rama').production_id.filtered(lambda o: o._hoja_orden_m_abierta())

    @api.model
    def _ordenes_revision(self):
        """Órdenes en metros abiertas con Clasificación final: se revisan mientras la orden no cierre (3.2.0, ya no se
        ocultan al liberarlas, porque la liberación puede ser parcial)."""
        return self._ordenes_clasificacion()

    def _hoja_verificar_visible(self, tipo):
        self.ensure_one()
        ordenes = self.sudo()._ordenes_rama() if tipo == 'rama' else self.sudo()._ordenes_revision()
        if self.sudo() not in ordenes:
            raise UserError(_('La orden %s ya no está en la lista: se cerró la orden en metros o la operación aún no '
                              'inicia.', self.name))

    @api.model
    def _hoja_accion_lista(self, tipo):
        ordenes = self.sudo()._ordenes_rama() if tipo == 'rama' else self.sudo()._ordenes_revision()
        vista = 'quimibond_hojas_calidad.mrp_production_hoja_%s_list' % ('rama' if tipo == 'rama' else 'revision')
        return {
            'type': 'ir.actions.act_window',
            'name': _('Registro Rama') if tipo == 'rama' else _('Revisión tela acabada'),
            'res_model': 'mrp.production',
            'view_mode': 'list',
            'views': [(self.env.ref(vista).id, 'list')],
            'domain': [('id', 'in', ordenes.ids)],
            'context': {'create': False, 'edit': False, 'delete': False},
            'target': 'current',
        }

    @api.model
    def action_lista_registro_rama(self):
        return self._hoja_accion_lista('rama')

    @api.model
    def action_lista_revision_tela(self):
        return self._hoja_accion_lista('revision')

    def _hoja_abrir(self, tipo):
        self.ensure_one()
        self._hoja_verificar_visible(tipo)
        clave = 'calidad_rama' if tipo == 'rama' else 'calidad_revision'
        if self.env['mrp.rollo.acceso']._lista(clave):
            modelo = 'mrp.hoja.rama.wizard' if tipo == 'rama' else 'mrp.hoja.revision.wizard'
            return {
                'type': 'ir.actions.act_window', 'name': _('Abrir libro'), 'res_model': modelo, 'view_mode': 'form',
                'target': 'new', 'context': {'default_production_id': self.id},
            }
        return self.env['mrp.hoja.calidad']._abrir(self.sudo().product_id, 'rama' if tipo == 'rama' else 'inspeccion')

    def action_abrir_libro_rama(self):
        return self._hoja_abrir('rama')

    def action_abrir_libro_revision(self):
        return self._hoja_abrir('revision')
