# -*- coding: utf-8 -*-
"""Requerimientos de la autoridad sobre un pedimento: la Secretaría de
Economía, la aduana o el SAT rechaza la operación o pide documentos
adicionales. Cada uno lleva fecha límite y responsable, deja una actividad que
vence ese día y el expediente no se cierra mientras siga abierto o contestado
sin resolver (Jose, 2026-12-03)."""
from odoo import _, api, fields, models

AUTORIDADES = [
    ('se', 'Secretaría de Economía'),
    ('aduana', 'Aduana / ANAM'),
    ('sat', 'SAT'),
    ('cofepris', 'COFEPRIS'),
    ('semarnat', 'SEMARNAT'),
    ('otra', 'Otra'),
]
ESTADOS = [
    ('abierto', 'Abierto'),
    ('contestado', 'Contestado'),
    ('resuelto', 'Resuelto'),
    ('rechazado', 'Rechazo definitivo'),
]
PENDIENTES = ('abierto', 'contestado')


class QbPedimentoRequerimiento(models.Model):
    _name = 'qb.pedimento.requerimiento'
    _description = 'Requerimiento de la autoridad sobre un pedimento'
    _order = 'fecha desc, id desc'
    _rec_name = 'motivo'

    pedimento_id = fields.Many2one('qb.pedimento', 'Expediente', required=True, ondelete='cascade', index=True)
    company_id = fields.Many2one(related='pedimento_id.company_id', store=True)
    partner_id = fields.Many2one(related='pedimento_id.partner_id', store=True, string='Proveedor / Cliente')
    autoridad = fields.Selection(AUTORIDADES, required=True, default='se')
    fecha = fields.Date('Fecha del requerimiento', required=True, default=fields.Date.context_today)
    motivo = fields.Char('Motivo', required=True, help='Qué rechazó o qué observó la autoridad.')
    documentos_solicitados = fields.Text('Documentos que piden')
    fecha_limite = fields.Date('Fecha límite', help='Último día para contestar. Crea una actividad al responsable.')
    user_id = fields.Many2one(
        'res.users', 'Responsable', default=lambda s: s.env.context.get('default_user_id') or s.env.user)
    state = fields.Selection(ESTADOS, 'Estado', required=True, default='abierto')
    fecha_respuesta = fields.Date('Fecha de respuesta')
    respuesta = fields.Text('Qué se contestó')
    oficio_ids = fields.Many2many(
        'ir.attachment', 'qb_pedimento_requerimiento_oficio_rel', 'requerimiento_id', 'attachment_id',
        'Oficio de la autoridad')
    respuesta_attachment_ids = fields.Many2many(
        'ir.attachment', 'qb_pedimento_requerimiento_respuesta_rel', 'requerimiento_id', 'attachment_id',
        'Archivos de la respuesta')
    vencido = fields.Boolean(compute='_compute_vencido')

    @api.depends('fecha_limite', 'state')
    def _compute_vencido(self):
        hoy = fields.Date.context_today(self)
        for rec in self:
            rec.vencido = bool(rec.state == 'abierto' and rec.fecha_limite and rec.fecha_limite < hoy)

    def _resumen_actividad(self):
        return '[Requerimiento] %s: %s' % (dict(AUTORIDADES)[self.autoridad], self.motivo)

    def _actividades(self):
        return self.pedimento_id.activity_ids.filtered(lambda a: a.summary == self._resumen_actividad())

    def _sync_actividad(self):
        """Una actividad en el expediente por requerimiento abierto con fecha
        límite; se marca hecha cuando se contesta o se cierra."""
        for rec in self:
            actividades = rec._actividades()
            if rec.state == 'abierto' and rec.fecha_limite and rec.user_id:
                if actividades:
                    actividades.write({'date_deadline': rec.fecha_limite, 'user_id': rec.user_id.id})
                else:
                    rec.pedimento_id.activity_schedule(
                        'mail.mail_activity_data_todo', date_deadline=rec.fecha_limite,
                        summary=rec._resumen_actividad(), note=rec.documentos_solicitados or '',
                        user_id=rec.user_id.id)
            elif actividades and rec.state != 'abierto':
                actividades.action_feedback(feedback=dict(ESTADOS)[rec.state])

    @api.model_create_multi
    def create(self, vals_list):
        records = super().create(vals_list)
        records._sync_actividad()
        for rec in records:
            rec.pedimento_id.message_post(body=_(
                'Requerimiento de %(a)s: %(m)s.', a=dict(AUTORIDADES)[rec.autoridad], m=rec.motivo))
        return records

    def write(self, vals):
        if {'autoridad', 'motivo'} & set(vals):
            # El resumen de la actividad cambia: se quita la vieja y se crea otra.
            self.filtered(lambda r: r.state == 'abierto')._actividades().unlink()
        res = super().write(vals)
        if {'state', 'fecha_limite', 'user_id', 'autoridad', 'motivo'} & set(vals):
            self._sync_actividad()
        if 'state' in vals:
            for rec in self:
                rec.pedimento_id.message_post(body=_(
                    'Requerimiento «%(m)s»: %(e)s.', m=rec.motivo, e=dict(ESTADOS)[rec.state]))
        return res

    def unlink(self):
        self._actividades().unlink()
        return super().unlink()
