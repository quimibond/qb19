# -*- coding: utf-8 -*-
from odoo import api, fields, models


class QbInspeccionDefecto(models.Model):
    _name = 'qb.inspeccion.defecto'
    _description = 'Defecto visual de Inspección'
    _order = 'code'
    _rec_name = 'code'
    _rec_names_search = ['code', 'name']

    code = fields.Char(string="Clave", required=True, index=True)
    name = fields.Char(string="Defecto", required=True)
    en_catalogo = fields.Boolean(
        string="En el catálogo de Calidad", default=True,
        help="Apagado: la clave apareció en la bitácora y no está en el catálogo de defectos de Calidad "
             "(Defectos_Inspeccion.xlsx). Calidad le pone nombre o la corrige en el Excel.")
    active = fields.Boolean(default=True)
    rollo_count = fields.Integer(string="Rollos", compute='_compute_rollos')
    metros = fields.Float(string="Metros", compute='_compute_rollos', digits=(16, 0))

    _code_unique = models.Constraint('UNIQUE(code)', "La clave del defecto ya existe.")

    @api.depends('code', 'name')
    def _compute_display_name(self):
        for d in self:
            d.display_name = '%s · %s' % (d.code, d.name) if d.name and d.name != d.code else d.code

    def _compute_rollos(self):
        datos = {}
        if self.ids:
            self.env.cr.execute("""
                SELECT r.qb_inspeccion_defecto_id, count(*), sum(o.metros)
                  FROM qb_inspeccion_defecto_qb_inspeccion_rollo_rel r
                  JOIN qb_inspeccion_rollo o ON o.id = r.qb_inspeccion_rollo_id
                 WHERE r.qb_inspeccion_defecto_id IN %s
                 GROUP BY 1""", [tuple(self.ids)])
            datos = {d: (n, m) for d, n, m in self.env.cr.fetchall()}
        for d in self:
            d.rollo_count, d.metros = datos.get(d.id, (0, 0.0))

    def action_ver_rollos(self):
        self.ensure_one()
        action = self.env['ir.actions.act_window']._for_xml_id('qb_inspeccion_bitacora.qb_inspeccion_rollo_action')
        action.update(name="Rollos con %s" % self.display_name, domain=[('defecto_ids', 'in', self.ids)])
        return action
