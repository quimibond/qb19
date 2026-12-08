# -*- coding: utf-8 -*-
from odoo import fields, models


class ProjectProject(models.Model):
    _inherit = 'project.project'

    qb_lead_id = fields.Many2one('crm.lead', string='Oportunidad', index='btree_not_null', copy=False,
                                 help="Oportunidad del CRM de la que nació el proyecto.")
