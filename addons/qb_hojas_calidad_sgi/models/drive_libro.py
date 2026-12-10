# -*- coding: utf-8 -*-
from odoo import models


class QbCalidadDriveLibro(models.Model):
    _inherit = 'qb.calidad.drive.libro'

    def _qb_en_odoo(self):
        """El artículo pasa de Drive a Odoo cuando un libro de Odoo del mismo tipo y artículo ya pasó mediciones a
        Calidad. Un libro de Odoo vacío (plantilla recién creada) no apaga la lectura de Drive: así no se pierde
        nada en el cambio. Desde ahí el libro de Drive deja de leerse y conserva lo que ya pasó."""
        self.ensure_one()
        if not self.articulo:
            return False
        articulo = self.articulo.strip().upper()
        claves = [articulo, articulo[1:]] if articulo.startswith('I') else [articulo, 'I' + articulo]
        return bool(self.env['quality.check'].sudo().search_count([
            ('qb_hoja_id.tipo', '=', self.tipo), ('qb_hoja_id.articulo', 'in', claves)], limit=1))
