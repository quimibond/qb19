# -*- coding: utf-8 -*-
"""Créditos Infonavit y FONACOT en la versión nueva del contrato (1.44.0).

En Odoo 19 los créditos (``l10n.mx.hr.infonavit`` y ``l10n.mx.hr.fonacot``)
cuelgan de la versión del contrato (``hr.version``), y un aumento de sueldo es
una versión nueva: ``hr.employee.create_version`` copia la versión vigente con
``copy_data()``, que deja fuera los one2many de la localización. Resultado: la
versión nueva nacía sin créditos y RH tenía que volver a capturarlos (si se le
olvidaba, el recibo dejaba de retener).

Aquí la copia lleva los créditos **en progreso** (los cerrados se quedan en la
versión vieja, que conserva todo su historial). Cada versión tiene su propia
ficha del crédito: cerrar el de la versión nueva no toca el de la anterior, y
los recibos ya hechos con la versión anterior no cambian.

Para terminar un crédito ya pagado no se borra: se pone en **Estado =
Cerrado** (deja de retener desde el siguiente recibo que se calcule), o, en
Infonavit, se le pone **Fin del descuento** para que deje de retener solo
después de esa fecha (cambio de cuota con fecha, por ejemplo)."""
from odoo import Command, models

CAMPOS_CREDITOS = ('l10n_mx_infonavit', 'l10n_mx_fonacot')


class HrVersion(models.Model):
    _inherit = 'hr.version'

    def copy_data(self, default=None):
        vals_list = super().copy_data(default=default)
        default = default or {}
        for version, vals in zip(self, vals_list):
            for campo in CAMPOS_CREDITOS:
                if campo not in version._fields or campo in default or vals.get(campo):
                    continue
                creditos = version[campo].filtered(lambda c: c.status == 'in_progress')
                if not creditos:
                    continue
                copias = creditos.copy_data()
                for datos in copias:
                    datos.pop('version_id', None)
                vals[campo] = [Command.create(datos) for datos in copias]
        return vals_list
