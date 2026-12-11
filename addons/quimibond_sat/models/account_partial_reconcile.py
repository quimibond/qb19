# -*- coding: utf-8 -*-
"""Fecha del asiento de IVA en base de efectivo (diario CBMX).

Odoo 19 (commit 6c8e7dcb, 28-jul-2026, «Cash basis move date computation»)
fecha el traslado de IVA (118 -> 119 en compras, 209 -> 208 en ventas) con la
fecha del pago. Un pago o cobro de noviembre aplicado a una factura de
diciembre manda el traslado a noviembre y mueve un mes ya revisado.

Regla de Quimibond (Dirección, 11-dic-2026), la que Odoo usaba antes: el
traslado va en la fecha más reciente entre el pago y la factura
(``partial.max_date``). Si ese día está bloqueado, Odoo lo pasa al primer día
abierto, como siempre.
"""
from odoo import models


class AccountPartialReconcile(models.Model):
    _inherit = 'account.partial.reconcile'

    def _collect_tax_cash_basis_values(self):
        values = super()._collect_tax_cash_basis_values()
        for move_values in values.values():
            for partial_values in move_values.get('partials', []):
                partial_values['settlement_date'] = partial_values['partial'].max_date
        return values
