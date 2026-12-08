# -*- coding: utf-8 -*-
"""Los créditos Infonavit y FONACOT en progreso pasan solos a la versión nueva
del contrato (aumento de sueldo); los cerrados se quedan en la vieja
(``models/creditos.py``, 1.44.0).

No corre en el CI (depende de Enterprise); se corre en el shell de Odoo.sh:
``odoo-bin ... --test-tags /quimibond_nomina --stop-after-init``."""
from datetime import date

from odoo.tests.common import TransactionCase

from .common import liberar_referencias


class TestCreditosVersionNueva(TransactionCase):

    def setUp(self):
        super().setUp()
        liberar_referencias(self.env, 'S-901')
        self.empleado = self.env['hr.employee'].create({'name': 'Prueba créditos', 'registration_number': 'S-901'})
        self.vieja = self.empleado.version_id
        self.vieja.write({'date_version': date(2025, 1, 6), 'contract_date_start': date(2025, 1, 6),
                          'schedule_pay': 'weekly'})
        infonavit = self.env['l10n.mx.hr.infonavit']
        self.info_vivo = infonavit.create({
            'version_id': self.vieja.id, 'status': 'in_progress', 'infonavit_type': 'fixed_monetary_fee',
            'fixed_monetary_fee': 3652.08, 'qb_fecha_inicio': date(2025, 2, 1)})
        self.info_cerrado = infonavit.create({
            'version_id': self.vieja.id, 'status': 'closed', 'infonavit_type': 'fixed_monetary_fee',
            'fixed_monetary_fee': 1000.0})
        fonacot = self.env['l10n.mx.hr.fonacot']
        self.fona_vivo = fonacot.create({'version_id': self.vieja.id, 'status': 'in_progress',
                                         'monthly_import': 1226.89})
        self.fona_cerrado = fonacot.create({'version_id': self.vieja.id, 'status': 'closed',
                                            'monthly_import': 500.0})

    def test_aumento_lleva_los_creditos_en_progreso(self):
        nueva = self.empleado.create_version({'date_version': date(2026, 12, 7), 'wage': 3000.0})
        self.assertNotEqual(nueva, self.vieja)
        self.assertEqual(len(nueva.l10n_mx_infonavit), 1)
        self.assertEqual(nueva.l10n_mx_infonavit.fixed_monetary_fee, 3652.08)
        self.assertEqual(nueva.l10n_mx_infonavit.qb_fecha_inicio, date(2025, 2, 1))
        self.assertEqual(nueva.l10n_mx_infonavit.status, 'in_progress')
        self.assertEqual(nueva.l10n_mx_fonacot.mapped('monthly_import'), [1226.89])
        # La versión vieja conserva sus fichas (historial), las mismas de antes.
        self.assertEqual(self.vieja.l10n_mx_infonavit, self.info_vivo | self.info_cerrado)
        self.assertEqual(self.vieja.l10n_mx_fonacot, self.fona_vivo | self.fona_cerrado)
        self.assertNotEqual(nueva.l10n_mx_infonavit, self.info_vivo)

    def test_cerrar_en_la_nueva_no_toca_la_vieja(self):
        nueva = self.empleado.create_version({'date_version': date(2026, 12, 7), 'wage': 3000.0})
        nueva.l10n_mx_fonacot.status = 'closed'
        self.assertEqual(self.fona_vivo.status, 'in_progress')
