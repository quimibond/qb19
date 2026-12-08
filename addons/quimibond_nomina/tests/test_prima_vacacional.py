# -*- coding: utf-8 -*-
"""Prima vacacional en el aniversario, también para la planta (1.48.0).

No corre en el CI (depende de Enterprise); se corre en el shell de Odoo.sh:
``odoo-bin ... --test-tags /quimibond_nomina --stop-after-init``."""
from datetime import date

from odoo.tests.common import TransactionCase

from .common import liberar_referencias


class TestPrimaVacacional(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        env = cls.env
        InputType = env['hr.payslip.input.type']
        cls.tipo_prima = InputType.search([('code', '=', 'PRIMA_VAC')], limit=1) or InputType.create(
            {'name': 'Prima vacacional', 'code': 'PRIMA_VAC'})
        liberar_referencias(env, 'S-908')
        cls.empleado = env['hr.employee'].create({'name': 'Prueba Prima', 'registration_number': 'S-908'})
        # Alta el miércoles 2-dic-2020: la semana 50 de 2026 (30-nov a 6-dic) cumple 6 años.
        cls.empleado.version_id.write({'schedule_pay': 'weekly', 'contract_date_start': date(2020, 12, 2),
                                       'date_version': date(2020, 12, 2), 'wage': 2100.0,
                                       'l10n_mx_holiday_bonus_rate': 41.0})
        stype = env['hr.payroll.structure.type'].create({'name': 'QB Prima prueba'})
        cls.struct = env['hr.payroll.structure'].create({'name': 'QB Prima', 'code': 'QB_PRIMA',
                                                         'type_id': stype.id})

    def _recibo(self, desde, hasta, prima=None):
        recibo = self.env['hr.payslip'].create({
            'name': 'Recibo prima', 'employee_id': self.empleado.id,
            'version_id': self.empleado.version_id.id, 'struct_id': self.struct.id,
            'date_from': desde, 'date_to': hasta})
        if prima is not None:
            recibo.input_line_ids = [(0, 0, {'input_type_id': self.tipo_prima.id, 'amount': prima})]
        return recibo

    def test_semana_del_aniversario(self):
        recibo = self._recibo(date(2026, 11, 30), date(2026, 12, 6))
        self.assertEqual(recibo._qb_aniversario_en_periodo(), (date(2026, 12, 2), 6))
        # 6 años = 22 días; 22 x 2100 / 7 x 41 % = 2,706.00
        self.assertAlmostEqual(recibo._qb_prima_vac_monto(), 2706.0, places=2)

    def test_otra_semana_no_paga(self):
        recibo = self._recibo(date(2026, 12, 7), date(2026, 12, 13))
        self.assertIsNone(recibo._qb_aniversario_en_periodo())
        self.assertEqual(recibo._qb_prima_vac_monto(), 0.0)

    def test_capturada_manda_y_cero_la_quita(self):
        self.assertEqual(self._recibo(date(2026, 11, 30), date(2026, 12, 6), 1500.0)._qb_prima_vac_monto(), 1500.0)
        self.assertEqual(self._recibo(date(2026, 11, 30), date(2026, 12, 6), 0.0)._qb_prima_vac_monto(), 0.0)
        # Capturada fuera del aniversario también se paga, como hasta ahora.
        self.assertEqual(self._recibo(date(2026, 12, 7), date(2026, 12, 13), 900.0)._qb_prima_vac_monto(), 900.0)

    def test_semana_que_cruza_el_anio(self):
        self.empleado.version_id.write({'contract_date_start': date(2021, 1, 2), 'date_version': date(2021, 1, 2)})
        recibo = self._recibo(date(2026, 12, 28), date(2027, 1, 3))
        self.assertEqual(recibo._qb_aniversario_en_periodo(), (date(2027, 1, 2), 6))

    def test_no_en_el_anio_de_alta(self):
        self.empleado.version_id.write({'contract_date_start': date(2026, 12, 2), 'date_version': date(2026, 12, 2)})
        self.assertIsNone(self._recibo(date(2026, 11, 30), date(2026, 12, 6))._qb_aniversario_en_periodo())
