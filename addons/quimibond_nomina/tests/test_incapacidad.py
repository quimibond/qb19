# -*- coding: utf-8 -*-
"""Incapacidades del IMSS por días naturales, como NOI (1.37.0).

No corre en el CI (depende de Enterprise); se corre en el shell de Odoo.sh:
``odoo-bin ... --test-tags /quimibond_nomina --stop-after-init``."""
from datetime import date

from odoo.tests.common import TransactionCase

from .common import liberar_referencias

LUNES = date(2026, 11, 30)
DOMINGO = date(2026, 12, 6)


class TestIncapacidadDiasNaturales(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        env = cls.env
        WorkType = env['hr.work.entry.type']
        cls.tipo_entrada = WorkType.search([('code', '=', 'LEAVE1200')], limit=1) or WorkType.create(
            {'name': 'Incapacidad prueba', 'code': 'LEAVE1200', 'is_leave': True})
        cls.tipo_ausencia = env['hr.leave.type'].create({
            'name': 'Incapacidad IMSS prueba', 'requires_allocation': False,
            'work_entry_type_id': cls.tipo_entrada.id, 'request_unit': 'day'})
        cls.otro_tipo = env['hr.leave.type'].create({
            'name': 'Permiso con goce prueba', 'requires_allocation': False, 'request_unit': 'day'})
        liberar_referencias(env, 'S-907')
        cls.empleado = env['hr.employee'].create({'name': 'Prueba Incapacidad', 'registration_number': 'S-907'})
        cls.empleado.version_id.write({'schedule_pay': 'weekly', 'contract_date_start': date(2026, 1, 1),
                                       'wage': 2322.60})
        stype = env['hr.payroll.structure.type'].create({'name': 'QB Incapacidad prueba'})
        cls.struct = env['hr.payroll.structure'].create({'name': 'QB Incapacidad', 'code': 'QB_INCAP',
                                                         'type_id': stype.id})

    def _ausencia(self, tipo, desde, hasta, estado='validate'):
        leave = self.env['hr.leave'].with_context(leave_skip_state_check=True).create({
            'employee_id': self.empleado.id, 'holiday_status_id': tipo.id,
            'request_date_from': desde, 'request_date_to': hasta})
        leave.sudo().write({'state': estado})
        return leave

    def _recibo(self):
        return self.env['hr.payslip'].create({
            'name': 'Recibo incapacidad', 'employee_id': self.empleado.id,
            'version_id': self.empleado.version_id.id, 'struct_id': self.struct.id,
            'date_from': LUNES, 'date_to': DOMINGO})

    def test_dias_naturales_dentro_del_periodo(self):
        # María del Refugio Corona, semana 50: del martes 1 al viernes 4 de diciembre.
        self._ausencia(self.tipo_ausencia, date(2026, 12, 1), date(2026, 12, 4))
        self.assertEqual(self._recibo()._qb_incap_dias(), 4)

    def test_cuenta_fin_de_semana_y_recorta_al_periodo(self):
        # Del viernes 27-nov al martes 1-dic: en esta semana cuentan lunes y martes.
        self._ausencia(self.tipo_ausencia, date(2026, 11, 27), date(2026, 12, 1))
        # Del sábado 5 al lunes 7: cuentan sábado y domingo (días naturales).
        self._ausencia(self.tipo_ausencia, date(2026, 12, 5), date(2026, 12, 7))
        self.assertEqual(self._recibo()._qb_incap_dias(), 4)

    def test_sin_aprobar_u_otro_tipo_no_cuenta(self):
        self._ausencia(self.tipo_ausencia, date(2026, 12, 1), date(2026, 12, 2), estado='confirm')
        self._ausencia(self.otro_tipo, date(2026, 12, 3), date(2026, 12, 3))
        self.assertEqual(self._recibo()._qb_incap_dias(), 0)

    def test_monto_de_las_horas_de_incapacidad(self):
        recibo = self._recibo()
        asistencia = self.env['hr.work.entry.type'].search([('code', '=', 'WORK100')], limit=1)
        recibo.worked_days_line_ids = [(5, 0, 0),
                                       (0, 0, {'work_entry_type_id': asistencia.id, 'number_of_hours': 29.2,
                                               'number_of_days': 3.04167}),
                                       (0, 0, {'work_entry_type_id': self.tipo_entrada.id, 'number_of_hours': 38.0,
                                               'number_of_days': 3.95833})]
        # 2,322.60 × 38 / 67.2 = 1,313.37: lo que Odoo dejó de pagar por horas.
        self.assertAlmostEqual(recibo._qb_incap_monto_horas(), 1313.37, places=2)
