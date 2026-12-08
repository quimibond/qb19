# -*- coding: utf-8 -*-
"""Préstamos internos (models/prestamos.py, 1.45.0): cuánto retiene la regla PRESTAMO y el
cierre solo al llegar al monto. La lógica de periodos tiene pytest puro en
``tests_puros/nomina/test_prestamos.py``.

No corre en el CI (depende de Enterprise); se corre en el shell de Odoo.sh:
``odoo-bin ... --test-tags /quimibond_nomina --stop-after-init``."""
from datetime import date

from odoo.exceptions import UserError
from odoo.tests.common import TransactionCase

from .common import liberar_referencias


class TestPrestamos(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        env = cls.env
        env['ir.config_parameter'].sudo().set_param('quimibond_nomina.dia_pago_semanal', '4')
        liberar_referencias(env, 'S-902')
        stype = env['hr.payroll.structure.type'].create({'name': 'QB Préstamos prueba'})
        cls.struct = env['hr.payroll.structure'].create({'name': 'QB Préstamos prueba', 'code': 'QB_PRES',
                                                          'type_id': stype.id})
        cls.empleado = env['hr.employee'].create({'name': 'Prueba préstamos', 'registration_number': 'S-902'})
        cls.empleado.version_id.write({'schedule_pay': 'weekly', 'contract_date_start': date(2024, 1, 1)})

    def _prestamo(self, **vals):
        datos = {'employee_id': self.empleado.id, 'monto': 1000.0, 'descuento': 300.0,
                 'fecha_inicio': date(2026, 11, 30)}
        datos.update(vals)
        return self.env['qb.nomina.prestamo'].create(datos)

    def _recibo(self, date_from, date_to):
        return self.env['hr.payslip'].create({
            'name': 'Recibo de prueba', 'employee_id': self.empleado.id, 'version_id': self.empleado.version_id.id,
            'struct_id': self.struct.id, 'date_from': date_from, 'date_to': date_to,
        })

    def test_retiene_cada_nomina(self):
        self._prestamo()
        semana = self._recibo(date(2026, 11, 30), date(2026, 12, 6))
        self.assertEqual(semana._qb_prestamo_retencion(), 300.0)

    def test_cada_dos_nominas(self):
        self._prestamo(frecuencia='cada_n', cada_n=2)
        self.assertEqual(self._recibo(date(2026, 11, 30), date(2026, 12, 6))._qb_prestamo_retencion(), 300.0)
        self.assertEqual(self._recibo(date(2026, 12, 7), date(2026, 12, 13))._qb_prestamo_retencion(), 0.0)
        self.assertEqual(self._recibo(date(2026, 12, 14), date(2026, 12, 20))._qb_prestamo_retencion(), 300.0)

    def test_ultima_vez_solo_el_saldo_y_se_cierra(self):
        prestamo = self._prestamo()
        Abono = self.env['qb.nomina.prestamo.abono']
        Abono.create([{'prestamo_id': prestamo.id, 'importe': 300.0}] * 3)
        self.assertEqual(prestamo.saldo, 100.0)
        semana = self._recibo(date(2026, 12, 21), date(2026, 12, 27))
        self.assertEqual(semana._qb_prestamo_retencion(), 100.0)
        ultimo = Abono.create({'prestamo_id': prestamo.id, 'importe': 100.0})
        self.assertEqual(prestamo.state, 'cerrado')
        self.assertTrue(prestamo.pagado)
        self.assertEqual(semana._qb_prestamo_retencion(), 0.0)
        # Si se quita el abono (el recibo volvió a borrador), se reabre.
        ultimo.unlink()
        self.assertEqual(prestamo.state, 'activo')

    def test_entrada_del_recibo_manda(self):
        self._prestamo()
        semana = self._recibo(date(2026, 11, 30), date(2026, 12, 6))
        tipo = self.env['hr.payslip.input.type'].search([('code', '=', 'PRESTAMO')], limit=1)
        if not tipo:
            tipo = self.env['hr.payslip.input.type'].create({'name': 'Préstamo', 'code': 'PRESTAMO'})
        semana.input_line_ids = [(0, 0, {'input_type_id': tipo.id, 'amount': 0.0})]
        self.assertEqual(semana._qb_prestamo_retencion(), 0.0)

    def test_pausado_no_retiene(self):
        prestamo = self._prestamo()
        prestamo.action_pausar()
        self.assertEqual(self._recibo(date(2026, 11, 30), date(2026, 12, 6))._qb_prestamo_retencion(), 0.0)

    def test_con_abonos_no_se_borra(self):
        prestamo = self._prestamo()
        self.env['qb.nomina.prestamo.abono'].create({'prestamo_id': prestamo.id, 'importe': 300.0})
        with self.assertRaises(UserError):
            prestamo.unlink()
