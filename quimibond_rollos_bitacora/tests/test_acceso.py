# -*- coding: utf-8 -*-
from odoo.exceptions import UserError
from odoo.tests import tagged
from odoo.tests.common import TransactionCase


@tagged('post_install', '-at_install', 'quimibond_rollos_bitacora')
class TestAccesoBotones(TransactionCase):
    """3.26.0 (junta del piloto, 2026-11-26): empleados con acceso a cada botón."""

    def test_01_registros_por_boton(self):
        claves = self.env['mrp.rollo.acceso'].search([]).mapped('clave')
        for clave in ('rama_pesaje', 'rama_desperdicio', 'inspeccion', 'juntar_tramos', 'clasificacion',
                      'calidad_rama', 'calidad_revision', 'calidad_liberar'):
            self.assertIn(clave, claves)
        manufactura = self.env['mrp.rollo.acceso'].search([('area', '=', 'manufactura')])
        self.assertEqual(len(manufactura), 5)

    def test_02_lista_vacia_no_restringe_y_con_lista_si(self):
        Emp = self.env['hr.employee']
        if 'registration_number' not in Emp._fields:
            self.skipTest('Sin referencia de nómina en esta base')
        permitido = Emp.create({'name': 'ACCESO SI', 'registration_number': 'S-9101'})
        otro = Emp.create({'name': 'ACCESO NO', 'registration_number': 'S-9102'})
        acceso = self.env['mrp.rollo.acceso'].search([('clave', '=', 'juntar_tramos')])
        self.assertEqual(Emp._qb_operador_requerido('9102', 'juntar_tramos'), otro)  # sin lista: cualquiera
        acceso.employee_ids = permitido
        self.assertEqual(Emp._qb_operador_requerido('9101', 'juntar_tramos'), permitido)
        with self.assertRaises(UserError):
            Emp._qb_operador_requerido('9102', 'juntar_tramos')
        self.assertEqual(Emp._qb_operador_requerido('9102', 'inspeccion'), otro)  # otro botón, sin lista
