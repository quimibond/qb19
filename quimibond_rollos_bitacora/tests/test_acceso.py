# -*- coding: utf-8 -*-
from unittest.mock import patch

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

    def test_03_el_acceso_se_valida_al_teclear_el_numero(self):
        """3.31.2: el aviso sale al teclear el número en todos los asistentes con botón, sin esperar a registrar."""
        Emp = self.env['hr.employee']
        permitido = Emp.create({'name': 'ACCESO SI'})
        otro = Emp.create({'name': 'ACCESO NO'})
        mapa = {'9111': permitido, '9112': otro}

        def buscar(modelo, numero):  # la referencia de nómina no existe en el sandbox: se simula la búsqueda por número
            return mapa.get((numero or '').strip(), modelo.browse())

        patcher = patch.object(type(Emp), '_qb_operador', buscar)
        patcher.start()
        self.addCleanup(patcher.stop)
        asistentes = ['rollo.pesaje.rama.wizard', 'rollo.desperdicio.rama.wizard', 'rollo.inspeccion.estacion.wizard',
                      'rollo.inspeccion.wizard', 'rollo.tramos.juntar.wizard', 'rollo.empaque.clasificacion.wizard',
                      'rollo.liberacion.lab.wizard']
        for modelo in asistentes:
            clave = self.env[modelo].clave_acceso
            self.assertTrue(clave, modelo)
            acceso = self.env['mrp.rollo.acceso'].search([('clave', '=', clave)])
            # Sin lista: cualquiera entra y el número se conserva.
            acceso.employee_ids = False
            libre = self.env[modelo].new({'empleado_numero': '9112'})
            self.assertFalse(libre._onchange_empleado_numero_acceso(), modelo)
            self.assertEqual(libre.empleado_numero, '9112', modelo)
            # Con lista: el que no está recibe el aviso y el número se limpia; el de la lista pasa.
            acceso.employee_ids = permitido
            no = self.env[modelo].new({'empleado_numero': '9112'})
            res = no._onchange_empleado_numero_acceso()
            self.assertIn('warning', res or {}, modelo)
            self.assertIn('ACCESO NO', res['warning']['message'], modelo)
            self.assertFalse(no.empleado_numero, modelo)
            si = self.env[modelo].new({'empleado_numero': '9111'})
            self.assertFalse(si._onchange_empleado_numero_acceso(), modelo)
            self.assertEqual(si.empleado_numero, '9111', modelo)
            # Un número que no existe tampoco entra a un botón con lista.
            fantasma = self.env[modelo].new({'empleado_numero': '987654'})
            self.assertIn('warning', fantasma._onchange_empleado_numero_acceso() or {}, modelo)
