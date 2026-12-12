# -*- coding: utf-8 -*-
from unittest.mock import patch

from odoo import Command
from odoo.exceptions import UserError
from odoo.tests import tagged
from odoo.tests.common import TransactionCase

from odoo.addons.quimibond_rollos_bitacora.models.mrp_operacion_permiso import MrpOperacionPermiso


@tagged('post_install', '-at_install', 'quimibond_rollos_bitacora')
class TestPermisosOperaciones(TransactionCase):
    """3.35.0 (pruebas en piso, 2026-12-11): control por empleado de iniciar, pausar y terminar operaciones."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        kg = cls.env.ref('uom.product_uom_kgm')
        cls.prod = cls.env['product.product'].create({
            'name': 'IOPERACION TEST', 'default_code': 'IOPTEST', 'type': 'consu', 'uom_id': kg.id})
        bom = cls.env['mrp.bom'].create({
            'product_tmpl_id': cls.prod.product_tmpl_id.id, 'product_qty': 1, 'product_uom_id': kg.id})
        cls.orden = cls.env['mrp.production'].create({'product_id': cls.prod.id, 'product_qty': 10, 'bom_id': bom.id})
        cls.centro1 = cls.env['mrp.workcenter'].create({'name': 'CENTRO OP 1', 'code': 'COP1'})
        cls.centro2 = cls.env['mrp.workcenter'].create({'name': 'CENTRO OP 2', 'code': 'COP2'})
        cls.wo1 = cls.env['mrp.workorder'].create({
            'name': 'OP 1', 'production_id': cls.orden.id, 'workcenter_id': cls.centro1.id})
        cls.wo2 = cls.env['mrp.workorder'].create({
            'name': 'OP 2', 'production_id': cls.orden.id, 'workcenter_id': cls.centro2.id})
        cls.piso = cls.env['res.users'].create({
            'name': 'PISO COMPARTIDO', 'login': 'piso_op_test',
            'group_ids': [Command.set([cls.env.ref('base.group_user').id, cls.env.ref('mrp.group_mrp_user').id])]})
        cls.otro_usuario = cls.env['res.users'].create({
            'name': 'OTRO USUARIO', 'login': 'otro_op_test',
            'group_ids': [Command.set([cls.env.ref('base.group_user').id, cls.env.ref('mrp.group_mrp_user').id])]})
        Emp = cls.env['hr.employee']
        cls.ana = Emp.create({'name': 'ANA OPERADORA'})
        cls.beto = Emp.create({'name': 'BETO OPERADOR'})
        cls.sin_centros = Emp.create({'name': 'CARLOS SIN CENTROS'})
        cls.empleados = {'1': cls.ana, '2': cls.beto, '3': cls.sin_centros}
        cls.Permiso = cls.env['mrp.operacion.permiso']

    def setUp(self):
        super().setUp()
        patcher = patch.object(
            type(self.env['hr.employee']), '_qb_operador',
            lambda modelo, numero: self.empleados.get((numero or '').strip(), self.env['hr.employee']))
        patcher.start()
        self.addCleanup(patcher.stop)

    def _permiso(self, clave):
        return self.Permiso.search([('clave', '=', clave)])

    def _configurar(self):
        """Piso compartido autorizado en las tres acciones; Ana en el centro 1, Beto en todos, Carlos sin centros."""
        for clave in ('iniciar', 'pausar', 'terminar'):
            permiso = self._permiso(clave)
            permiso.user_ids = self.piso
            permiso.linea_ids = [
                Command.create({'employee_id': self.ana.id, 'workcenter_ids': [Command.set([self.centro1.id])]}),
                Command.create({'employee_id': self.beto.id, 'todos_centros': True}),
                Command.create({'employee_id': self.sin_centros.id}),
            ]
        self.env['ir.config_parameter'].sudo().set_param('quimibond_rollos_bitacora.control_operaciones', '1')

    def _wizard(self, wo, accion, numero, usuario=None):
        usuario = usuario or self.piso
        return self.env['mrp.operacion.wizard'].with_user(usuario).create(
            {'workorder_id': wo.id, 'accion': accion, 'empleado_numero': numero})

    def test_01_tres_registros_y_apagado_por_defecto(self):
        self.assertEqual(set(self.Permiso.search([]).mapped('clave')), {'iniciar', 'pausar', 'terminar'})
        self.assertFalse(self.Permiso._control_activo())
        self.assertFalse(self.wo1.with_user(self.piso).control_operacion)

    def test_02_bloquea_la_llamada_directa_de_la_interfaz(self):
        self._configurar()
        wo = self.wo1.with_user(self.piso)
        self.assertTrue(wo.control_operacion)
        with patch.object(MrpOperacionPermiso, '_llamada_directa_ui', return_value=True):
            for metodo in ('button_start', 'button_pending', 'button_finish'):
                with self.assertRaises(UserError, msg=metodo):
                    getattr(wo, metodo)()
            # Con el asistente (contexto) y las llamadas internas de Odoo sí se puede.
            wo.with_context(qb_op_ok=True).button_start()
        self.assertEqual(self.wo1.state, 'progress')

    def test_03_llamada_interna_no_se_bloquea(self):
        self._configurar()
        # Sin petición HTTP de la interfaz (producir, cambios de centro, scripts) no se bloquea.
        self.wo1.with_user(self.piso).button_start()
        self.assertEqual(self.wo1.state, 'progress')

    def test_04_interfaz_detecta_solo_el_metodo_directo(self):
        class Req:
            httprequest = object()

            def __init__(self, params):
                self.params = params
        metodos = ('button_start', 'button_pending', 'button_finish')
        with patch('odoo.http.request', Req({'model': 'mrp.workorder', 'method': 'button_finish'})):
            self.assertTrue(self.Permiso._llamada_directa_ui('mrp.workorder', metodos))
        with patch('odoo.http.request', Req({'model': 'mrp.production', 'method': 'button_mark_done'})):
            self.assertFalse(self.Permiso._llamada_directa_ui('mrp.workorder', metodos))
        accion = {'model': 'ir.actions.server', 'method': 'run',
                  'kwargs': {'context': {'active_model': 'mrp.workorder'}}}
        with patch('odoo.http.request', Req(accion)):
            self.assertTrue(self.Permiso._llamada_directa_ui('mrp.workorder', metodos))
        accion['kwargs']['context']['active_model'] = 'sale.order'
        with patch('odoo.http.request', Req(accion)):
            self.assertFalse(self.Permiso._llamada_directa_ui('mrp.workorder', metodos))

    def test_05_wizard_valida_usuario_empleado_y_centro(self):
        self._configurar()
        # Usuario de Odoo que no está en la lista.
        with self.assertRaises(UserError):
            self._wizard(self.wo1, 'iniciar', '1', self.otro_usuario).action_confirmar()
        # Número que no existe, o empleado sin centros ni «todos»: no autoriza nada.
        with self.assertRaises(UserError):
            self._wizard(self.wo1, 'iniciar', '99').action_confirmar()
        with self.assertRaises(UserError):
            self._wizard(self.wo1, 'iniciar', '3').action_confirmar()
        # Ana solo tiene el centro 1.
        with self.assertRaises(UserError):
            self._wizard(self.wo2, 'iniciar', '1').action_confirmar()
        self.assertNotEqual(self.wo2.state, 'progress')

    def test_06_iniciar_pausar_terminar_con_empleados_distintos(self):
        self._configurar()
        self._wizard(self.wo1, 'iniciar', '1').action_confirmar()
        self.assertEqual(self.wo1.state, 'progress')
        tiempos = self.wo1.time_ids
        self.assertEqual(tiempos.mapped('qb_empleado_inicio_id'), self.ana)
        # Pausa Beto (todos los centros): basta con tener el permiso, no hace falta ser quien inició.
        self._wizard(self.wo1, 'pausar', '2').action_confirmar()
        cerrado = self.wo1.time_ids.filtered('date_end')
        self.assertTrue(cerrado)
        self.assertEqual(cerrado.mapped('qb_empleado_fin_id'), self.beto)
        self._wizard(self.wo1, 'iniciar', '2').action_confirmar()
        self._wizard(self.wo1, 'terminar', '1').action_confirmar()
        self.assertEqual(self.wo1.state, 'done')
        textos = ' '.join(self.orden.message_ids.mapped('body'))
        self.assertIn('ANA OPERADORA', textos)
        self.assertIn('BETO OPERADOR', textos)

    def test_07_permisos_por_accion(self):
        self._configurar()
        # Ana pierde el permiso de terminar: puede iniciar pero no terminar.
        self._permiso('terminar').linea_ids.filtered(lambda l: l.employee_id == self.ana).unlink()
        self._wizard(self.wo1, 'iniciar', '1').action_confirmar()
        with self.assertRaises(UserError):
            self._wizard(self.wo1, 'terminar', '1').action_confirmar()
        self.assertEqual(self.wo1.state, 'progress')

    def test_08_administrador_sin_control(self):
        self._configurar()
        admin = self.env['res.users'].create({
            'name': 'ADMIN MRP OP', 'login': 'admin_op_test',
            'group_ids': [Command.set([self.env.ref('base.group_user').id, self.env.ref('mrp.group_mrp_manager').id])]})
        self.assertFalse(self.wo1.with_user(admin).control_operacion)
        # Llamada directa permitida y asistente sin número.
        with patch.object(MrpOperacionPermiso, '_llamada_directa_ui', return_value=True):
            self.wo1.with_user(admin).button_start()
        self.assertEqual(self.wo1.state, 'progress')
        self._wizard(self.wo1, 'pausar', False, admin).action_confirmar()
        self.assertIn('administrador', ' '.join(self.orden.message_ids.mapped('body')))

    def test_09_sin_control_encendido_todo_como_antes(self):
        for clave in ('iniciar', 'pausar', 'terminar'):
            self._permiso(clave).user_ids = False
        with patch.object(MrpOperacionPermiso, '_llamada_directa_ui', return_value=True):
            self.wo1.with_user(self.piso).button_start()
            self.wo1.with_user(self.piso).button_pending()
        self.assertEqual(self.wo1.state, 'progress')

    def test_10_producir_termina_operaciones_sin_bloqueo(self):
        """Producir (cierre de la orden) llama a button_finish por dentro: no se controla."""
        self._configurar()
        self.wo1.with_user(self.piso).button_start()
        with patch.object(MrpOperacionPermiso, '_llamada_directa_ui', return_value=False):
            self.wo1.with_user(self.piso).button_finish()
        self.assertEqual(self.wo1.state, 'done')
