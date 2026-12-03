# -*- coding: utf-8 -*-
from datetime import date

from odoo.exceptions import UserError
from odoo.tests import tagged

from .common import PedimentoCommon


@tagged('post_install', '-at_install')
class TestModalidadYRequerimiento(PedimentoCommon):

    def _tipos(self, ped):
        return set(ped.documento_ids.tipo_id.ids)

    def test_muestras_no_piden_encomienda_ni_318(self):
        encomienda = self.env.ref('qb_pedimento.doc_carta_encomienda')
        c318 = self.env.ref('qb_pedimento.doc_carta_318')
        normal = self._pedimento()
        self.assertEqual(normal.modalidad_id, self.env.ref('qb_pedimento.modalidad_comercial'))
        self.assertTrue({encomienda.id, c318.id} <= self._tipos(normal))
        muestras = self._pedimento(modalidad_id=self.env.ref('qb_pedimento.modalidad_muestras').id)
        self.assertFalse({encomienda.id, c318.id} & self._tipos(muestras))
        # Cambiar a muestras quita los vacíos; volver a comercial los repone.
        normal.modalidad_id = self.env.ref('qb_pedimento.modalidad_muestras')
        self.assertFalse({encomienda.id, c318.id} & self._tipos(normal))
        normal.modalidad_id = self.env.ref('qb_pedimento.modalidad_comercial')
        self.assertTrue({encomienda.id, c318.id} <= self._tipos(normal))

    def test_requerimiento_bloquea_cierre_y_deja_actividad(self):
        ped = self._pedimento(numero='26 16 3774 6000206')
        ped.action_despachado()
        ped.action_entregado()
        self._completar_documentos(ped)
        ped.cuenta_gastos_total = 1000.0
        req = self.env['qb.pedimento.requerimiento'].create({
            'pedimento_id': ped.id, 'autoridad': 'se', 'motivo': 'Falta aviso automático',
            'documentos_solicitados': 'Aviso automático de importación', 'fecha_limite': date(2099, 1, 15),
            'user_id': self.logistica.id})
        self.assertEqual(ped.requerimientos_pendientes, 1)
        actividad = ped.activity_ids.filtered(lambda a: a.summary.startswith('[Requerimiento]'))
        self.assertEqual(actividad.user_id, self.logistica)
        self.assertEqual(actividad.date_deadline, date(2099, 1, 15))
        with self.assertRaisesRegex(UserError, 'requerimiento'):
            ped.action_cerrar()
        req.state = 'contestado'
        self.assertFalse(ped.activity_ids.filtered(lambda a: a.summary.startswith('[Requerimiento]')))
        with self.assertRaisesRegex(UserError, 'requerimiento'):
            ped.action_cerrar()
        req.state = 'resuelto'
        self.assertEqual(ped.requerimientos_pendientes, 0)
        ped.action_cerrar()
        self.assertEqual(ped.state, 'cerrado')

    def test_importacion_del_cliente_solo_si_la_manda(self):
        tipo = self.env.ref('qb_pedimento.doc_importacion_cliente')
        shawmut = self.env['res.partner'].create({
            'name': 'SHAWMUT LLC', 'is_company': True, 'qb_pedimento_virtual': True})
        self.cliente_virtual.qb_pedimento_importacion_cliente = True
        base = {'operacion': 'exportacion', 'clave_id': self.clave_v1.id}
        lear = self._pedimento(partner_id=self.cliente_virtual.id, **base)
        sin = self._pedimento(partner_id=shawmut.id, **base)
        a1 = self._pedimento(partner_id=self.cliente_virtual.id, operacion='exportacion', clave_id=self.clave_a1.id)
        self.assertIn(tipo, lear.documento_ids.tipo_id)
        self.assertNotIn(tipo, sin.documento_ids.tipo_id)
        self.assertNotIn(tipo, a1.documento_ids.tipo_id)
        # Cambiar el cliente rehace el checklist.
        sin.partner_id = self.cliente_virtual
        self.assertIn(tipo, sin.documento_ids.tipo_id)
        lear.numero_importacion_cliente = '26071612-6016485'
        self.assertEqual(lear.numero_importacion_cliente, '26 07 1612 6016485')
        self.assertEqual(self.env['qb.pedimento'].name_search('6016485')[0][0], lear.id)
