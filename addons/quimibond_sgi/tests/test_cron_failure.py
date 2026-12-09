# -*- coding: utf-8 -*-
"""57.207.0 — las fallas de los procesos automáticos quedan en
``sgi.cron.failure``: una fila por proceso, registro y tipo de error; se
archivan solas cuando ya no se repiten y avisan al Administrador del SGI."""

from datetime import timedelta
from unittest.mock import patch

from odoo import fields
from odoo.tests import TransactionCase, new_test_user, tagged
from odoo.tools import mute_logger

CRON_LOGGER = 'odoo.addons.quimibond_sgi.models.sgi_cron'


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestCronFailure(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.Cron = cls.env['sgi.cron']
        cls.Failure = cls.env['sgi.cron.failure']
        cls.partner = cls.env['res.partner'].create({'name': 'Registro que falla'})

    def _boom(self, *_args):
        raise ValueError("campo inventado no existe")

    def _rows(self, label):
        return self.Failure.with_context(active_test=False).search([('name', '=', label)])

    @mute_logger(CRON_LOGGER)
    def test_01_un_paso_que_falla_queda_registrado(self):
        self.assertFalse(self.Cron._sgi_step("paso de prueba ZCF", self._boom))
        row = self._rows("paso de prueba ZCF")
        self.assertEqual(len(row), 1)
        self.assertEqual(row.count, 1)
        self.assertIn("ValueError", row.error)
        self.assertIn("campo inventado", row.error)
        self.assertIn("Traceback", row.detail)
        # La misma falla otra noche suma a la misma fila.
        self.Cron._sgi_step("paso de prueba ZCF", self._boom)
        self.assertEqual(self._rows("paso de prueba ZCF").count, 2)
        # Un paso que corre bien no deja nada.
        self.assertTrue(self.Cron._sgi_step("paso sano ZCF", lambda: None))
        self.assertFalse(self._rows("paso sano ZCF"))

    @mute_logger(CRON_LOGGER)
    def test_02_falla_por_registro(self):
        other = self.env['res.partner'].create({'name': 'Registro sano'})
        failures = self.Cron._sgi_for_each(
            self.partner | other, lambda p: self._boom() if p == self.partner else None, "recorrido ZCF")
        self.assertEqual(failures, 1)
        row = self._rows("recorrido ZCF")
        self.assertEqual(len(row), 1)
        self.assertEqual((row.res_model, row.res_id), ('res.partner', self.partner.id))
        self.assertEqual(row.record_name, 'Registro que falla')
        self.assertEqual(row.action_open_record()['res_id'], self.partner.id)

    @mute_logger(CRON_LOGGER)
    def test_03_se_archiva_sola_y_se_reabre(self):
        self.Cron._sgi_step("paso viejo ZCF", self._boom)
        row = self._rows("paso viejo ZCF")
        row.last_seen = fields.Datetime.now() - timedelta(days=10)
        self.Failure._sgi_archive_quiet()
        self.assertFalse(row.active, "Diez días sin repetirse: ya no es una falla abierta.")
        self.Cron._sgi_step("paso viejo ZCF", self._boom)
        self.assertTrue(row.active, "Si vuelve a fallar, la misma fila se abre otra vez.")
        self.assertEqual(row.count, 2)

    @mute_logger(CRON_LOGGER)
    def test_04_aviso_al_administrador_y_cierre(self):
        self.Failure.search([]).write({'active': False})
        admin = new_test_user(self.env, login='zcf_admin', groups='quimibond_sgi.group_sgi_admin')
        Activity = self.env['mail.activity'].with_context(active_test=False)
        domain = [('res_model', '=', 'sgi.cron.failure'), ('sgi_cron_kind', '=', 'fallas_automaticas')]
        self.Cron._sgi_step("paso con aviso ZCF", self._boom)
        self.assertEqual(self.Failure._sgi_notice(), 1)
        notice = Activity.search(domain + [('sgi_episode_closed', '=', False)])
        self.assertEqual(len(notice), 1)
        admins = self.env.ref('quimibond_sgi.group_sgi_admin').user_ids.filtered('active').sorted('id')
        self.assertIn(admin, admins)
        self.assertEqual(notice.user_id, admins[:1], "Le llega al Administrador del SGI.")
        self.assertIn("1", notice.summary)
        self.assertIn("paso con aviso ZCF", notice.note)
        # Correrlo otra vez el mismo día no duplica el aviso.
        self.Failure._sgi_notice()
        self.assertEqual(len(Activity.search(domain + [('sgi_episode_closed', '=', False)])), 1)
        # Sin fallas abiertas, el aviso se cierra solo.
        self.Failure.search([]).write({'active': False})
        self.assertEqual(self.Failure._sgi_notice(), 0)
        self.assertFalse(Activity.search(domain + [('sgi_episode_closed', '=', False)]))

    @mute_logger(CRON_LOGGER)
    def test_06_sin_administrador_del_sgi_el_aviso_no_se_pierde(self):
        """En una base sin Administrador del SGI ni Jefe MAST (el build de la rama, 9-dic-2026) el
        aviso no tenía a quién llegarle y no se creaba."""
        self.Failure.search([]).write({'active': False})
        system = self.env.ref('base.group_system')
        SgiCron = type(self.env['sgi.cron'])
        real = SgiCron._sgi_first_user_id
        self.Cron._sgi_step("paso sin destinatario ZCF", self._boom)
        with patch.object(SgiCron, '_sgi_first_user_id',
                          lambda cron, group: real(cron, group) if group == system else False), \
                patch.object(SgiCron, '_sgi_manager_user_id', lambda cron: False):
            self.Failure._sgi_notice()
        notice = self.env['mail.activity'].search([
            ('res_model', '=', 'sgi.cron.failure'), ('sgi_cron_kind', '=', 'fallas_automaticas')])
        self.assertEqual(len(notice), 1)
        self.assertTrue(notice.user_id.has_group('base.group_system'))

    @mute_logger(CRON_LOGGER)
    def test_05_formula_que_ya_no_se_puede_calcular(self):
        """Un campo que desaparece del modelo (VE-03, diciembre 2026) se ve en la revisión diaria,
        no hasta que alguien abre el indicador."""
        term = self.env['sgi.indicator.term'].search([('indicator_id.active', '=', True)], limit=1)
        if not term:
            self.skipTest("La base no tiene indicadores con fórmula.")
        indicator = term.indicator_id
        self.env.cr.execute("UPDATE sgi_indicator_term SET domain = %s WHERE id = %s",
                            ("[('campo_que_ya_no_existe_zcf', '=', 1)]", term.id))
        term.invalidate_recordset(['domain'])
        self.assertGreaterEqual(self.Failure._sgi_check_references(), 1)
        row = self.Failure.search([('res_model', '=', 'sgi.indicator'), ('res_id', '=', indicator.id)])
        self.assertTrue(row)
        self.assertIn("campo_que_ya_no_existe_zcf", row[0].error)
