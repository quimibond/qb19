# -*- coding: utf-8 -*-
from odoo.exceptions import UserError
from odoo.tests import TransactionCase, new_test_user, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestSignElearning(TransactionCase):
    """Integraciones Sign/eLearning y digest semanal (v19.0.26.0.0)."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.employee = cls.env['hr.employee'].create({'name': "Empleado Curso"})
        cls.user = cls.env['res.users'].create({
            'name': "Empleado Curso",
            'login': 'empleado.curso@test.local',
            'email': 'empleado.curso@test.local',
        })
        cls.employee.user_id = cls.user

    def test_send_sign_requests_without_pending(self):
        """56.18.0: ya no hace falta plantilla hecha a mano; sin acuses
        pendientes solo avisa. Enviar a firma es solo de MAST."""
        doc = self.env['documents.document'].create({
            'name': "Procedimiento de prueba Sign",
            'type': 'binary',
            'sgi_is_controlled': True,
            'sgi_doc_type': 'procedimiento',
            'sgi_code': 'P-G99',
            # Vigente: los acuses se mandan a firmar sobre la revisión vigente
            # y un controlado vigente lo lee cualquier usuario interno
            # (_sgi_share_controlled, 56.7.0). En Odoo 19 Documentos da el
            # acceso por documento: en la corrida real (build 38916808) el
            # Jefe MAST de la prueba no leía el borrador ajeno sin carpeta, así
            # que tampoco habría podido abrirlo para apretar el botón.
            'sgi_state': 'vigente',
        })
        if 'access_internal' in doc._fields:
            self.assertEqual(doc.access_internal, 'view')
        # Lo llama el Jefe MAST (candado del método, 56.28.0): el env de la
        # prueba es OdooBot, que no está en el grupo.
        mast = new_test_user(self.env, login='zs_sign_mast',
                             groups='base.group_user,quimibond_sgi.group_sgi_manager')
        result = doc.with_user(mast).action_sgi_send_sign_requests()
        self.assertEqual(result['params']['type'], 'info')
        with self.assertRaises(UserError):
            doc.with_user(self.user).action_sgi_send_sign_requests()

    def test_sync_crons_run_empty(self):
        """El cron de sincronización corre sin datos sin tronar (el patrón
        _sgi_step aísla cada paso). El digest viejo se retiró en 57.7.0
        (D-14): ver test_weekly_overdue."""
        cron = self.env['sgi.cron']
        self.assertTrue(cron.cron_sign_elearning_sync())

    def test_employee_lookup_and_skill_grant(self):
        """El mapeo curso→competencia resuelve al empleado por su usuario y
        el upsert crea la competencia (y nunca la baja de nivel)."""
        skill_type = self.env['hr.skill.type'].create({'name': "SGI Test"})
        level_low = self.env['hr.skill.level'].create({
            'name': "Básico", 'level_progress': 30,
            'skill_type_id': skill_type.id})
        level_high = self.env['hr.skill.level'].create({
            'name': "Avanzado", 'level_progress': 80,
            'skill_type_id': skill_type.id})
        skill = self.env['hr.skill'].create({
            'name': "Curso SGI Test", 'skill_type_id': skill_type.id})
        channel = self.env['slide.channel'].sudo().create({
            'name': "Curso de prueba SGI",
            'channel_type': 'training',
            'sgi_skill_id': skill.id,
            'sgi_skill_level_id': level_high.id,
        })
        found = channel._sgi_employee_for_partner(self.user.partner_id)
        self.assertEqual(found, self.employee)

        # Upsert directo (el estado «terminado» del asistente lo produce
        # website_slides; aquí se prueba la lógica de otorgamiento).
        Skill = self.env['hr.employee.skill'].sudo()
        Skill.create({
            'employee_id': self.employee.id,
            'skill_id': skill.id,
            'skill_type_id': skill_type.id,
            'skill_level_id': level_low.id,
        })
        current = Skill.search([
            ('employee_id', '=', self.employee.id),
            ('skill_id', '=', skill.id)], limit=1)
        self.assertEqual(current.skill_level_id, level_low)
        # Sin asistentes terminados el sync no toca nada.
        self.env['slide.channel']._sgi_sync_completions()
        current = Skill.search([
            ('employee_id', '=', self.employee.id),
            ('skill_id', '=', skill.id)], limit=1)
        self.assertEqual(current.skill_level_id, level_low)
