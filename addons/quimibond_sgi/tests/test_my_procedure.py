# -*- coding: utf-8 -*-
"""«Mi procedimiento» por puesto: secciones por cadencia real, detalle solo
de lo que ejecuta o aprueba, lista corta de participa / se entera,
escalamientos, huella de contenido, PDF archivado como documento controlado
del puesto y acuses que se renuevan con cada revisión."""
from odoo.exceptions import UserError
from odoo.tests import TransactionCase, tagged, new_test_user

from .common_exec import sgi_exec_start_open
from .common_calendar import sgi_test_calendar
from .common_documents import sgi_hide_real_documents


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestMyProcedure(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        sgi_exec_start_open(cls.env)
        sgi_hide_real_documents(cls.env)
        sgi_test_calendar(cls.env)
        # 57.66.0: publicar sin firma en Sign (la firma se prueba en
        # test_my_procedure_sign, con PDF de verdad). Si la base tiene
        # «Mi procedimiento con firma» encendido, publicar arma la hoja de
        # firmas con PyPDF2 y en modo prueba Odoo entrega HTML en vez de PDF
        # («EOF marker not found»).
        cls.env['ir.config_parameter'].sudo().set_param('quimibond_sgi.mp_sign_required', 'False')
        Job = cls.env['hr.job']
        cls.job = Job.create({'name': 'PLANEADOR PRUEBA MP'})
        cls.job_boss = Job.create({'name': 'GERENTE PRUEBA MP'})
        cls.job_other = Job.create({'name': 'OTRO PUESTO MP'})
        cls.family = cls.env['sgi.job.family'].create({
            'code': 'FAM-MP', 'name': 'Familia MP', 'job_ids': [(6, 0, cls.job.ids)]})
        cls.user_emp = new_test_user(cls.env, login='mp_emp',
                                     groups='base.group_user,quimibond_sgi.group_sgi_user')
        cls.manager = new_test_user(cls.env, login='mp_manager',
                                    groups='base.group_user,quimibond_sgi.group_sgi_manager')
        cls.emp1 = cls.env['hr.employee'].create({
            'name': 'Emp MP Uno', 'job_id': cls.job.id, 'user_id': cls.user_emp.id})
        cls.emp2 = cls.env['hr.employee'].create({'name': 'Emp MP Dos', 'job_id': cls.job.id})
        cls.Process = cls.env['sgi.process']
        cls.Activity = cls.env['sgi.process.activity']
        cls.p_a = cls.Process.create({'code': 'MPA', 'name': 'Proceso A MP'})
        cls.p_b = cls.Process.create({'code': 'MPB', 'name': 'Proceso B MP'})

        def act(process, name, roles, **vals):
            return cls.Activity.create(dict({
                'process_id': process.id, 'name': name,
                'role_ids': [(0, 0, r) for r in roles],
            }, **vals))

        # Semanal, vence viernes; ejecuta el puesto; escala al gerente a los 2 días.
        cls.a_weekly_fri = act(cls.p_b, 'Programa semanal', [
            {'role': 'ejecuta', 'job_id': cls.job.id},
            {'role': 'escala', 'job_id': cls.job_boss.id, 'after_days': 2},
        ], measure_cadence='semanal', due_weekday='4',
            done_criteria='El programa está publicado', on_fail='Avisar a Ventas')
        # Semanal, vence lunes; llega por la familia.
        cls.a_weekly_mon = act(cls.p_a, 'Revisar pedidos', [
            {'role': 'ejecuta', 'target_type': 'family', 'family_id': cls.family.id},
        ], measure_cadence='semanal', due_weekday='0')
        # Mensual, día hábil 3; el puesto solo aprueba.
        cls.a_monthly = act(cls.p_a, 'Cerrar el mes', [
            {'role': 'ejecuta', 'job_id': cls.job_other.id},
            {'role': 'aprueba', 'job_id': cls.job.id},
        ], measure_cadence='mensual', due_business_day=3)
        # Trimestral sin agrupar con mensual.
        cls.a_quarterly = act(cls.p_a, 'Revisión trimestral', [
            {'role': 'ejecuta', 'job_id': cls.job.id},
        ], measure_cadence='trimestral')
        # Por evento; el puesto solo participa.
        cls.a_event = act(cls.p_b, 'Atender reclamación', [
            {'role': 'ejecuta', 'job_id': cls.job_other.id},
            {'role': 'participa', 'job_id': cls.job.id},
        ], measure_cadence='evento')
        # Otro puesto ejecuta y escala a este puesto.
        cls.a_received = act(cls.p_b, 'Embarcar', [
            {'role': 'ejecuta', 'job_id': cls.job_other.id},
            {'role': 'escala', 'job_id': cls.job.id, 'after_days': 1},
        ], measure_cadence='diaria')

    # Los calculados sin depends se cachean en la transacción: se invalidan
    # antes de leerlos de nuevo (en la interfaz cada petición recalcula).
    def _ack_state(self):
        self.emp1.invalidate_recordset(['sgi_my_procedure_ack_state'])
        return self.emp1.sgi_my_procedure_ack_state

    def _stale(self):
        self.job.invalidate_recordset(['sgi_my_procedure_doc_id', 'sgi_my_procedure_stale'])
        return self.job.sgi_my_procedure_stale

    # ------------------------------------------------------------------
    def test_01_secciones_por_cadencia_real_y_orden(self):
        data = self.job._sgi_my_procedure_data()
        labels = [s['label'] for s in data['sections']]
        self.assertEqual(labels, ['Semanal', 'Mensual', 'Trimestral'],
                         "Solo las cadencias con actividades, sin agrupar, en orden fijo.")
        weekly = data['sections'][0]['entries']
        self.assertEqual([e['name'] for e in weekly], ['Revisar pedidos', 'Programa semanal'],
                         "Dentro de la sección: por cuándo (lunes antes que viernes).")
        self.assertEqual(weekly[0]['when'], 'Cada lunes')
        self.assertEqual(weekly[1]['when'], 'Cada viernes')
        self.assertEqual(weekly[1]['escalates_to'], ['GERENTE PRUEBA MP (a los 2 días hábiles)'])
        monthly = data['sections'][1]['entries'][0]
        self.assertEqual(monthly['roles'], ['Aprueba'])
        self.assertEqual(monthly['when'], 'Día hábil 3 del mes')
        labels_in_parts = [label for label, _t in weekly[1]['parts']]
        self.assertIn('Terminada cuando', labels_in_parts)
        self.assertIn('Si no se puede', labels_in_parts)
        self.assertNotIn(None, labels_in_parts, "El «Vence cada…» sale en la columna, no repetido.")

    def test_02_lista_corta_y_escalamientos_recibidos(self):
        data = self.job._sgi_my_procedure_data()
        self.assertEqual([e['name'] for e in data['short']], ['Atender reclamación'])
        self.assertEqual(data['short'][0]['roles'], ['Participa'])
        self.assertEqual([e['name'] for e in data['received']], ['Embarcar'])
        self.assertEqual(data['received'][0]['from'], 'OTRO PUESTO MP')
        self.assertEqual(data['received'][0]['after_days'], 1)
        cover = data['cover']
        self.assertEqual(set(cover['employees']), {self.emp1, self.emp2})
        self.assertEqual([p.code for p in cover['processes']], ['MPA', 'MPB'])
        self.assertEqual(dict(cover['counts']),
                         {'Ejecuta': 3, 'Aprueba': 1, 'Participa': 1, 'Escala': 1})
        self.assertEqual(data['total'], 5)

    def test_03_huella_estable_y_sensible(self):
        first = self.job._sgi_my_procedure_data()['hash']
        self.assertEqual(first, self.job._sgi_my_procedure_data()['hash'], "Estable.")
        self.a_weekly_fri.done_criteria = 'Otro criterio'
        self.assertNotEqual(first, self.job._sgi_my_procedure_data()['hash'],
                            "Cambia lo que la persona debe hacer → cambia la huella.")

    def test_04_publicar_archiva_pdf_y_pide_acuses(self):
        job = self.job.with_user(self.manager)
        with self.assertRaises(UserError, msg="Solo el Jefe MAST publica."):
            self.job.with_user(self.user_emp).action_sgi_publish_my_procedure()
        job.action_sgi_publish_my_procedure()
        doc = self.job._sgi_my_procedure_current_doc()
        self.assertTrue(doc, "Queda un documento controlado vigente del puesto.")
        self.assertEqual(doc.sgi_code, 'MP-%03d' % self.job.id)
        self.assertEqual(doc.sgi_doc_type, 'mi_procedimiento')
        self.assertEqual(doc.sgi_revision, 0)
        self.assertTrue(doc.datas, "Trae el PDF.")
        self.assertEqual(doc.sgi_job_ids, self.job)
        self.assertEqual(set(doc.sgi_ack_ids.mapped('employee_id')), {self.emp1, self.emp2})
        self.assertTrue(all(a.state == 'pendiente' for a in doc.sgi_ack_ids))
        self.assertEqual(self._ack_state(), 'pendiente')
        # Sin cambios: no hay revisión nueva.
        job.action_sgi_publish_my_procedure()
        self.assertEqual(self.job._sgi_my_procedure_current_doc(), doc)
        self.assertFalse(self._stale())
        # El empleado firma.
        ack = doc.sgi_ack_ids.filtered(lambda a: a.employee_id == self.emp1)
        ack.with_user(self.user_emp).action_mark_read()
        self.assertEqual(self._ack_state(), 'leido')
        # Cambian las actividades → revisión nueva, la anterior obsoleta y
        # TODOS vuelven a quedar pendientes.
        self.a_weekly_fri.how_steps = 'Abrir el programa → publicar'
        self.assertTrue(self._stale())
        job.action_sgi_publish_my_procedure()
        new_doc = self.job._sgi_my_procedure_current_doc()
        self.assertNotEqual(new_doc, doc)
        self.assertEqual((new_doc.sgi_revision, doc.sgi_state), (1, 'obsoleto'))
        self.assertEqual(set(new_doc.sgi_ack_ids.mapped('employee_id')), {self.emp1, self.emp2})
        self.assertTrue(all(a.state == 'pendiente' for a in new_doc.sgi_ack_ids))
        self.assertEqual(self._ack_state(), 'pendiente')
        # 57.185.0: la revisión obsoleta ya no pide firma: su pendiente se
        # archiva (evidencia) y el firmado se queda como estaba.
        old_acks = doc.with_context(active_test=False).sgi_ack_ids
        self.assertEqual(old_acks.filtered(lambda a: a.employee_id == self.emp2).active, False)
        self.assertEqual(old_acks.filtered(lambda a: a.employee_id == self.emp1).mapped('active'), [True])
        self.assertFalse(self.env['sgi.document.ack'].search(
            [('document_id', '=', doc.id), ('state', '=', 'pendiente')]))

    def test_05_empleado_y_vista(self):
        # 57.8.0 (B-011): la vista de roles sin botón se retiró; se prueba
        # el mismo universo de roles del puesto.
        Role = self.env['sgi.activity.role']
        roles = Role.search(self.emp1._sgi_require_job()._sgi_roles_domain()
                            + [('activity_active', '=', True)])
        self.assertEqual(set(roles.activity_id),
                         {self.a_weekly_fri, self.a_weekly_mon, self.a_monthly,
                          self.a_quarterly, self.a_event, self.a_received},
                         "Todos los roles del puesto y de su familia, incluido el escalamiento.")
        self.assertEqual(roles.filtered(lambda r: r.activity_id == self.a_weekly_fri
                                        and r.role == 'ejecuta').activity_when, 'Cada viernes')
        # En una base nueva la compañía no tiene diseño de documento y, para
        # un administrador, Odoo devuelve primero el asistente «Configurar el
        # diseño» (sin report_name); en producción ya está configurado.
        report = self.emp1.with_context(discard_logo_check=True).action_sgi_print_my_procedure()
        self.assertEqual(report['report_name'], 'quimibond_sgi.report_my_procedure_document')
        no_job = self.env['hr.employee'].create({'name': 'Sin puesto MP'})
        with self.assertRaises(UserError):
            no_job.action_sgi_print_my_procedure()

    def test_06_mis_actividades_todos_los_roles(self):
        Activity = self.Activity.with_user(self.user_emp)
        view = self.env.ref('quimibond_sgi.sgi_process_activity_view_search')
        arch = Activity.get_view(view.id, 'search')['arch']
        self.assertIn("role_ids.job_id.employee_ids.user_id", arch)
        domain = ['|', '|', ('responsible_job_ids.employee_ids.user_id', '=', self.user_emp.id),
                  ('role_ids.job_id.employee_ids.user_id', '=', self.user_emp.id),
                  ('role_ids.family_id.job_ids.employee_ids.user_id', '=', self.user_emp.id)]
        mine = Activity.search(domain)
        self.assertIn(self.a_monthly, mine, "Aprueba: ahora sí aparece en «Mis actividades».")
        self.assertIn(self.a_event, mine, "Participa también.")
        self.assertIn(self.a_weekly_mon, mine, "Y lo que llega por la familia.")

    # ------------------------------------------------------------------
    # Pantalla (Inicio → Mi procedimiento)
    # ------------------------------------------------------------------
    def test_07_pantalla_nativa_actividades_y_botones(self):
        """La pantalla es un formulario con kanban y listas nativas: las
        actividades son roles con sus piezas como campos y botones de objeto
        (migas de pan), sin HTML."""
        # 57.166.0: un menú que el empleado ve («Ir a hacerlo» revisa el acceso).
        window = self.env['ir.actions.act_window'].create({'name': 'Prueba MP', 'res_model': 'res.partner'})
        menu = self.env['ir.ui.menu'].create({'name': 'AppMP07', 'action': 'ir.actions.act_window,%d' % window.id})
        self.a_weekly_fri.write({'odoo_menu_id': menu.id, 'how_steps': 'Abrir → publicar',
                                 'check_against': 'Pedidos confirmados'})
        self.a_weekly_fri.measure_state = 'verde'
        self.a_quarterly.measure_state = 'rojo'
        Wiz = self.env['sgi.my.procedure'].with_user(self.user_emp)
        action = Wiz.action_open_mine()
        wiz = Wiz.browse(action['res_id'])
        self.assertEqual((wiz.employee_id.id, wiz.job_id), (self.emp1.id, self.job))
        self.assertFalse(wiz.can_pick, "Sin equipo ni permisos: solo su puesto.")
        self.assertEqual(wiz.ack_state, 'sin_publicar')
        self.assertFalse('content' in wiz._fields, "Sin HTML servido.")
        # Ejecuta/aprueba, en orden de cadencia y cuándo.
        self.assertEqual(wiz.role_ids.mapped('activity_id'),
                         self.a_weekly_mon | self.a_weekly_fri | self.a_monthly | self.a_quarterly)
        self.assertEqual(wiz.role_ids.mapped('cadence'), ['semanal', 'semanal', 'mensual', 'trimestral'])
        fri = wiz.role_ids.filtered(lambda r: r.activity_id == self.a_weekly_fri)
        self.assertEqual(fri.activity_when, 'Cada viernes')
        self.assertEqual((fri.mp_status, fri.mp_how, fri.mp_check_against, fri.mp_done, fri.mp_on_fail),
                         ('al_dia', 'Abrir → publicar', 'Pedidos confirmados',
                          'El programa está publicado', 'Avisar a Ventas'))
        self.assertEqual(fri.mp_escalates, 'GERENTE PRUEBA MP (a los 2 días hábiles)')
        self.assertTrue(fri.mp_can_go)
        self.assertEqual(fri.action_mp_go()['type'], 'ir.actions.act_window', "Ir a hacerlo es una acción de ventana.")
        self.assertEqual(fri.action_open_activity()['res_id'], self.a_weekly_fri.id)
        quarterly = wiz.role_ids.filtered(lambda r: r.activity_id == self.a_weekly_mon)
        self.assertEqual(quarterly.activity_when, 'Cada lunes')
        self.assertEqual(wiz.role_ids.filtered(lambda r: r.activity_id == self.a_quarterly).mp_status, 'atrasada')
        self.assertEqual(wiz.role_ids.filtered(lambda r: r.activity_id == self.a_monthly).mp_status, 'sin_medir')
        self.assertEqual((wiz.late_count, wiz.ok_count, wiz.unmeasured_count), (1, 1, 2))
        # Participa / se entera y escalamientos que recibe.
        self.assertEqual(wiz.short_role_ids.mapped('activity_id'), self.a_event)
        self.assertEqual(wiz.received_role_ids.mapped('activity_id'), self.a_received)
        self.assertEqual(wiz.received_role_ids.after_days, 1)

    def test_08_pantalla_firma_contra_revision_vigente(self):
        Wiz = self.env['sgi.my.procedure'].with_user(self.user_emp)
        wiz = Wiz.browse(Wiz.action_open_mine()['res_id'])
        with self.assertRaises(UserError, msg="Sin revisión publicada no hay qué firmar."):
            wiz.action_sign()
        self.job.with_user(self.manager).action_sgi_publish_my_procedure()
        wiz = Wiz.browse(Wiz.action_open_mine()['res_id'])
        self.assertEqual(wiz.ack_state, 'pendiente')
        self.assertTrue(wiz.is_me)
        wiz.action_sign()
        wiz = Wiz.browse(Wiz.action_open_mine()['res_id'])
        self.assertEqual(wiz.ack_state, 'leido')
        doc = self.job._sgi_my_procedure_current_doc()
        ack = doc.sgi_ack_ids.filtered(lambda a: a.employee_id == self.emp1)
        self.assertEqual(ack.state, 'leido')
        # Otro no puede firmar por él.
        other_user = new_test_user(self.env, login='mp_other',
                                   groups='base.group_user,quimibond_sgi.group_sgi_user')
        self.emp2.user_id = other_user
        wiz2 = self.env['sgi.my.procedure'].with_user(other_user).create({'employee_id': self.emp1.id})
        with self.assertRaises(UserError):
            wiz2.action_sign()

    def test_09_pantalla_quien_ve_a_quien(self):
        boss_user = new_test_user(self.env, login='mp_boss',
                                  groups='base.group_user,quimibond_sgi.group_sgi_user')
        boss = self.env['hr.employee'].create({
            'name': 'Jefe MP', 'job_id': self.job_boss.id, 'user_id': boss_user.id})
        self.emp1.parent_id = boss
        Wiz = self.env['sgi.my.procedure'].with_user(boss_user)
        wiz = Wiz.browse(Wiz.action_open_mine()['res_id'])
        self.assertTrue(wiz.can_pick, "Un jefe elige entre su equipo.")
        self.assertIn(self.emp1.id, wiz.allowed_employee_ids.ids)
        self.assertNotIn(self.emp2.id, wiz.allowed_employee_ids.ids, "Emp Dos no le reporta.")
        self.assertIn(self.job, wiz.allowed_job_ids)
        # Dueño de proceso: ve a los puestos con rol en su proceso.
        owner_user = new_test_user(self.env, login='mp_owner',
                                   groups='base.group_user,quimibond_sgi.group_sgi_user')
        owner = self.env['hr.employee'].create({'name': 'Dueño MP', 'user_id': owner_user.id})
        self.p_b.owner_id = owner
        team = owner._sgi_mp_team_employees()
        self.assertIn(self.emp2, team, "Emp Dos ocupa un puesto con rol en Proceso B.")
        # Dirección de Operaciones: cualquiera (sin publicar).
        director = new_test_user(self.env, login='mp_director',
                                 groups='base.group_user,quimibond_sgi.group_sgi_director')
        wiz_d = self.env['sgi.my.procedure'].with_user(director).create({'employee_id': self.emp2.id})
        self.assertTrue(wiz_d.can_pick)
        self.assertIn(self.emp1.id, wiz_d.allowed_employee_ids.ids)
        # Administrador del SGI: cualquiera.
        admin = new_test_user(self.env, login='mp_admin',
                              groups='base.group_user,quimibond_sgi.group_sgi_admin')
        self.assertTrue(self.env['sgi.my.procedure'].with_user(admin).create(
            {'employee_id': self.emp1.id}).can_pick)
        # Jefe MAST: cualquiera.
        wiz_m = self.env['sgi.my.procedure'].with_user(self.manager).create({'employee_id': self.emp2.id})
        self.assertTrue(wiz_m.can_pick)
        self.assertTrue(wiz_m.can_publish)
        self.assertEqual(wiz_m.job_id, self.job)
        self.assertEqual(wiz_m.ack_state, 'sin_publicar')
        self.assertFalse(wiz_m.is_me)

    # ------------------------------------------------------------------
    # Correcciones CEO 2026-09-24 y bloques 1 y 2+6
    # ------------------------------------------------------------------
    def test_10_jefe_directo_estado_neutro_y_una_consulta(self):
        boss = self.env['hr.employee'].create({'name': 'Jefe Directo MP', 'job_id': self.job_boss.id})
        self.emp1.parent_id = boss
        Wiz = self.env['sgi.my.procedure'].with_user(self.user_emp)
        wiz = Wiz.browse(Wiz.action_open_mine()['res_id'])
        self.assertEqual(wiz.boss_id.id, boss.id, "El jefe directo del empleado, no el del departamento.")
        labels = dict(wiz.role_ids._fields['mp_status'].selection)
        self.assertEqual(labels['sin_medir'], 'Sin medición automática')
        acts = self.a_weekly_fri | self.a_quarterly | self.a_monthly
        self.a_weekly_fri.measure_state = 'verde'
        self.env['sgi.activity.week.stat'].create({
            'activity_id': self.a_quarterly.id, 'period_start': '2026-09-21', 'late_open_count': 2})
        status = self.env['hr.job']._sgi_mp_status_map(acts)
        self.assertEqual(status[self.a_weekly_fri][0], 'al_dia')
        # 57.177.0: el flujo atrasado es de la planta, no rojo de la persona.
        self.assertEqual(status[self.a_quarterly][:2], ('planta', "Atrasada en la planta"))
        self.assertEqual(status[self.a_monthly][0], 'sin_medir')

    def test_11_documentos_aplicables_y_mis_pendientes(self):
        doc = self.env['documents.document'].create({
            'name': 'IT de prueba MP', 'type': 'binary', 'sgi_is_controlled': True,
            'sgi_doc_type': 'instructivo', 'sgi_code': 'IT-P-C11-77', 'sgi_state': 'vigente',
            'sgi_job_ids': [(6, 0, [self.job.id])]})
        doc.action_generate_acks()
        action = self.env['sgi.action.line'].create({
            'name': 'Acción pendiente MP', 'responsible_id': self.user_emp.id,
            'date_commit': '2020-01-10', 'objective_id': self.env['sgi.objective'].create(
                {'name': 'Objetivo MP'}).id})
        indicator = self.env['sgi.indicator'].create({
            'code': 'ZMP-01', 'name': 'Indicador oficial MP', 'status': 'oficial',
            'responsible_id': self.user_emp.id, 'target_objective': 1.0, 'target_acceptable': 0.5})
        Wiz = self.env['sgi.my.procedure'].with_user(self.user_emp)
        wiz = Wiz.browse(Wiz.action_open_mine()['res_id'])
        self.assertIn(doc, wiz.document_ids)
        ack = wiz.ack_ids.filtered(lambda a: a.document_id == doc)
        self.assertEqual(ack.state, 'pendiente')
        self.assertEqual(wiz.pending_ack_count, 1)
        self.assertTrue(wiz.has_user)
        # 57.8.0 (I-022): las acciones se ven en Mis pendientes.
        self.assertIn(action, self.env['sgi.my.pending']._sgi_pending_records(self.user_emp)['accion'])
        self.assertEqual(action.state, 'vencida')
        self.assertIn(indicator, wiz.official_indicator_ids)
        # Sin usuario no hay pendientes que mostrar; los documentos del puesto sí.
        wiz2 = self.env['sgi.my.procedure'].with_user(self.manager).create({'employee_id': self.emp2.id})
        self.assertFalse(wiz2.has_user)
        self.assertIn(doc, wiz2.document_ids)

    def test_14_pdf_alineado_con_la_pantalla(self):
        """El PDF es el procedimiento de quien no tiene usuario: trae lo mismo
        que la pantalla (recibe con plazo, entrega, conforme a, instructivo y
        los documentos del puesto) y esas piezas entran en la huella."""
        first = self.job._sgi_my_procedure_data()['hash']
        deliverable = self.env['sgi.deliverable'].create({'name': 'Pedido confirmado MP'})
        out = self.env['sgi.deliverable'].create({'name': 'Programa publicado MP'})
        it = self.env['documents.document'].create({
            'name': 'IT-P-C11-78 Programar.pdf', 'type': 'binary', 'sgi_is_controlled': True,
            'sgi_doc_type': 'instructivo', 'sgi_code': 'IT-P-C11-78', 'sgi_state': 'vigente',
            'sgi_job_ids': [(6, 0, [self.job.id])]})
        self.a_weekly_fri.write({
            'input_ids': [(0, 0, {'deliverable_id': deliverable.id, 'max_days': 2})],
            'output_deliverable_ids': [(6, 0, out.ids)],
            'instruction_id': it.id,
        })
        data = self.job._sgi_my_procedure_data()
        self.assertNotEqual(first, data['hash'], "Recibe, entrega e instructivo son contenido.")
        self.assertEqual([d['code'] for d in data['documents']], ['IT-P-C11-78'])
        html = self.env['ir.actions.report']._render_qweb_html(
            'quimibond_sgi.report_my_procedure_document', self.job.ids)[0].decode()
        for text in ('Recibe:', 'Pedido confirmado MP', '2 días hábiles', 'Entrega:',
                     'Programa publicado MP', 'Instructivo:', 'IT-P-C11-78',
                     'Documentos que aplican a este puesto'):
            self.assertIn(text, html)

    def test_12_publicar_todos_revision_previa_y_cron(self):
        Job = self.env['hr.job'].with_user(self.manager)
        dup = self.env['hr.job'].create({'name': 'planeador  prueba mp'})
        bare_job = self.env['hr.job'].create({'name': 'PUESTO SIN ROLES MP'})
        loner = self.env['hr.employee'].create({'name': 'Solo MP', 'job_id': bare_job.id})
        empty_job = self.env['hr.job'].create({'name': 'PUESTO VACIO MP',
                                               'sgi_family_ids': [(4, self.family.id)]})
        check = self.env['hr.job']._sgi_my_procedure_precheck()
        self.assertTrue(any(self.job in g and dup in g for g in check['duplicates']),
                        "Mismo nombre normalizado = duplicado.")
        self.assertIn(loner, check['job_without_roles'])
        self.assertIn(empty_job, check['roles_without_people'])
        self.assertIn(self.job, self.env['hr.job']._sgi_my_procedure_jobs())
        self.assertNotIn(empty_job, self.env['hr.job']._sgi_my_procedure_jobs())
        with self.assertRaises(UserError):
            self.env['hr.job'].with_user(self.user_emp).action_sgi_publish_all_my_procedures()
        self.assertIn(self.job, self.env['hr.job']._sgi_my_procedure_stale_jobs())
        Job.action_sgi_publish_all_my_procedures()
        self.assertTrue(self.job._sgi_my_procedure_current_doc())
        self.assertNotIn(self.job, self.env['hr.job']._sgi_my_procedure_stale_jobs())
        # Cron semanal: sin puestos desactualizados no hace nada; con uno, agenda al Jefe MAST.
        self.env['sgi.cron'].cron_my_procedure_stale()
        self.a_weekly_fri.on_fail = 'Cambio para desactualizar'
        self.env['sgi.cron'].cron_my_procedure_stale()
        doc = self.job._sgi_my_procedure_current_doc()
        activities = self.env['mail.activity'].search([
            ('res_model', '=', 'documents.document'), ('summary', 'ilike', 'Mi procedimiento')])
        self.assertTrue(activities, "Aviso semanal a MAST sobre la revisión más reciente.")
        self.assertIn(doc.id, activities.mapped('res_id'))
        check_wiz = self.env['sgi.my.procedure.check'].with_user(self.manager).create({})
        self.assertIn(dup, check_wiz.duplicate_job_ids)
        self.assertIn(loner.id, check_wiz.job_without_roles_employee_ids.ids)
        self.assertIn(empty_job, check_wiz.roles_without_people_job_ids)
        self.assertGreaterEqual(check_wiz.ready_count, 1)

    def test_13_mi_equipo(self):
        """Mi equipo es una lista nativa (buscar, filtrar, agrupar) acotada al
        equipo, con las cifras de Mi procedimiento por persona y el botón
        «Ver su procedimiento»."""
        Public = self.env['hr.employee.public']
        # Sin equipo: la acción abre vacía, no truena.
        action = Public.with_user(self.user_emp).action_open_my_team()
        self.assertEqual(action['res_model'], 'hr.employee.public')
        self.assertEqual(action['domain'], [('id', 'in', [])])
        # Jefe directo: ve a su gente con atrasos y firmas.
        boss_user = new_test_user(self.env, login='mp_team_boss',
                                  groups='base.group_user,quimibond_sgi.group_sgi_user')
        boss = self.env['hr.employee'].create({
            'name': 'Jefe Equipo MP', 'job_id': self.job_boss.id, 'user_id': boss_user.id})
        self.emp1.parent_id = boss
        self.a_quarterly.measure_state = 'rojo'
        self.job.with_user(self.manager).action_sgi_publish_my_procedure()
        action = Public.with_user(boss_user).action_open_my_team()
        team = Public.with_user(boss_user).search(action['domain'])
        self.assertIn(self.emp1.id, team.ids)
        self.assertNotIn(self.emp2.id, team.ids, "No le reporta.")
        row = Public.with_user(boss_user).browse(self.emp1.id)
        self.assertEqual((row.sgi_mp_late, row.sgi_mp_acks_pending, row.sgi_mp_ack_state),
                         (1, 1, 'pendiente'))
        # Los filtros buscan sobre las cifras calculadas.
        self.assertIn(self.emp1.id, Public.with_user(boss_user).search(
            action['domain'] + [('sgi_mp_late', '>', 0)]).ids)
        self.assertIn(self.emp1.id, Public.with_user(boss_user).search(
            [('sgi_mp_ack_state', '=', 'pendiente')]).ids)
        # «Ver su procedimiento» abre la pantalla de esa persona; fuera del
        # equipo, no.
        opened = row.action_sgi_open_my_procedure()
        wiz = self.env['sgi.my.procedure'].browse(opened['res_id'])
        self.assertEqual(wiz.employee_id.id, self.emp1.id)
        # 56.1.1: el puesto sale del empleado (el jefe no es de RH y
        # hr.employee.public no le da job_id) y las listas son las mismas
        # que calcula la ficha del empleado.
        wiz = wiz.with_user(boss_user)
        self.assertEqual(wiz.job_id, self.job, "Puesto vacío al abrir desde Mi equipo.")
        self.assertEqual(wiz.role_ids, row.sgi_mp_role_ids)
        self.assertEqual(wiz.activity_count, len(row.sgi_mp_role_ids))
        self.assertTrue(wiz.activity_count)
        self.assertEqual(wiz.process_ids, row.sgi_mp_process_ids)
        self.assertEqual(wiz.document_ids, row.sgi_mp_document_ids)
        self.assertEqual(wiz.epp_required or False, row.sgi_mp_epp_text or False)
        # Un registro guardado sin puesto (como los anteriores a 56.1.1)
        # sigue mostrando las actividades del empleado.
        old = self.env['sgi.my.procedure'].create({'employee_id': self.emp1.id, 'job_id': False})
        self.assertEqual(old.role_ids, row.sgi_mp_role_ids)
        with self.assertRaises(UserError):
            Public.with_user(boss_user).browse(self.emp2.id).action_sgi_open_my_procedure()
        # Desde la ficha del empleado y la del puesto (MAST ve a cualquiera).
        opened = self.emp2.with_user(self.manager).action_sgi_open_my_procedure()
        self.assertEqual(self.env['sgi.my.procedure'].browse(opened['res_id']).employee_id.id, self.emp2.id)
        opened = self.job.with_user(self.manager).action_sgi_open_my_procedure()
        self.assertEqual(self.env['sgi.my.procedure'].browse(opened['res_id']).job_id, self.job)
        # Jefe MAST: todos.
        action = Public.with_user(self.manager).action_open_my_team()
        self.assertIn(self.emp2.id, Public.with_user(self.manager).search(action['domain']).ids)

    def test_15_pestana_en_la_ficha_del_empleado_y_del_puesto(self):
        """El procedimiento se ve donde vive la persona: pestaña nativa en
        hr.employee, hr.employee.public y hr.job con las mismas listas que la
        pantalla de Inicio, y la firma desde la ficha."""
        wiz = self.env['sgi.my.procedure'].with_user(self.user_emp).create(
            {'employee_id': self.emp1.id})
        # 56.7.0: en el empleado las listas están guardadas (orden del
        # modelo); la pantalla las reordena para leerlas.
        # La ficha hr.employee es de RH: en Odoo 19 quien no es de RH (el Jefe
        # MAST de la prueba) no lee hr.employee de otra persona, abre
        # hr.employee.public (se prueba abajo). La lee un usuario de RH.
        hr_user = new_test_user(self.env, login='mp_hr_ficha',
                                groups='base.group_user,hr.group_hr_user,quimibond_sgi.group_sgi_user')
        emp = self.emp1.with_user(hr_user)
        self.assertEqual(set(emp.sgi_mp_role_ids.ids), set(wiz.role_ids.ids))
        self.assertEqual(set(emp.sgi_mp_received_role_ids.ids), set(wiz.received_role_ids.ids))
        self.assertEqual(set(emp.sgi_mp_short_role_ids.ids), set(wiz.short_role_ids.ids))
        self.assertEqual(set(emp.sgi_mp_process_ids.ids), set(wiz.process_ids.ids))
        # Empleado público (lo que ve cualquier usuario interno): lo mismo.
        public = self.env['hr.employee.public'].with_user(self.user_emp).browse(self.emp1.id)
        self.assertEqual(set(public.sgi_mp_role_ids.ids), set(wiz.role_ids.ids))
        self.assertEqual(public.action_sgi_print_my_procedure()['type'], 'ir.actions.report')
        # Puesto: sus actividades, sin acuses ni responsivas.
        job = self.job.with_user(self.manager)
        self.assertEqual(job.sgi_mp_role_ids.ids, wiz.role_ids.ids)
        self.assertFalse(job.sgi_mp_ack_ids)
        self.assertFalse(job.sgi_mp_can_sign)
        # Firma desde la ficha: solo el propio empleado, contra la revisión publicada.
        self.assertFalse(public.sgi_mp_can_sign, "Sin revisión publicada no hay qué firmar.")
        self.job.with_user(self.manager).action_sgi_publish_my_procedure()
        public.invalidate_recordset()
        self.assertTrue(public.sgi_mp_can_sign)
        self.assertTrue(public.sgi_mp_ack_ids.filtered(lambda a: a.state == 'pendiente'))
        with self.assertRaises(UserError):
            self.env['hr.employee.public'].with_user(self.manager).browse(self.emp1.id).action_sgi_mp_sign()
        public.action_sgi_mp_sign()
        public.invalidate_recordset()
        self.assertFalse(public.sgi_mp_can_sign)
        self.assertEqual(self.emp1.sgi_my_procedure_ack_state, 'leido')

    def test_40_planta_resumen_y_dos_bloques(self):
        """57.177.0: el flujo atrasado sale «Atrasada en la planta» (gris, no
        suma a atrasadas); la primera pestaña parte en periódicas y «cuando
        pasa algo», con lo atrasado primero, y la de evento dice cuándo toca."""
        mine = self.Activity.create({
            'process_id': self.p_a.id, 'name': 'Atender pedido MP', 'measure_cadence': 'evento',
            'role_ids': [(0, 0, {'role': 'ejecuta', 'job_id': self.job.id})]})
        self.a_quarterly.measure_state = 'rojo'
        self.env['sgi.activity.week.stat'].create({
            'activity_id': self.a_weekly_fri.id, 'period_start': '2026-09-21', 'late_open_count': 3})
        wiz = self.env['sgi.my.procedure'].create({'job_id': self.job.id})
        fri = wiz.role_ids.filtered(lambda r: r.activity_id == self.a_weekly_fri)
        self.assertEqual(fri.mp_status, 'planta')
        self.assertIn("En la planta: 3 entrada(s)", fri.mp_status_detail)
        self.assertEqual((wiz.late_count, wiz.plant_count), (1, 1))
        self.assertEqual((wiz.periodic_count, wiz.event_count), (4, 1))
        self.assertEqual([r.activity_id for r in wiz.role_periodic_ids][:2],
                         [self.a_quarterly, self.a_weekly_fri], "Atrasada, luego la de la planta.")
        self.assertEqual(wiz.role_event_ids.activity_id, mine)
        self.assertEqual(wiz.role_event_ids.activity_when, "Cuando se necesita")
        self.assertEqual(self.job._sgi_mp_stats_compute()['sgi_mp_job_late'], 1,
                         "Mi equipo tampoco cuenta el flujo de la planta como atrasada.")
        self.assertEqual(self.a_quarterly.action_sgi_propose_change()['res_model'], 'sgi.activity.change')
