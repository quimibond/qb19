# -*- coding: utf-8 -*-
"""57.114.0: campos de liga entrada ↔ salida que faltaban."""
from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestLigasTanda5(TransactionCase):

    def test_01_campos_de_liga(self):
        expected = {
            'approval.request': ('sgi_dyd_task_id', 'sgi_alert_id', 'sgi_maintenance_request_id'),
            'stock.picking': ('sgi_dyd_task_id', 'sgi_maintenance_request_id'),
            'project.task': ('sgi_dyd_picking_ids',),
            'account.move': ('sgi_action_line_id',),
        }
        for model, names in expected.items():
            for name in names:
                field = self.env[model]._fields.get(name)
                self.assertTrue(field and field.store, "%s.%s debe existir y guardarse" % (model, name))

    def test_02_la_liga_quita_el_aviso(self):
        Deliverable = self.env['sgi.deliverable']
        task_model = self.env['ir.model']._get('project.task')
        approval_model = self.env['ir.model']._get('approval.request')
        entrada = Deliverable.create({'code': 'ZL5-IN', 'name': 'Tarea del desarrollo (prueba)',
                                      'odoo_model_id': task_model.id})
        salida = Deliverable.create({'code': 'ZL5-OUT', 'name': 'Solicitud de compra (prueba)',
                                     'odoo_model_id': approval_model.id})
        process = self.env['sgi.process'].create({'code': 'ZL5', 'name': 'Proceso ligas'})
        activity = self.env['sgi.process.activity'].with_context(sgi_skip_role_check=True).create({
            'process_id': process.id, 'number': 'ZL5.01', 'name': 'Pedir a Compras la materia prima',
            'output_deliverable_ids': [(6, 0, salida.ids)],
            'input_ids': [(0, 0, {'deliverable_id': entrada.id, 'max_days': 3})]})
        codes = [code for code, _msg in activity._sgi_spec_problems()]
        self.assertIn('no_match', codes)
        activity.input_ids.match_path = 'sgi_dyd_task_id'
        codes = [code for code, _msg in activity._sgi_spec_problems()]
        self.assertNotIn('no_match', codes)

    def _actividad(self, code, entrada_model, salida_model=None, match=False):
        Deliverable = self.env['sgi.deliverable']
        entrada = Deliverable.create({
            'code': code + '-IN', 'name': 'Entrada %s' % code,
            'odoo_model_id': self.env['ir.model']._get(entrada_model).id})
        vals = {'input_ids': [(0, 0, {'deliverable_id': entrada.id, 'max_days': 3, 'match_path': match})]}
        if salida_model:
            salida = Deliverable.create({
                'code': code + '-OUT', 'name': 'Salida %s' % code,
                'odoo_model_id': self.env['ir.model']._get(salida_model).id})
            vals['output_deliverable_ids'] = [(6, 0, salida.ids)]
        process = self.env['sgi.process'].create({'code': code, 'name': 'Proceso %s' % code})
        return self.env['sgi.process.activity'].with_context(sgi_skip_role_check=True).create(dict(
            vals, process_id=process.id, number=code + '.01', name='Actividad %s' % code))

    def test_03_liga_que_ya_no_sirve(self):
        """57.205.0: una liga que no lleva de la salida a la entrada (campo que no existe, que no es
        relación o que apunta a otro modelo) no truena la medición semanal y sale como faltante."""
        from datetime import date
        for match in ('campo_que_no_existe', 'name', 'partner_id'):
            activity = self._actividad('ZL6%s' % match[:2].upper(), 'project.task', 'approval.request',
                                       match=match)
            line = activity.input_ids
            self.assertFalse(line._sgi_match_ok(self.env['approval.request'], self.env['project.task']))
            self.assertIn('bad_match', [code for code, _msg in activity._sgi_spec_problems()])
            counts = activity._sgi_week_counts(date(2046, 3, 5))
            self.assertEqual(counts['late_open_count'], 0)
        good = self._actividad('ZL6OK', 'project.task', 'approval.request', match='sgi_dyd_task_id')
        self.assertTrue(good.input_ids._sgi_match_ok(self.env['approval.request'], self.env['project.task']))
        self.assertNotIn('bad_match', [code for code, _msg in good._sgi_spec_problems()])

    def test_04_semana_sin_modelo_de_salida(self):
        """57.205.0: una actividad con entrada medible y sin salida con modelo se mide (antes:
        «'NoneType' object has no attribute 'browse'» cada noche)."""
        from datetime import date
        activity = self._actividad('ZL7', 'project.task')
        counts = activity._sgi_week_counts(date(2046, 3, 5))
        self.assertEqual((counts['done_count'], counts['timed_count']), (0, 0))
        failures = self.env['sgi.activity.week.stat']._sgi_compute(activity, weeks=1)
        self.assertEqual(failures, 0)
