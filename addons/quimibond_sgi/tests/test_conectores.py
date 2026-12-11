# -*- coding: utf-8 -*-
"""57.203.0 — conectores: la actividad manual pasa a medirse con su registro de
Odoo solo si hay registros recientes; respeta lo que ya mide otra actividad y
es idempotente."""

from odoo.tests import TransactionCase, tagged

from ..models.sgi_conectores import SGI_CONECTORES


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestConectores(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        job = cls.env['hr.job'].create({'name': 'PUESTO DE PRUEBA CONECTORES'})
        cls.process = cls.env['sgi.process'].create({'code': 'ZCN', 'name': 'Proceso conectores'})
        cls.company = cls.process.company_id or cls.env.company
        Deliverable = cls.env['sgi.deliverable']
        cls.d_ok = Deliverable.create({'name': 'ZCN Contacto', 'code': 'ZCN-OK',
                                       'company_id': cls.company.id})
        cls.d_vacio = Deliverable.create({'name': 'ZCN Sin datos', 'code': 'ZCN-VACIO',
                                          'company_id': cls.company.id})

        def activity(number, deliverable):
            return cls.env['sgi.process.activity'].create({
                'process_id': cls.process.id, 'number': number,
                'name': 'Actividad %s' % number, 'measure_method': 'manual',
                'measure_cadence': 'semanal',
                'output_deliverable_ids': [(6, 0, deliverable.ids)],
                'role_ids': [(0, 0, {'role': 'ejecuta', 'job_id': job.id})]})
        cls.a_ok = activity('ZCN.01', cls.d_ok)
        cls.a_vacio = activity('ZCN.02', cls.d_vacio)
        cls.env['res.partner'].create({'name': 'Evidencia conectores'})
        cls.table = (
            ('ZCN.01', 'ZCN-OK', 'res.partner', "[('name', '=', 'Evidencia conectores')]",
             'create_date', 'create_uid', True),
            ('ZCN.02', 'ZCN-VACIO', 'res.partner', "[('name', '=', 'No existe nadie así')]",
             'create_date', 'create_uid', False),
            ('ZCN.03', 'ZCN-OK', 'res.partner', "[]", 'create_date', False, False),
            ('ZCN.01', 'ZCN-OK', 'modelo.que.no.existe', "[]", 'create_date', False, False),
        )

    def test_01_conecta_solo_con_evidencia(self):
        Deliverable = self.env['sgi.deliverable']
        result = Deliverable._sgi_conectar(self.table[:3], company=self.company)
        self.assertEqual(result['ZCN.01'], 'conectada')
        self.assertTrue(result['ZCN.02'].startswith('sin registros'))
        self.assertEqual(result['ZCN.03'], 'sin actividad')
        self.assertEqual(self.a_ok.measure_method, 'entregable')
        self.assertEqual(self.a_ok.measure_deliverable_id, self.d_ok)
        self.assertEqual(self.a_ok.measure_model_id.model, 'res.partner')
        self.assertNotEqual(self.a_ok.automation_level_current, 'automatico',
                            "Sigue con su rol «Ejecuta»: no se marca automática.")
        self.assertEqual(self.a_vacio.measure_method, 'manual', "Sin datos se queda manual.")
        self.assertFalse(self.d_vacio.odoo_model_id)
        # Idempotente.
        again = Deliverable._sgi_conectar(self.table[:1], company=self.company)
        self.assertEqual(again['ZCN.01'], 'ya conectada')

    def test_02_respeta_lo_que_ya_se_mide(self):
        self.a_ok.write({'measure_method': 'correo'})
        result = self.env['sgi.deliverable']._sgi_conectar(self.table[:1], company=self.company)
        self.assertTrue(result['ZCN.01'].startswith('se mide de otra forma'))
        self.assertEqual(self.a_ok.measure_method, 'correo')

    def test_03_tabla_real(self):
        numbers = [row[0] for row in SGI_CONECTORES]
        self.assertEqual(len(numbers), len(set(numbers)), "Actividad repetida en la tabla.")
        for row in SGI_CONECTORES:
            self.assertEqual(len(row), 7, row[0])
        # Sin datos en la base de prueba no se conecta nada ni revienta.
        self.env['sgi.deliverable']._sgi_conectar()

    def test_04_revision_por_indicador(self):
        """La revisión se liga con su indicador aunque nadie haya validado todavía."""
        from ..models.sgi_conectores import sgi_revision_rows
        indicator = self.env['sgi.indicator'].search([], limit=1)
        if not indicator:
            self.skipTest("Sin indicadores en la base de prueba.")
        if not indicator.measure_ids:
            self.env['sgi.indicator.measure'].create({
                'indicator_id': indicator.id, 'period_date': '2026-11-01', 'value': 1.0})
        rows = sgi_revision_rows((('ZCN.02', (indicator.code,)),))
        result = self.env['sgi.deliverable']._sgi_conectar(
            rows, company=self.company, require_evidence=False)
        self.assertEqual(result['ZCN.02'], 'conectada')
        self.assertEqual(self.a_vacio.measure_deliverable_id, self.d_vacio,
                         "Usa el entregable que la actividad ya entrega.")
        self.assertEqual(self.a_vacio.measure_model_id.model, 'sgi.indicator.measure')
        self.assertEqual(self.a_vacio.measure_date_field, 'sgi_validated_date')

    def test_05_tabla_de_revisiones(self):
        from ..models.sgi_conectores import SGI_REVISIONES
        numbers = [n for n, _codes in SGI_REVISIONES] + [row[0] for row in SGI_CONECTORES]
        self.assertEqual(len(numbers), len(set(numbers)), "Actividad repetida entre las tablas.")

    def test_06_reemplaza_entregable_con_menos_evidencia(self):
        """57.214.0: una actividad «Por su entregable» de SGI_CONECTORES_REEMPLAZAN
        se cambia solo si el registro nuevo tiene más evidencia que el actual."""
        from ..models import sgi_conectores
        Deliverable = self.env['sgi.deliverable']
        # Hoy se mide con un filtro sin registros.
        self.d_ok.write({'odoo_model_id': self.env['ir.model']._get('res.partner').id,
                         'measure_domain': "[('name', '=', 'No existe nadie así')]",
                         'measure_date_field': 'create_date'})
        self.a_ok.write({'measure_method': 'entregable', 'measure_deliverable_id': self.d_ok.id})
        row = (('ZCN.01', 'ZCN-OK', 'res.partner', "[('name', '=', 'Evidencia conectores')]",
                'create_date', 'create_uid', False),)
        # Fuera de la lista: no se toca.
        result = Deliverable._sgi_conectar(row, company=self.company)
        self.assertTrue(result['ZCN.01'].startswith('se mide de otra forma'))
        original = sgi_conectores.SGI_CONECTORES_REEMPLAZAN
        sgi_conectores.SGI_CONECTORES_REEMPLAZAN = frozenset({'ZCN.01'})
        try:
            result = Deliverable._sgi_conectar(row, company=self.company)
            self.assertEqual(result['ZCN.01'], 'conectada')
            self.assertEqual(self.d_ok.measure_domain, row[0][3])
            again = Deliverable._sgi_conectar(row, company=self.company)
            self.assertEqual(again['ZCN.01'], 'ya conectada')
            # Con más evidencia en el entregable actual, no se cambia.
            self.d_ok.write({'measure_domain': "[]"})
            kept = Deliverable._sgi_conectar(row, company=self.company)
            self.assertTrue(kept['ZCN.01'].startswith('su entregable actual tiene más'))
            self.assertEqual(self.d_ok.measure_domain, "[]")
        finally:
            sgi_conectores.SGI_CONECTORES_REEMPLAZAN = original
