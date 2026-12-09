# -*- coding: utf-8 -*-
from odoo.tests import TransactionCase, tagged


@tagged('post_install', '-at_install', '-standard', 'qb_sgi')
class TestFase9Forms(TransactionCase):
    """Formularios que sustituyen formatos (ronda sin piso): sello de
    embarque, minutas de auditoría y encuestas sembradas."""

    def test_01_picking_seal_field(self):
        self.assertIn('sgi_seal_number', self.env['stock.picking']._fields,
                      "La entrega debe tener el campo de sello (F-IT-P-A07-01-07/08).")

    def test_02_audit_minutes_fields(self):
        audit = self.env['sgi.audit'].create({
            'opening_minutes': "Alcance confirmado; agenda acordada.",
            'closing_minutes': "2 hallazgos presentados; plazo 15 días.",
        })
        self.assertTrue(audit.opening_minutes and audit.closing_minutes)

    def test_03_auditor_eval_survey(self):
        # La encuesta vive en producción (creada por MCP, editable por MAST):
        # el botón la localiza por la clave en el título.
        audit = self.env['sgi.audit'].create({})
        from odoo.exceptions import UserError as UE
        # En una copia de producción la encuesta ya existe: se esconde dentro
        # de la prueba (la transacción se deshace al final).
        existing = self.env['survey.survey'].search(
            [('title', 'like', 'F-IT-P-G03-01-01')])
        for survey in existing:
            survey.title = survey.title.replace('F-IT-P-G03-01-01', 'F-OCULTA')
        with self.assertRaises(UE):
            audit.action_evaluate_auditors()  # sin encuesta -> error claro
        self.env['survey.survey'].create({
            'title': "Evaluación del comportamiento del auditor (F-IT-P-G03-01-01)",
            'survey_type': 'custom'})
        action = audit.action_evaluate_auditors()
        self.assertEqual(action['type'], 'ir.actions.act_url')
        self.assertIn('/survey/', action['url'])

    def test_06_document_to_worksheet_link(self):
        """Del formato al worksheet en un clic, y la inversa en el punto."""
        point = self.env['quality.point'].create({
            'title': 'Checklist liga',
            'team_id': self.env['quality.alert.team'].search([], limit=1).id,
            'picking_type_ids': [(4, self.env.ref('stock.picking_type_in').id)],
        })
        doc = self.env['documents.document'].create({
            'name': 'F-IT-P-TEST-01 Hoja liga', 'type': 'binary',
            'sgi_doc_type': 'formato_it',
            'sgi_migration_point_id': point.id,
        })
        action = doc.action_sgi_open_migration_point()
        self.assertEqual(action['res_model'], 'quality.point')
        self.assertEqual(action['res_id'], point.id)
        self.assertEqual(point.sgi_replaced_document_count, 1)
        # Sin liga -> error claro.
        bare = self.env['documents.document'].create({
            'name': 'F-P-TEST-02', 'type': 'binary', 'sgi_doc_type': 'formato'})
        from odoo.exceptions import UserError as UE
        with self.assertRaises(UE):
            bare.action_sgi_open_migration_point()

    def test_05_product_spec_and_job_epp(self):
        # Spec del producto (C04-06/C14-02) y EPP por puesto (S03-01).
        tmpl = self.env['product.template'].create({
            'name': 'Fibra spec', 'sgi_packaging_notes': "No apilar > 3 camas."})
        self.assertTrue(tmpl.sgi_packaging_notes)
        from odoo.exceptions import UserError as UE
        with self.assertRaises(UE):
            tmpl.action_sgi_open_spec()  # sin spec ligada -> error claro
        variant = tmpl.product_variant_id
        with self.assertRaises(UE):
            variant.action_sgi_open_spec()  # resuelve también en la variante
        job = self.env['hr.job'].create({
            'name': 'Operador spec', 'sgi_epp_required': "Casco, lentes."})
        self.assertTrue(job.sgi_epp_required)
