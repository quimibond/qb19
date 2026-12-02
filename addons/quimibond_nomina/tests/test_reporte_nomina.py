# -*- coding: utf-8 -*-
"""Reportes de nómina con formato NOI (1.23.0). El cálculo se prueba con pytest
puro (``tests_puros/nomina``); aquí, lo que necesita la base: catálogo, menú,
asistente y que los dos reportes se generen en PDF (HTML) y Excel con recibos
de la base. No corre en el CI (depende de Enterprise); se corre en Odoo.sh:
``--test-tags /quimibond_nomina``."""
from odoo.exceptions import UserError, ValidationError
from odoo.tests.common import TransactionCase


class TestReporteNomina(TransactionCase):

    def test_catalogo_sembrado(self):
        Concepto = self.env['qb.nomina.concepto.noi']
        sueldo = self.env.ref('quimibond_nomina.concepto_noi_p001')
        self.assertEqual(sueldo.display_name, 'P001 SUELDO')
        self.assertEqual(Concepto.search_count([('tipo', '=', 'deduccion')]) >= 9, True)
        with self.assertRaises(ValidationError):
            Concepto.create({'name': 'X', 'tipo': 'percepcion', 'codigos': 'BASIC', 'codigos_exento': 'FAP'})

    def test_catalogo_por_nomina(self):
        """1.29.0: horas sencillas P017 en la semanal y P021 en las quincenales; fondo del trabajador D008 en CDMX."""
        Concepto = self.env['qb.nomina.concepto.noi']
        h_senc = Concepto.search([('codigos', '=', 'H_SENC')])
        semanal = h_senc.filtered('en_semanal')
        self.assertEqual(semanal.mapped('clave'), ['P017'])
        self.assertEqual(h_senc.filtered('en_quincenal').mapped('clave'), ['P021'])
        pa = self.env.ref('quimibond_nomina.concepto_noi_p015_quincenal')
        self.assertEqual((pa.clave, pa.en_semanal, pa._qb_llave()), ('P015', False, 'P015 PREMIOS DE ASISTENCIA'))
        self.assertEqual(Concepto.search([('codigos', '=', 'FAE'), ('en_cdmx', '=', True)]).mapped('clave'), ['D008'])
        self.assertEqual(self.env.ref('quimibond_nomina.concepto_noi_festivo').clave, 'P028')
        with self.assertRaises(ValidationError):
            pa.write({'en_quincenal': False, 'en_cdmx': False})

    def test_menu_colgado(self):
        menu = self.env.ref('quimibond_nomina.menu_qb_nomina_reportes')
        if self.env['qb.nomina.concepto.noi'].qb_nomina_colgar_menu_reportes():
            self.assertTrue(menu.parent_id)
            self.assertTrue(menu.active)

    def test_sin_lote_avisa(self):
        wiz = self.env['qb.nomina.reporte'].create({'modo': 'lote'})
        with self.assertRaises(UserError):
            wiz.action_generar()

    def _recibo_en_lote(self):
        """Lote con un recibo y líneas de sueldo y neto, como los deja el cálculo de la nómina."""
        env = self.env
        stype = env['hr.payroll.structure.type'].create({'name': 'QB reporte prueba'})
        struct = env['hr.payroll.structure'].create({'name': 'QB reporte prueba', 'code': 'QB_REP',
                                                     'type_id': stype.id})
        rules = {}
        for code, cat in (('BASIC', 'hr_payroll.BASIC'), ('NET', 'hr_payroll.NET')):
            rules[code] = env['hr.salary.rule'].create({
                'name': code, 'code': code, 'struct_id': struct.id, 'category_id': env.ref(cat).id,
                'condition_select': 'none', 'amount_select': 'code', 'amount_python_compute': 'result = 0'})
        employee = env['hr.employee'].create({'name': 'Prueba reporte NOI', 'registration_number': 'S-9871'})
        run = env['hr.payslip.run'].create({'name': 'Lote reporte prueba', 'date_start': '2026-09-14',
                                            'date_end': '2026-09-20'})
        slip = env['hr.payslip'].create({
            'name': 'Recibo reporte prueba', 'employee_id': employee.id, 'struct_id': struct.id,
            'date_from': '2026-09-14', 'date_to': '2026-09-20', 'payslip_run_id': run.id})
        for code, amount in (('BASIC', 3000.0), ('NET', 3000.0)):
            # ``total`` explícito: en Odoo 19 es almacenado sin cómputo (lo escribe compute_sheet).
            env['hr.payslip.line'].create({
                'slip_id': slip.id, 'salary_rule_id': rules[code].id, 'name': code,
                'amount': amount, 'quantity': 1.0, 'rate': 100.0, 'total': amount, 'sequence': 5})
        return slip

    def test_reportes_con_recibos_de_la_base(self):
        slip = self.env['hr.payslip'].search([('payslip_run_id', '!=', False), ('state', '!=', 'cancel'),
                                              ('line_ids', '!=', False)], limit=1, order='id desc')
        if not slip:
            # Base nueva del build (sin recibos): se arma un lote con un recibo propio; antes se saltaba.
            slip = self._recibo_en_lote()
        for reporte in ('nomina', 'percepcion_deduccion'):
            wiz = self.env['qb.nomina.reporte'].create({
                'modo': 'lote', 'payslip_run_ids': [(6, 0, slip.payslip_run_id.ids)], 'reporte': reporte,
                'company_id': slip.company_id.id, 'incluir_borrador': True})
            datos = wiz._qb_datos()
            self.assertTrue(datos['recibos'])
            # Sin diseño de documento en la compañía (base de build), Odoo abre
            # primero el configurador del encabezado; aquí se prueba el reporte.
            accion = wiz.with_context(discard_logo_check=True).action_generar()
            self.assertEqual(accion['type'], 'ir.actions.report')
            html, _tipo = self.env['ir.actions.report']._render_qweb_html(accion['report_name'], wiz.ids)
            self.assertIn(b'Percepci', html)
            wiz.formato = 'xlsx'
            accion = wiz.action_generar()
            self.assertEqual(accion['type'], 'ir.actions.act_url')
            self.assertTrue(wiz.archivo)
