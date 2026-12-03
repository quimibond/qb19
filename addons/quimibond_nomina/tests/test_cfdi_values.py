# -*- coding: utf-8 -*-
"""Los valores del CFDI que el módulo de Odoo saca mal: registro patronal del
contrato, SDI/SBC de las líneas del recibo, ClaveEntFed y NumEmpleado, y que
se escriben sobre las llaves del diccionario del módulo estén donde estén.

No corre en el CI (depende de Enterprise); se corre en el shell de Odoo.sh:
``odoo-bin ... --test-tags /quimibond_nomina --stop-after-init``."""
from datetime import date
from unittest.mock import patch

from odoo.exceptions import UserError
from odoo.tests.common import TransactionCase

from .common import liberar_credenciales, liberar_referencias
from odoo.tools import mute_logger

LOG = 'odoo.addons.quimibond_nomina.models.hr_payslip'


class TestCfdiValues(TransactionCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        env = cls.env
        stype = env['hr.payroll.structure.type'].create({'name': 'QB CFDI prueba'})
        cls.struct = env['hr.payroll.structure'].create({'name': 'QB CFDI prueba', 'code': 'QB_CFDI', 'type_id': stype.id})
        cat = env.ref('hr_payroll.BASIC')
        cls.rules = {}
        for code in ('INT_DAY_WAGE_BASE', 'INT_DAY_WAGE', 'SUBSIDY'):
            cls.rules[code] = env['hr.salary.rule'].create({
                'name': code, 'code': code, 'struct_id': cls.struct.id, 'category_id': cat.id,
                'condition_select': 'none', 'amount_select': 'code', 'amount_python_compute': 'result = 0',
            })
        mex = env['res.country.state'].search([('code', '=', 'MEX'), ('country_id.code', '=', 'MX')], limit=1)
        cls.mex = mex or env['res.country.state'].create({
            'name': 'México', 'code': 'MEX', 'country_id': env.ref('base.mx').id})
        cls.work = env['res.partner'].create({'name': 'Planta Toluca', 'state_id': cls.mex.id,
                                              'country_id': env.ref('base.mx').id})
        liberar_referencias(env, 'S-1', 'S-2', 'C-32')
        liberar_credenciales(env, '041460744711')
        # Con fecha de inicio de contrato: sin ella, el recálculo de días
        # trabajados de l10n_mx_hr_payroll truena (``False > date``).
        cls.employee = env['hr.employee'].create({'name': 'Prueba CFDI', 'address_id': cls.work.id,
                                                  'registration_number': 'S-1',
                                                  'contract_date_start': date(2026, 1, 1)})
        cls.company = env.company

    def _recibo(self, lineas=None, employee=None):
        slip = self.env['hr.payslip'].create({
            'name': 'Recibo de prueba', 'employee_id': (employee or self.employee).id,
            'struct_id': self.struct.id, 'date_from': date(2026, 9, 14), 'date_to': date(2026, 9, 20),
        })
        for code, amount in (lineas or {}).items():
            # En Odoo 19 ``hr.payslip.line.total`` es un campo almacenado SIN
            # cómputo: lo escribe el motor de nómina (compute_sheet), no sale
            # de amount × quantity × rate. Una línea creada a mano sin
            # ``total`` queda en 0 y el módulo la lee como «sin línea».
            self.env['hr.payslip.line'].create({
                'slip_id': slip.id, 'salary_rule_id': self.rules[code].id, 'name': code,
                'amount': amount, 'quantity': 1.0, 'rate': 100.0, 'total': amount, 'sequence': 5,
            })
            self.assertEqual(slip._qb_nomina_line_total(code), amount, 'la línea %s no quedó en el recibo' % code)
        return slip

    def test_sdi_y_sbc_salen_de_las_lineas(self):
        slip = self._recibo({'INT_DAY_WAGE_BASE': 889.43, 'INT_DAY_WAGE': 889.43})
        vals = slip._qb_nomina_cfdi_values()
        self.assertEqual(vals['salario_diario_integrado'], '889.43')
        self.assertEqual(vals['salario_base_cot_apor'], '889.43')
        self.assertEqual((vals['sdi'], vals['sbc']), (889.43, 889.43))

    # Finiquito (estructura sin la regla): el SDI sale del contrato, no del
    # salario diario simple. Recibo 5828 de pruebas: diario 379.80, SDI 394.61.
    @mute_logger(LOG)
    def test_sin_linea_sdi_sale_del_contrato(self):
        slip = self._recibo()
        Version = type(self.env['hr.version'])
        with patch.object(Version, '_qb_imss_sdi', return_value=394.61):
            vals = slip._qb_nomina_cfdi_values()
        self.assertEqual(vals['salario_diario_integrado'], '394.61')
        self.assertEqual(vals['sdi'], 394.61)
        # Sin SDI declarado: factor de integración × salario diario, como la regla.
        Slip = type(slip)
        with patch.object(Version, '_qb_imss_sdi', return_value=0.0), \
                patch.object(Slip, 'l10n_mx_daily_salary', 379.802), \
                patch.object(Slip, 'l10n_mx_integration_factor', 1.0506849315068494):
            self.assertEqual(slip._qb_nomina_sdi_sin_linea()[0], 399.05)
        with patch.object(Version, '_qb_imss_sdi', return_value=0.0), \
                patch.object(Slip, 'l10n_mx_daily_salary', 379.802), \
                patch.object(Slip, 'l10n_mx_integration_factor', 0.0):
            self.assertEqual(slip._qb_nomina_sdi_sin_linea()[0], 379.802)

    # Recibo sin líneas de SDI: el aviso «sin línea INT_DAY_WAGE…» es esperado.
    @mute_logger(LOG)
    def test_registro_patronal_del_contrato_o_de_la_compania(self):
        slip = self._recibo()
        self.company.l10n_mx_imss_id = 'C-675994510-1'
        self.assertEqual(slip._qb_nomina_cfdi_values()['registro_patronal'], 'C-675994510-1')
        slip.version_id.l10n_mx_employer_registration = 'Y6087828106'
        self.assertEqual(slip._qb_nomina_cfdi_values()['registro_patronal'], 'Y6087828106')

    # Recibo sin líneas de SDI: el aviso «sin línea INT_DAY_WAGE…» es esperado.
    @mute_logger(LOG)
    def test_clave_ent_fed_de_la_direccion_laboral(self):
        slip = self._recibo()
        self.assertEqual(slip._qb_nomina_cfdi_values()['clave_ent_fed'], 'MEX')

    # Recibo sin líneas de SDI: el aviso «sin línea INT_DAY_WAGE…» es esperado.
    @mute_logger(LOG)
    def test_clave_ent_fed_cae_a_la_compania_y_al_parametro(self):
        sin_direccion = self.env['hr.employee'].create({'name': 'Sin dirección', 'address_id': False,
                                                        'registration_number': 'S-2',
                                                        'contract_date_start': date(2026, 1, 1)})
        slip = self._recibo(employee=sin_direccion)
        self.company.state_id = self.mex
        self.assertEqual(slip._qb_nomina_cfdi_values()['clave_ent_fed'], 'MEX')
        self.company.state_id = False
        self.env['ir.config_parameter'].sudo().set_param('quimibond_nomina.clave_ent_fed', 'cmx')
        self.assertEqual(slip._qb_nomina_cfdi_values()['clave_ent_fed'], 'CMX')

    @mute_logger(LOG)
    def test_num_empleado_solo_la_referencia(self):
        slip = self._recibo()
        self.employee.registration_number = 'C-32'
        self.assertEqual(slip._qb_nomina_cfdi_values()['num_empleado'], 'C-32')
        # Sin referencia se detiene el CFDI (NumEmpleado es requerido): no se
        # inventa con la credencial (la de Ricardo es 041460744711 y NOI manda
        # 32) ni con el id de Odoo.
        self.employee.barcode = '041460744711'
        self.employee.registration_number = False
        with self.assertRaises(UserError):
            slip._qb_nomina_cfdi_values()
        self.employee.registration_number = 'S|1'
        with self.assertRaises(UserError):
            slip._qb_nomina_cfdi_values()
        self.employee.registration_number = 'S-' + '1' * 14
        with self.assertRaises(UserError):
            slip._qb_nomina_cfdi_values()

    @mute_logger(LOG)
    def test_parche_sobrescribe_num_empleado_del_modulo(self):
        slip = self._recibo({'INT_DAY_WAGE_BASE': 411.32, 'INT_DAY_WAGE': 411.32})
        self.employee.registration_number = 'C-32'
        cv = {'nomina_receptor': {'salario_diario_integrado': 0, 'salario_base_cot_apor': 0,
                                  'num_empleado': '041460744711'}}
        slip._qb_nomina_patch_cfdi_values(cv, slip._qb_nomina_cfdi_values())
        self.assertEqual(cv['nomina_receptor']['num_empleado'], 'C-32')
        self.assertEqual(cv['nomina_receptor']['salario_diario_integrado'], 411.32)

    def test_parche_sobre_el_diccionario_del_modulo(self):
        slip = self._recibo({'INT_DAY_WAGE_BASE': 889.43, 'INT_DAY_WAGE': 889.43})
        self.company.l10n_mx_imss_id = 'C-675994510-1'
        cv = {
            'nomina_emisor': {'registro_patronal': 'C-675994510-1', 'curp': 'X'},
            'nomina_receptor': {'salario_diario_integrado': 517.13, 'salario_base_cot_apor': 0,
                                'clave_ent_fed': False, 'num_empleado': False, 'curp': 'Y'},
            'otra': 'cosa',
        }
        vals = slip._qb_nomina_cfdi_values()
        tocadas = slip._qb_nomina_patch_cfdi_values(cv, vals)
        self.assertEqual(sorted(tocadas), ['clave_ent_fed', 'num_empleado', 'registro_patronal',
                                           'salario_base_cot_apor', 'salario_diario_integrado'])
        self.assertEqual(cv['nomina_receptor']['salario_diario_integrado'], 889.43)
        self.assertEqual(cv['nomina_receptor']['salario_base_cot_apor'], 889.43)
        self.assertEqual(cv['nomina_receptor']['clave_ent_fed'], 'MEX')
        self.assertEqual(cv['nomina_receptor']['num_empleado'], 'S-1')
        self.assertEqual(cv['nomina_receptor']['curp'], 'Y')          # lo demás no se toca
        self.assertEqual(cv['otra'], 'cosa')

    def test_parche_respeta_el_tipo_texto(self):
        slip = self._recibo({'INT_DAY_WAGE_BASE': 889.43, 'INT_DAY_WAGE': 889.43})
        cv = {'salario_diario_integrado': '517.13', 'salario_base_cot_apor': '0.00'}
        slip._qb_nomina_patch_cfdi_values(cv, slip._qb_nomina_cfdi_values())
        self.assertEqual(cv, {'salario_diario_integrado': '889.43', 'salario_base_cot_apor': '889.43'})

    @mute_logger('odoo.addons.quimibond_nomina.models.hr_payslip')
    def test_fecha_pago_es_la_nominal_no_la_del_timbrado(self):
        """FechaPago del complemento = fecha de pago nominal del recibo
        (``_qb_nomina_fecha_pago``), no el día en que se timbra."""
        slip = self._recibo({'INT_DAY_WAGE_BASE': 411.32, 'INT_DAY_WAGE': 411.32})
        esperada = slip._qb_nomina_fecha_pago().isoformat()
        cv = {'nomina': {'fecha_pago': '2026-12-01', 'tipo_nomina': 'O'}}
        slip._qb_nomina_patch_cfdi_values(cv, slip._qb_nomina_cfdi_values())
        self.assertEqual(cv['nomina']['fecha_pago'], esperada)
        self.assertEqual(cv['nomina']['tipo_nomina'], 'O')

    def _cv_subsidio_negativo(self):
        """Lo que arma Odoo para S-323 Sem 45 (SUBSIDY -123.34): OtroPago 002
        con SubsidioCausado negativo y el importe en positivo."""
        return {
            'subtotal': 3260.51, 'descuento': 682.39, 'total': 2578.12,
            'concepto': {'valor_unitario': 3260.51, 'importe': 3260.51, 'descuento': 682.39},
            'nomina': {'total_percepciones': 3137.17, 'total_deducciones': 682.39, 'total_otros_pagos': 123.34},
            'nomina_deducciones': {'total_impuestos_retenidos': 290.67, 'total_otras_deducciones': 391.72},
            'deduccion_list': [
                {'tipo_deduccion': '002', 'clave': 'ISR', 'concepto': 'ISR', 'importe': 290.67},
                {'tipo_deduccion': '001', 'clave': 'IMSS', 'concepto': 'IMSS', 'importe': 391.72},
            ],
            'otro_pago_list': [{'tipo_otro_pago': '002', 'clave': 'SUBSIDY', 'concepto': 'Subsidio',
                                'importe': 123.34, 'subsidio_causado': -123.34, 'saldo_a_favor': False}],
        }

    @mute_logger(LOG)
    def test_subsidio_negativo_como_noi(self):
        """Subsidio negativo → OtroPago 007 P105, ISR + reversa y D103 107,
        como el XML de NOI timbrado por el SAT; el neto no cambia."""
        slip = self._recibo({'SUBSIDY': -123.34})
        cv = self._cv_subsidio_negativo()
        self.assertEqual(slip._qb_ajuste_subsidio(cv), 123.34)
        self.assertEqual([(o['tipo_otro_pago'], o['clave'], o['importe']) for o in cv['otro_pago_list']],
                         [('007', 'P105', 123.34)])
        self.assertTrue(cv['otro_pago_list'][0]['qb_sin_subsidio'])
        self.assertNotIn('subsidio_causado', cv['otro_pago_list'][0])
        self.assertEqual([(d['tipo_deduccion'], d['clave'], d['importe']) for d in cv['deduccion_list']],
                         [('002', 'ISR', 414.01), ('001', 'IMSS', 391.72), ('107', 'D103', 123.34)])
        self.assertEqual(cv['nomina_deducciones'], {'total_impuestos_retenidos': 414.01,
                                                     'total_otras_deducciones': 515.06})
        self.assertEqual(cv['nomina']['total_deducciones'], 929.07)
        self.assertEqual(cv['nomina']['total_otros_pagos'], 123.34)
        self.assertEqual((cv['subtotal'], cv['descuento'], cv['total']), (3260.51, 929.07, 2331.44))
        self.assertEqual(cv['concepto'], {'valor_unitario': 3260.51, 'importe': 3260.51, 'descuento': 929.07})

    @mute_logger(LOG)
    def test_conceptos_del_ajuste_no_se_traducen(self):
        """El catálogo trae otra «D103» (jubilación, >100 caracteres): el
        concepto del ajuste se queda como lo timbra NOI."""
        slip = self._recibo({'SUBSIDY': -123.34})
        cv = self._cv_subsidio_negativo()
        slip._qb_ajuste_subsidio(cv)
        slip._qb_conceptos_en_espanol(cv)
        d103 = [d for d in cv['deduccion_list'] if d['clave'] == 'D103']
        self.assertEqual(d103[0]['concepto'], 'AJUSTE AL SUBSIDIO CAUSADO')
        self.assertEqual(cv['otro_pago_list'][0]['concepto'], 'ISR AJUSTADO POR SUBSIDIO')

    def test_subsidio_positivo_no_se_toca(self):
        slip = self._recibo({'SUBSIDY': 50.0})
        cv = self._cv_subsidio_negativo()
        antes = repr(cv)
        self.assertEqual(slip._qb_ajuste_subsidio(cv), 0.0)
        self.assertEqual(repr(cv), antes)

    def test_plantilla_sin_subsidio_al_empleo_en_p105(self):
        arch = self.env['ir.qweb']._get_template('l10n_mx_hr_payroll_account_edi.cfdiv40_nomina')[0]
        nodos = [n for n in arch.iter() if isinstance(n.tag, str) and n.tag.endswith('SubsidioAlEmpleo')]
        self.assertTrue(nodos, 'no se encontró SubsidioAlEmpleo en la plantilla')
        self.assertIn("qb_sin_subsidio", nodos[0].get('t-if'))

    @mute_logger(LOG)
    def test_parche_no_inventa_llaves(self):
        slip = self._recibo({'INT_DAY_WAGE_BASE': 889.43, 'INT_DAY_WAGE': 889.43})
        cv = {'receptor': {'rfc': 'X'}}
        self.assertEqual(slip._qb_nomina_patch_cfdi_values(cv, slip._qb_nomina_cfdi_values()), [])
        self.assertEqual(cv, {'receptor': {'rfc': 'X'}})


class TestCfdiEmisorSinLlaves(TransactionCase):
    """La plantilla de fábrica lee ``nomina_emisor['rfc_patron_origen']`` y el
    código de Odoo ya no pone esa llave: el timbrado tronaba con KeyError.
    La vista heredada la lee con ``.get()``."""

    def test_emisor_sin_rfc_patron_origen_no_truena(self):
        tmpl = 'l10n_mx_hr_payroll_account_edi.cfdiv40_nomina'
        arch = self.env['ir.qweb']._get_template(tmpl)[0]
        emisor = [n for n in arch.iter() if isinstance(n.tag, str) and n.tag.endswith('Emisor')
                  and 'nomina12' in n.tag]
        self.assertTrue(emisor, 'no se encontró nomina12:Emisor en la plantilla')
        attrs = emisor[0].attrib
        self.assertEqual(attrs.get('t-att-RfcPatronOrigen'), "nomina_emisor.get('rfc_patron_origen')")
        self.assertEqual(attrs.get('t-att-Curp'), "nomina_emisor.get('curp')")
