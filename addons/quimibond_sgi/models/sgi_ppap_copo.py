# -*- coding: utf-8 -*-
"""57.211.0 (Jose, 2026-12-10, «Si» al punto 6): el PPAP también sale en el formato del cliente.

COPO TEXTILE MEXICO pide su PPAP en su propio libro, DESDP-008 (``DESDP-008_PPAP.xlsm``, correo de COPO
«RE: REVALIDACION PPA'S», 19-ene-2026). En el cliente se elige «Formato de PPAP del cliente» y el PPAP
muestra el botón «Formato del cliente»: arma el Excel con las pestañas que Odoo sabe llenar y lo adjunta
(no lo manda).

- **INTRO**: proyecto, parte, número de parte del cliente, nivel de cambio, proveedor (la compañía) y
  su código en el cliente, dirección de la compañía, cliente, aplicación y nombre del archivo.
- **DIMENSIONAL** y **PERFORMANCE**: un renglón por característica de la tabla de 10 rollos
  (``sgi.ppap.sample``; dimensional y material), con la especificación, el periodo, los rollos medidos,
  los valores y OK / NOT OK.
- **GR&R VAR**: el resumen de los estudios MSA ligados al PPAP (%GRR, ndc, veredicto).

Lo que Odoo no guarda (división del cliente, laboratorio, apariencia, firmas) queda en blanco para que
Calidad lo escriba: no se supone nada. Las pestañas de atributos y de apariencia del libro de COPO no se
generan (el PPAP de tela no las usa hoy).
"""
import base64
import io

from odoo import api, fields, models
from odoo.exceptions import UserError

CUSTOMER_FORMATS = [
    ('aiag', "AIAG (PSW F-P-C14-06 y paquete PDF)"),
    ('copo_desdp008', "COPO DESDP-008 (Excel)"),
]


def _num(value):
    return ("%.4f" % value).rstrip('0').rstrip('.') if value is not None else ''


class ResPartnerPpapFormat(models.Model):
    _inherit = 'res.partner'

    sgi_ppap_format = fields.Selection(
        CUSTOMER_FORMATS, string="Formato de PPAP del cliente", company_dependent=True,
        help="Vacío o AIAG: el PPAP sale con el PSW F-P-C14-06 y el paquete PDF. Con el formato del cliente, "
             "el PPAP muestra además «Formato del cliente», que arma su libro con los datos de Odoo.")

    _SGI_AUTOMOTIVE_FIELDS = ('sgi_requires_ppap', 'sgi_requires_contingency', 'sgi_ppap_level',
                              'sgi_supplier_code', 'sgi_ppap_csr', 'sgi_ppap_level_to_confirm', 'sgi_ppap_format')


class SgiPpapCustomerFormat(models.Model):
    _inherit = 'sgi.ppap'

    sgi_customer_format = fields.Selection(
        CUSTOMER_FORMATS, string="Formato del cliente", compute='_compute_sgi_customer_format',
        help="Formato de PPAP que pide el cliente (se configura en el contacto).")

    @api.depends('partner_id')
    def _compute_sgi_customer_format(self):
        for ppap in self:
            partner = ppap.partner_id
            ppap.sgi_customer_format = (partner.sgi_ppap_format
                                        or partner.commercial_partner_id.sgi_ppap_format or False)

    def action_sgi_customer_format(self):
        """Adjunta al PPAP el libro en el formato del cliente."""
        for ppap in self:
            if ppap.sgi_customer_format != 'copo_desdp008':
                raise UserError("El cliente de %s no tiene un formato de PPAP propio configurado." % ppap.folio)
            data = ppap._sgi_build_desdp008()
            name = "%s - PPAP DESDP-008 %s.xlsx" % (
                ppap.customer_part_number or ppap.product_tmpl_id.default_code or '', ppap.folio)
            att = self.env['ir.attachment'].create({
                'name': name.replace('/', '-').strip(' -'), 'type': 'binary', 'datas': base64.b64encode(data),
                'res_model': 'sgi.ppap', 'res_id': ppap.id,
                'mimetype': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'})
            ppap.message_post(body="Formato del cliente (DESDP-008) generado. Revise los renglones en blanco "
                                   "antes de mandarlo.", attachment_ids=att.ids)
        return True

    # ------------------------------------------------------------------
    # DESDP-008 (COPO)
    # ------------------------------------------------------------------
    def _sgi_desdp008_header(self):
        self.ensure_one()
        company = self.env.company.partner_id
        partner = self.partner_id.commercial_partner_id
        part_number = self.customer_part_number or ''
        return {
            'project': self.project_id.display_name or self.folio or '',
            'part_name': self.product_tmpl_id.name or '',
            'part_number': part_number,
            'change_level': self.design_revision or '',
            'change_date': self.psw_date.strftime('%b %Y').upper() if self.psw_date else '',
            'supplier': self.env.company.name or '',
            'supplier_code': self.psw_supplier_code or self.partner_id.sgi_supplier_code
            or partner.sgi_supplier_code or '',
            'street': " ".join(x for x in (company.street, company.street2) if x),
            'city': company.city or '',
            'state': company.state_id.name or '',
            'zip': company.zip or '',
            'phone': company.phone or '',
            'customer': partner.name or '',
            'division': '',
            'application': self.psw_application or '',
            'file_name': "%s - PPAP" % (part_number or self.product_tmpl_id.default_code or self.folio),
        }

    def _sgi_desdp008_msa(self):
        self.ensure_one()
        studies = self.env['sgi.msa.study']
        for element in self.sudo().element_ids:
            if element.source_ref and element.source_ref._name == 'sgi.msa.study':
                studies |= element.source_ref
        return studies

    def _sgi_build_desdp008(self):
        import xlsxwriter
        self.ensure_one()
        head = self._sgi_desdp008_header()
        out = io.BytesIO()
        book = xlsxwriter.Workbook(out, {'in_memory': True})
        bold = book.add_format({'bold': True})
        title = book.add_format({'bold': True, 'font_size': 14})
        th = book.add_format({'bold': True, 'border': 1, 'text_wrap': True, 'valign': 'top', 'bg_color': '#D9D9D9'})
        td = book.add_format({'border': 1, 'text_wrap': True, 'valign': 'top'})
        mark = book.add_format({'border': 1, 'align': 'center', 'valign': 'top'})

        intro = book.add_worksheet('INTRO')
        intro.set_column(1, 1, 32)
        intro.set_column(2, 2, 40)
        intro.write(0, 0, 'DESDP-008', bold)
        intro.write(1, 0, 'APQP/PPAP', title)
        rows = [('Project Number', 'project'), ('Part Name', 'part_name'), ('Part Number', 'part_number'),
                ('Engineering Change Level', 'change_level'),
                ('Engineering Change Level Date', 'change_date'), ('Supplier Name', 'supplier'),
                ('Supplier Code', 'supplier_code'), ('Street Address', 'street'), ('City', 'city'),
                ('State', 'state'), ('Zip', 'zip'), ('Phone Number', 'phone'), ('Customer Name', 'customer'),
                ('Division', 'division'), ('Application', 'application'), ('File Name', 'file_name')]
        for i, (label, key) in enumerate(rows):
            intro.write(3 + i, 1, label, bold)
            intro.write(3 + i, 2, head[key])

        def results_sheet(name, subtitle, kind, extra_label):
            sheet = book.add_worksheet(name)
            sheet.set_column(0, 0, 6)
            sheet.set_column(1, 2, 28)
            sheet.set_column(3, 4, 14)
            sheet.set_column(5, 5, 60)
            sheet.set_column(6, 7, 9)
            sheet.write(0, 0, 'DESDP-008', bold)
            sheet.write(0, 3, 'Production Part Approval', title)
            sheet.write(1, 3, subtitle, bold)
            sheet.write(2, 0, 'ORGANIZATION:', bold)
            sheet.write(2, 2, head['supplier'])
            sheet.write(2, 4, 'PART NUMBER:', bold)
            sheet.write(2, 5, head['part_number'])
            sheet.write(3, 0, 'SUPPLIER / VENDOR CODE:', bold)
            sheet.write(3, 2, head['supplier_code'])
            sheet.write(3, 4, 'PART NAME:', bold)
            sheet.write(3, 5, head['part_name'])
            sheet.write(4, 0, extra_label, bold)
            sheet.write(4, 4, 'DESIGN RECORD CHANGE LEVEL:', bold)
            sheet.write(4, 5, head['change_level'])
            sheet.write(5, 4, 'ENGINEERING CHANGE DOCUMENTS:', bold)
            heads = ['ITEM', 'DIMENSION / SPECIFICATION', 'SPECIFICATION / LIMITS', 'TEST DATE', 'QTY. TESTED',
                     'SUPPLIER TEST RESULTS (DATA)', 'OK', 'NOT OK']
            for col, text in enumerate(heads):
                sheet.write(6, col, text, th)
            row = 7
            samples = self.sample_ids.filtered(lambda s: s.kind == kind)
            for item, sample in enumerate(samples, start=1):
                values = [_num(v) for v in sample._sgi_values() if v is not None]
                sheet.write(row, 0, item, td)
                sheet.write(row, 1, "%s%s" % (sample.name, " (%s)" % sample.unit if sample.unit else ''), td)
                sheet.write(row, 2, sample.spec or '', td)
                sheet.write(row, 3, self.sample_period or '', td)
                sheet.write(row, 4, sample.n or len(values), td)
                sheet.write(row, 5, ", ".join(values), td)
                sheet.write(row, 6, 'X' if sample.result == 'ok' else '', mark)
                sheet.write(row, 7, 'X' if sample.result == 'no_ok' else '', mark)
                row += 1
            if not samples:
                sheet.write(row, 1, "Sin renglones en la tabla de 10 rollos del PPAP.", td)
                row += 1
            if self.sample_lots:
                sheet.write(row + 1, 1, "Lots / orders: %s" % self.sample_lots)
            return sheet

        results_sheet('DIMENSIONAL', 'Dimensional Results', 'dimensional', 'INSPECTION FACILITY:')
        results_sheet('PERFORMANCE', 'Performance Test Results', 'material', 'NAME of LABORATORY:')

        grr = book.add_worksheet('GR&R VAR')
        grr.set_column(0, 6, 20)
        grr.write(0, 0, 'DESDP-008', bold)
        grr.write(1, 0, 'GAGE REPEATABILITY AND REPRODUCIBILITY REPORT', title)
        grr.write(2, 0, 'Part Number', bold)
        grr.write(2, 1, head['part_number'])
        grr.write(3, 0, 'Part Name', bold)
        grr.write(3, 1, head['part_name'])
        heads = ['Characteristic', 'Gage Name', 'Gage Number', 'Date Performed', '% GRR', 'ndc', 'Result']
        for col, text in enumerate(heads):
            grr.write(5, col, text, th)
        verdicts = dict(self.env['sgi.msa.study']._fields['verdict'].selection)
        row = 6
        for study in self._sgi_desdp008_msa():
            equipment = study.equipment_id
            vals = [study.characteristic or '', equipment.name or '', equipment.serial_no or '',
                    fields.Date.to_string(study.date) if study.date else '', study.grr_pct or '',
                    study.ndc or '', verdicts.get(study.verdict, '')]
            for col, value in enumerate(vals):
                grr.write(row, col, value, td)
            row += 1
        if row == 6:
            grr.write(row, 0, "Sin estudio MSA ligado al PPAP (elemento 8).", td)
        book.close()
        return out.getvalue()
