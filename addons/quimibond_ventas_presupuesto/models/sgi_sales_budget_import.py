# -*- coding: utf-8 -*-
"""Asistente de importación del F-P-A28-18 desde el Excel real.

Lee la matriz producto × meses (pares "<mes> m" / "<mes> $") con openpyxl y crea
las líneas del presupuesto. Tolerante a mayúsculas/acentos/espacios en los
encabezados. Todo-o-nada por hoja para errores ESTRUCTURALES; los productos sin
match NO son error: se reportan y la importación sigue.

Convive con la importación plana estándar (base_import) de la lista de líneas.
"""
import base64
import io
import unicodedata
from datetime import date

from odoo import models, fields, api
from odoo.exceptions import UserError, ValidationError

_MONTHS = {
    'enero': 1, 'febrero': 2, 'marzo': 3, 'abril': 4, 'mayo': 5, 'junio': 6,
    'julio': 7, 'agosto': 8, 'septiembre': 9, 'setiembre': 9, 'octubre': 10,
    'noviembre': 11, 'diciembre': 12,
}
_QTY_TOKENS = {'m', 'cant', 'cantidad', 'unidades', 'cantidades'}
# 3.5.0: columna MERCADO de la plantilla (etiqueta o clave, sin acentos).
_MERCADO_TEXT = {
    'industrial': 'industrial', 'proyectos industrial': 'proyectos_industrial',
    'proyectos_industrial': 'proyectos_industrial', 'confeccion': 'confeccion',
    'proyectos confeccion': 'proyectos_confeccion', 'proyectos_confeccion': 'proyectos_confeccion',
    'especiales': 'especiales',
}
_AMOUNT_TOKENS = {'$', 'importe', 'pesos', 'importes', 'mxn'}


def _norm(value):
    """Normaliza un encabezado: sin acentos, minúsculas, sin espacios extra."""
    if value is None:
        return ''
    text = str(value).strip().lower()
    return ''.join(c for c in unicodedata.normalize('NFD', text)
                   if unicodedata.category(c) != 'Mn')


class SgiSalesBudgetImport(models.TransientModel):
    _name = 'sgi.sales.budget.import'
    _description = "Importar presupuesto desde Excel (F-P-A28-18)"

    budget_id = fields.Many2one(
        'sgi.sales.budget', string="Presupuesto", required=True,
        default=lambda self: self.env.context.get('active_id'))
    file = fields.Binary(string="Archivo .xlsx", required=True)
    filename = fields.Char(string="Nombre del archivo")
    available_sheets = fields.Char(string="Hojas del archivo", readonly=True)
    sheet_name = fields.Char(
        string="Hoja a importar",
        help="Vacío = la primera hoja del libro.")
    conflict_mode = fields.Selection([
        ('replace', "Reemplazar líneas existentes del producto"),
        ('add', "Sumar a las existentes"),
    ], string="Si el producto ya tiene líneas", default='replace', required=True)
    result = fields.Text(string="Resultado", readonly=True)

    @api.onchange('file')
    def _onchange_file(self):
        self.available_sheets = False
        if not self.file:
            return
        try:
            wb = self._load_workbook()
        except UserError:
            self.available_sheets = "No se pudo leer el archivo (¿es .xlsx?)."
            return
        self.available_sheets = ", ".join(wb.sheetnames)
        if not self.sheet_name and wb.sheetnames:
            self.sheet_name = wb.sheetnames[0]

    def _load_workbook(self):
        try:
            import openpyxl
        except ImportError:
            raise UserError("openpyxl no está disponible en este servidor.")
        try:
            # read_only=False: se necesita acceso aleatorio ws.cell(fila, col).
            return openpyxl.load_workbook(
                io.BytesIO(base64.b64decode(self.file)), data_only=True)
        except Exception as exc:
            raise UserError("No se pudo abrir el Excel: %s" % exc)

    # --- Parseo del layout ---------------------------------------------------
    def _parse_header(self, ws):
        """Ubica la fila de encabezados (busca 'PRODUCTO') y mapea columnas."""
        header_row = prod_col = None
        max_r = min(ws.max_row or 0, 30)
        max_c = min(ws.max_column or 0, 80)
        for r in range(1, max_r + 1):
            for c in range(1, max_c + 1):
                if 'producto' in _norm(ws.cell(r, c).value):
                    header_row, prod_col = r, c
                    break
            if header_row:
                break
        if not header_row:
            raise UserError(
                "No se encontró la fila de encabezados (debe haber una celda "
                "'PRODUCTO'). Revisa la hoja seleccionada.")
        unit_col = client_col = None
        # Odoo 19 no deja atributos sueltos en un recordset: las columnas extra
        # viven en la caché del cursor, por asistente.
        qb_cols = self.env.cr.cache.setdefault('qb_budget_import_cols', {})[self.id] = {}
        month_cols = {}
        for c in range(1, (ws.max_column or 0) + 1):
            if c == prod_col:
                continue
            text = _norm(ws.cell(header_row, c).value)
            if not text:
                continue
            if text == 'unidad':
                unit_col = c
                continue
            if text == 'cliente':
                client_col = c
                continue
            if text in ('mercado', 'precio', 'moneda'):
                qb_cols[text] = c
                continue
            tokens = text.replace('$', ' $ ').split()
            month = next((_MONTHS[t] for t in tokens if t in _MONTHS), None)
            if not month:
                continue
            if _AMOUNT_TOKENS & set(tokens):
                month_cols[(month, 'amount')] = c
            elif _QTY_TOKENS & set(tokens):
                month_cols[(month, 'qty')] = c
        if not month_cols:
            raise UserError(
                "No se reconoció ninguna columna de mes (pares '<mes> m' / "
                "'<mes> $'). Revisa los encabezados.")
        return header_row, prod_col, unit_col, client_col, month_cols

    def _match_product(self, ref):
        ref = (ref or '').strip()
        if not ref:
            return self.env['product.product']
        Product = self.env['product.product']
        product = Product.search([('default_code', '=', ref)], limit=1)
        if product:
            return product
        product = Product.search([('name', '=', ref)], limit=1)
        if product:
            return product
        product = Product.search([('name', 'ilike', ref)], limit=2)
        return product if len(product) == 1 else Product

    @staticmethod
    def _norm_apostrophe(text):
        """Apóstrofe tipográfico → recto ('O’SULLIVAN' -> \"O'SULLIVAN\"). El
        unaccent de Postgres (activo en Odoo.sh) ya cubre los acentos en ilike."""
        return (str(text) if text is not None else '').replace('’', "'").strip()

    def _match_partner(self, text):
        """Resuelve un cliente por nombre igual que _match_product (exacto → único).
        Devuelve (partner, candidatos): partner resuelto y candidatos=None; o
        partner vacío con candidatos=[nombres] si es ambiguo (2+); o
        (vacío, None) si no se encontró. NUNCA adivina entre varios."""
        Partner = self.env['res.partner']
        text = self._norm_apostrophe(text)
        if not text:
            return Partner, None
        # a. Exacto (=ilike, sin comodines, case-insensitive) sobre name.
        exact = Partner.search([('name', '=ilike', text)], limit=5)
        if len(exact) == 1:
            return exact, None
        if len(exact) >= 2:
            companies = exact.filtered('is_company')
            if len(companies) == 1:
                return companies, None
            return Partner, exact.mapped('display_name')
        # b. Exacto sobre empresas por name/display_name/ref (por si capturan clave).
        comp = Partner.search([
            '&', ('is_company', '=', True),
            '|', '|', ('name', '=ilike', text),
            ('display_name', '=ilike', text), ('ref', '=ilike', text)], limit=5)
        if len(comp) == 1:
            return comp, None
        if len(comp) >= 2:
            return Partner, comp.mapped('display_name')
        # c. Parcial (ilike): SOLO si devuelve exactamente uno.
        partial = Partner.search([('name', 'ilike', text)], limit=5)
        if len(partial) == 1:
            return partial, None
        if len(partial) >= 2:
            return Partner, partial.mapped('display_name')
        return Partner, None

    @staticmethod
    def _as_number(value):
        """Número tolerante a comas de miles ('16,000' → 16000.0)."""
        if value in (None, ''):
            return 0.0
        if isinstance(value, (int, float)):
            return float(value)
        try:
            return float(str(value).replace(',', '').strip())
        except (TypeError, ValueError):
            return 0.0


    def _resolve_uom(self, unit_text, product, warnings):
        """Unidad de la columna UNIDAD (validando categoría) o la de venta."""
        if not unit_text:
            return product.uom_id
        uom = self.env['uom.uom'].search([('name', '=', unit_text.strip())], limit=1)
        if not uom:
            uom = self.env['uom.uom'].search([('name', 'ilike', unit_text.strip())], limit=1)
        if not uom:
            warnings.append("Unidad '%s' no reconocida para %s: se usó %s." % (
                unit_text, product.display_name, product.uom_id.name))
            return product.uom_id
        if not product.uom_id._has_common_reference(uom):
            warnings.append("Unidad '%s' de otra categoría para %s: se usó %s." % (
                unit_text, product.display_name, product.uom_id.name))
            return product.uom_id
        return uom

    # --- Importación ---------------------------------------------------------
    def action_import(self):
        self.ensure_one()
        budget = self.budget_id
        if budget.state != 'borrador':
            raise UserError(
                "Solo se importa sobre un presupuesto en borrador.")
        wb = self._load_workbook()
        name = self.sheet_name or (wb.sheetnames[0] if wb.sheetnames else None)
        if not name or name not in wb.sheetnames:
            raise UserError("La hoja '%s' no existe en el archivo." % (name or ''))
        ws = wb[name]
        if budget.kind != 'presupuesto':
            raise UserError("Solo se importa sobre un presupuesto (el pronóstico se carga en "
                            "Pronóstico vigente).")
        # Errores ESTRUCTURALES abortan todo (dentro del savepoint). Layout F-P-A28-18.
        with self.env.cr.savepoint():
            imported, unmatched, warnings = self._import_monthly(ws, budget)
            budget.message_post(body=self._result_body(
                imported, unmatched, warnings))
        self.result = self._result_body(imported, unmatched, warnings, html=False)
        return {
            'type': 'ir.actions.act_window',
            'res_model': 'sgi.sales.budget.import',
            'res_id': self.id,
            'view_mode': 'form',
            'target': 'new',
        }

    def _import_monthly(self, ws, budget):
        """Layout F-P-A28-18: producto × pares '<mes> m'/'<mes> $'."""
        header_row, prod_col, unit_col, client_col, month_cols = \
            self._parse_header(ws)
        imported, unmatched, warnings, cleared = 0, [], [], set()
        for r in range(header_row + 1, (ws.max_row or header_row) + 1):
            ref = ws.cell(r, prod_col).value
            if ref is None or str(ref).strip() == '':
                continue
            product = self._match_product(ref)
            if not product:
                unmatched.append(str(ref).strip())
                continue
            unit_text = ws.cell(r, unit_col).value if unit_col else None
            uom = self._resolve_uom(unit_text, product, warnings)
            partner = False
            if client_col:
                ctext = self._norm_apostrophe(ws.cell(r, client_col).value)
                if ctext:
                    partner, candidates = self._match_partner(ctext)
                    if not partner:
                        # Cliente explícito sin resolución única: NO se adivina ni
                        # se importa como global (cambiaría el esquema y el
                        # constraint anti-doble-conteo). Se salta la fila y se reporta.
                        if candidates:
                            warnings.append(
                                "Cliente '%s' ambiguo: %s — usa el nombre completo "
                                "en el template." % (ctext, ", ".join(candidates)))
                        else:
                            warnings.append(
                                "Cliente '%s' no encontrado — crea el cliente o usa "
                                "el nombre exacto." % ctext)
                        unmatched.append("%s / cliente '%s'" % (
                            product.default_code or product.name, ctext))
                        continue
            extra = self._qb_row_extra(ws, r, partner, warnings)
            if extra is None:
                unmatched.append("%s / fila %d" % (product.default_code or product.name, r))
                continue
            if self.conflict_mode == 'replace' and product.id not in cleared:
                budget.line_ids.filtered(
                    lambda l: l.product_id == product).unlink()
                cleared.add(product.id)
            # Solo se leen CANTIDADES: las columnas '$' se ignoran (el importe lo
            # calcula la lista de precios).
            months = {}
            for (month, kind), col in month_cols.items():
                if kind != 'qty':
                    continue
                val = self._as_number(ws.cell(r, col).value)
                if val > 0:
                    months[month] = val
            for month, qty in months.items():
                if self._upsert_line(
                        budget, product, date(budget.year, month, 1), uom,
                        partner and partner.id, qty, warnings, extra):
                    imported += 1
        if any(k == 'amount' for (_m, k) in month_cols):
            warnings.append("Las columnas de importe ($) se ignoraron: el importe es "
                            "cantidad × precio × tipo de cambio del mes.")
        return imported, unmatched, warnings

    def _qb_row_extra(self, ws, row, partner, warnings):
        """Mercado y precio de la fila (columnas MERCADO, PRECIO y MONEDA de la plantilla
        3.5.0). Sin MERCADO, el del cliente; None si el mercado no se reconoce."""
        cols = self.env.cr.cache.get('qb_budget_import_cols', {}).get(self.id, {})
        extra = {}
        if cols.get('mercado'):
            text = _norm(ws.cell(row, cols['mercado']).value)
            if text:
                mercado = _MERCADO_TEXT.get(text)
                if not mercado:
                    warnings.append("Fila %d: mercado «%s» no reconocido." % (
                        row, ws.cell(row, cols['mercado']).value))
                    return None
                extra['mercado'] = mercado
        if cols.get('precio'):
            price = self._as_number(ws.cell(row, cols['precio']).value)
            if price > 0:
                extra.update(price_input=price, price_origen='excel')
                ccy_text = (str(ws.cell(row, cols['moneda']).value or '').strip().upper()
                            if cols.get('moneda') else '')
                if ccy_text:
                    currency = self.env['res.currency'].with_context(active_test=False).search(
                        [('name', '=', ccy_text)], limit=1)
                    if not currency:
                        warnings.append("Fila %d: moneda «%s» no existe; se tomó la de la "
                                        "compañía." % (row, ccy_text))
                    else:
                        extra['price_currency_id'] = currency.id
        return extra

    def _upsert_line(self, budget, product, line_date, uom, partner_id, qty, warnings, extra=None):
        """Crea/suma una línea (cantidad, y mercado y precio si la fila los trae; sin
        precio se sugiere de la lista). Errores de datos (unidad, esquema mixto, fecha
        fuera de año) se reportan y NO abortan la hoja (savepoint por línea)."""
        Line = self.env['sgi.sales.budget.line']
        domain = [('budget_id', '=', budget.id), ('product_id', '=', product.id),
                  ('date', '=', line_date),
                  ('partner_id', '=', partner_id or False)]
        try:
            with self.env.cr.savepoint():
                existing = Line.search(domain, limit=1)
                if existing and self.conflict_mode == 'add':
                    existing.qty_budget += qty
                    return True
                vals = dict(extra or {}, **{
                    'budget_id': budget.id, 'product_id': product.id,
                    'date': line_date, 'uom_id': uom.id,
                    'partner_id': partner_id or False, 'qty_budget': qty,
                })
                Line.create(vals)
                return True
        except (ValidationError, UserError) as exc:
            warnings.append("%s %s: %s" % (
                product.display_name, line_date,
                exc.args[0] if exc.args else exc))
            return False

    def _result_body(self, imported, unmatched, warnings, html=True):
        parts = ["%d línea(s) importada(s)." % imported]
        if unmatched:
            parts.append("%d producto(s) sin match: %s" % (
                len(unmatched), ", ".join(unmatched)))
        if warnings:
            parts.append("Avisos:\n- " + "\n- ".join(warnings))
        text = "\n".join(parts)
        if html:
            return text.replace("\n", "<br/>")
        return text
