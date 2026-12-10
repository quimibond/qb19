# -*- coding: utf-8 -*-
"""Vales de despensa a varios trabajadores en la lista de incidencias (1.54.0).

Lo que en NOI es «Movimientos a la nómina» → «Per/Ded a varios trabajadores» o
la importación del archivo (correo de Lorena, 10-dic-2026, semana 51):

* **Importar la plantilla de NOI** (Excel .xls/.xlsx o CSV) tal cual: una fila
  por trabajador con su clave sin prefijo, ``P`` 14 y el monto. Se llena la
  columna «Vales de despensa» de quien venga en el archivo.
* **Mismo importe a todos** los de la lista (850 por persona, por ejemplo).

«Pasar a recibos» escribe la columna en la entrada ``VALES`` del recibo, que
suma la regla ``MEAL_VOUCHER_PERIOD``. No toca recibos: solo la lista."""
import base64
import csv
import io

from odoo import _, fields, models
from odoo.exceptions import UserError

from ..models import movimientos_noi as mov


def _filas_del_archivo(contenido, nombre):
    nombre = (nombre or '').lower()
    if nombre.endswith('.xlsx'):
        try:
            import openpyxl
        except ImportError:
            raise UserError(_("No está instalado openpyxl para leer .xlsx; guárdelo como .xls o CSV."))
        libro = openpyxl.load_workbook(io.BytesIO(contenido), read_only=True, data_only=True)
        return [list(f) for f in libro.worksheets[0].iter_rows(values_only=True)]
    if nombre.endswith('.xls'):
        try:
            import xlrd
        except ImportError:
            raise UserError(_("No está instalado xlrd para leer .xls; guárdelo como .xlsx o CSV."))
        hoja = xlrd.open_workbook(file_contents=contenido).sheet_by_index(0)
        return [hoja.row_values(r) for r in range(hoja.nrows)]
    if nombre.endswith('.csv') or nombre.endswith('.txt'):
        for codificacion in ('utf-8-sig', 'latin-1'):
            try:
                texto = contenido.decode(codificacion)
                break
            except UnicodeDecodeError:
                continue
        dialecto = csv.Sniffer().sniff(texto[:2048], delimiters=',;\t') if texto.strip() else csv.excel
        return list(csv.reader(io.StringIO(texto), dialecto))
    raise UserError(_("Suba la plantilla en Excel (.xls o .xlsx) o CSV."))


class NominaIncidenciasImportar(models.TransientModel):
    _name = 'qb.nomina.incidencias.importar'
    _description = 'Vales de despensa a varios trabajadores'

    incidencias_id = fields.Many2one('qb.nomina.incidencias', string="Lista de incidencias", required=True,
                                     ondelete='cascade')
    modo = fields.Selection([('archivo', "Importar la plantilla de NOI"), ('todos', "Mismo importe a todos")],
                            string="Cómo", required=True, default='archivo')
    archivo = fields.Binary(string="Archivo")
    archivo_nombre = fields.Char(string="Nombre del archivo")
    importe = fields.Float(string="Importe por persona", digits=(10, 2))
    reemplazar = fields.Boolean(
        string="Quitar los vales de quien no venga en el archivo", default=False,
        help="Apagado: solo cambia a quien viene en el archivo. Encendido: los demás quedan en cero.")

    def action_aplicar(self):
        self.ensure_one()
        lista = self.incidencias_id
        if lista.state == 'pasada':
            raise UserError(_("La lista ya se pasó a recibos. Regrésela a borrador, cargue los vales y vuelva a "
                              "pasarla."))
        if not lista.linea_ids:
            raise UserError(_("La lista no tiene personas. Genérela desde el checador primero."))
        if self.modo == 'todos':
            if self.importe <= 0:
                raise UserError(_("Escriba el importe por persona."))
            lista.linea_ids.write({'vales': self.importe})
            lista.message_post(body=_("Vales de despensa: %(i)s a las %(n)s personas de la lista.",
                                      i='{:,.2f}'.format(self.importe), n=len(lista.linea_ids)))
            return {'type': 'ir.actions.act_window_close'}

        if not self.archivo:
            raise UserError(_("Suba el archivo de movimientos."))
        filas = _filas_del_archivo(base64.b64decode(self.archivo), self.archivo_nombre)
        prefijo = mov.PREFIJOS.get(lista.nomina or 'semanal', 'S')
        try:
            movimientos, avisos = mov.leer_movimientos(filas, prefijo)
        except ValueError as e:
            raise UserError(str(e))
        vales = movimientos.get('vales', {})
        if not vales:
            raise UserError(_("El archivo no trae vales de despensa (P 14).\n%s", '\n'.join(avisos[:20])))
        por_ref = {(l.registro or '').upper(): l for l in lista.linea_ids}
        no_estan = sorted((r for r in vales if r not in por_ref), key=mov.orden_referencia)
        if no_estan:
            raise UserError(_(
                "Estas claves del archivo no están en la lista %(lista)s: %(refs)s. Revise el archivo (¿otra "
                "nómina, baja o sin contrato?). No se cargó nada.", lista=lista.display_name,
                refs=', '.join(no_estan)))
        if self.reemplazar:
            lista.linea_ids.filtered(lambda l: (l.registro or '').upper() not in vales).write({'vales': 0.0})
        for ref, monto in vales.items():
            por_ref[ref].vales = monto
        cuerpo = _("Vales de despensa importados de «%(f)s»: %(n)s personas por %(t)s.",
                   f=self.archivo_nombre or '', n=len(vales), t='{:,.2f}'.format(sum(vales.values())))
        if avisos:
            cuerpo += ' ' + _("No se tomaron: %s", ' '.join(avisos))
        lista.message_post(body=cuerpo)
        return {'type': 'ir.actions.act_window_close'}
