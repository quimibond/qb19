# -*- coding: utf-8 -*-
import logging
from datetime import datetime

import requests

from odoo import api, fields, models, _
from odoo.exceptions import UserError

from . import google_api
from . import libro as lector
from .volcado import TIPOS

_logger = logging.getLogger(__name__)

PARAM_CUENTA = 'qb_calidad_drive.cuenta_servicio'
ESTADOS = [('pendiente', "Por leer"), ('leido', "Leído"), ('omitido', "No se lee"),
           ('en_odoo', "Se captura en Odoo"), ('error', "Error")]


def _fecha_google(texto):
    """«2026-12-10T02:45:45.071Z» → datetime UTC sin zona (como guarda Odoo)."""
    if not texto:
        return False
    return datetime.strptime(texto[:19], '%Y-%m-%dT%H:%M:%S')


class QbCalidadDriveCarpeta(models.Model):
    _name = 'qb.calidad.drive.carpeta'
    _description = "Carpeta de libros de Calidad en Google Drive"
    _order = 'tipo, name'

    name = fields.Char(string="Carpeta", required=True)
    folder_id = fields.Char(string="Id de la carpeta en Drive", required=True,
                            help="Lo que sigue a /folders/ en el enlace de la carpeta.")
    tipo = fields.Selection(TIPOS, string="Libros de", required=True)
    active = fields.Boolean(default=True)
    libro_ids = fields.One2many('qb.calidad.drive.libro', 'carpeta_id', string="Libros")
    libro_count = fields.Integer(string="Número de libros", compute='_compute_libro_count')
    leido_el = fields.Datetime(string="Leída el", readonly=True, copy=False)
    lectura = fields.Text(string="Resultado de la lectura", readonly=True, copy=False)

    _folder_unico = models.Constraint('unique(folder_id)', "Esa carpeta de Drive ya está registrada.")

    def _compute_libro_count(self):
        data = self.env['qb.calidad.drive.libro']._read_group(
            [('carpeta_id', 'in', self.ids)], ['carpeta_id'], ['__count'])
        counts = {carpeta.id: n for carpeta, n in data}
        for carpeta in self:
            carpeta.libro_count = counts.get(carpeta.id, 0)

    # ------------------------------------------------------------------ cliente de Google
    @api.model
    def _qb_cliente(self):
        texto = self.env['ir.config_parameter'].sudo().get_param(PARAM_CUENTA)
        if not texto:
            raise google_api.ErrorGoogle(_(
                "Falta la llave de la cuenta de servicio de Google (parámetro del sistema %s).", PARAM_CUENTA))
        return google_api.Cliente(google_api.leer_cuenta(texto), requests)

    def action_probar(self):
        self.ensure_one()
        try:
            datos = self._qb_cliente().carpeta(self.folder_id)
        except google_api.ErrorGoogle as exc:
            raise UserError(_("Odoo no puede ver la carpeta: %s", exc)) from exc
        return {'type': 'ir.actions.client', 'tag': 'display_notification', 'params': {
            'type': 'success', 'title': _("Acceso a Drive"),
            'message': _("Odoo ve la carpeta «%s».", datos.get('name') or self.folder_id)}}

    def action_leer(self):
        for carpeta in self:
            carpeta._qb_leer(forzar=True)
        return True

    def action_ver_libros(self):
        self.ensure_one()
        action = self.env['ir.actions.act_window']._for_xml_id('qb_calidad_drive.qb_calidad_drive_libro_action')
        action.update(domain=[('carpeta_id', '=', self.id)], context={'active_test': False})
        return action

    # ------------------------------------------------------------------ lectura
    def _qb_leer(self, forzar=False):
        """Lista la carpeta (y subcarpetas), registra los libros y lee los principales que cambiaron."""
        self.ensure_one()
        Libro = self.env['qb.calidad.drive.libro'].with_context(active_test=False)
        try:
            cliente = self._qb_cliente()
            archivos = cliente.listar(self.folder_id)
        except google_api.ErrorGoogle as exc:
            self.write({'leido_el': fields.Datetime.now(), 'lectura': _("No se pudo leer la carpeta: %s", exc)})
            return
        actuales = {lib.file_id: lib for lib in Libro.search([('carpeta_id', '=', self.id)])}
        vistos = set()
        for f in archivos:
            vistos.add(f['id'])
            vals = {'name': f.get('name') or f['id'], 'ruta': f.get('ruta') or '',
                    'modificado_drive': _fecha_google(f.get('modifiedTime')), 'active': True}
            libro = actuales.get(f['id'])
            if libro:
                libro.write(vals)
            else:
                actuales[f['id']] = Libro.create(dict(vals, file_id=f['id'], carpeta_id=self.id))
        quitados = Libro.browse([lib.id for fid, lib in actuales.items() if fid not in vistos and lib.active])
        quitados.write({'active': False})
        libros = Libro.browse([lib.id for fid, lib in actuales.items() if fid in vistos])
        leidos = libros._qb_leer(cliente, forzar=forzar)
        resumen = dict.fromkeys([k for k, _l in ESTADOS], 0)
        for lib in libros:
            resumen[lib.estado] += 1
        etiquetas = dict(ESTADOS)
        self.write({'leido_el': fields.Datetime.now(), 'lectura': _(
            "%(n)s libro(s) en la carpeta; %(l)s leído(s) en esta pasada; %(q)s ya no están en Drive (se archivaron "
            "con sus mediciones). Por estado: %(e)s.", n=len(libros), l=leidos, q=len(quitados),
            e=', '.join('%s %s' % (etiquetas[k], v) for k, v in resumen.items() if v))})

    @api.model
    def cron_qb_leer_drive(self):
        """Cada hora: las carpetas activas. Una carpeta que falla no detiene a las demás."""
        for carpeta in self.search([]):
            try:
                with self.env.cr.savepoint():
                    carpeta._qb_leer()
            except Exception as exc:  # noqa: BLE001 — se anota y sigue con la siguiente carpeta
                _logger.exception("No se pudo leer la carpeta de Drive %s", carpeta.id)
                carpeta.write({'leido_el': fields.Datetime.now(), 'lectura': _("Error al leer: %s", exc)})


class QbCalidadDriveLibro(models.Model):
    _name = 'qb.calidad.drive.libro'
    _description = "Libro de Calidad en Google Drive"
    _order = 'tipo, articulo, name'

    name = fields.Char(string="Archivo", required=True, readonly=True)
    file_id = fields.Char(string="Id en Drive", required=True, readonly=True, index=True)
    ruta = fields.Char(string="Subcarpeta", readonly=True)
    carpeta_id = fields.Many2one('qb.calidad.drive.carpeta', string="Carpeta", required=True, readonly=True,
                                 ondelete='cascade', index=True)
    tipo = fields.Selection(related='carpeta_id.tipo', store=True, string="Libro de")
    active = fields.Boolean(default=True)
    articulo = fields.Char(string="Artículo", readonly=True, index=True,
                           help="Clave del encabezado de la hoja CAPTURA LAB («ARTICULO»).")
    product_id = fields.Many2one('product.product', string="Producto", readonly=True)
    estado = fields.Selection(ESTADOS, string="Estado", default='pendiente', required=True, readonly=True)
    motivo = fields.Char(string="Motivo", readonly=True, help="Por qué no se lee o qué falta.")
    modificado_drive = fields.Datetime(string="Modificado en Drive", readonly=True)
    modificado_leido = fields.Datetime(string="Versión leída", readonly=True, copy=False)
    leido_el = fields.Datetime(string="Leído el", readonly=True, copy=False)
    lectura = fields.Text(string="Resultado de la lectura", readonly=True, copy=False)
    check_ids = fields.One2many('quality.check', 'qb_drive_libro_id', string="Mediciones")
    check_count = fields.Integer(string="Número de mediciones", compute='_compute_check_count')
    url = fields.Char(string="Enlace", compute='_compute_url')

    _file_unico = models.Constraint('unique(file_id)', "Ese archivo de Drive ya está registrado.")

    def _compute_check_count(self):
        data = self.env['quality.check'].sudo()._read_group(
            [('qb_drive_libro_id', 'in', self.ids)], ['qb_drive_libro_id'], ['__count'])
        counts = {libro.id: n for libro, n in data}
        for libro in self:
            libro.check_count = counts.get(libro.id, 0)

    @api.depends('file_id')
    def _compute_url(self):
        for libro in self:
            libro.url = 'https://docs.google.com/spreadsheets/d/%s/edit' % libro.file_id if libro.file_id else False

    def _qb_en_odoo(self):
        """¿El artículo ya se captura en un libro de Odoo? Lo responde el puente con los libros de
        ``quimibond_hojas_calidad``; sin ese módulo, nunca."""
        self.ensure_one()
        return False

    def _qb_leer(self, cliente, forzar=False):
        """Lee los libros que cambiaron. Devuelve cuántos se leyeron.

        1. Los que no son el libro principal (plantillas, copias, versiones) no se leen.
        2. De los demás se baja CAPTURA LAB si cambiaron en Drive y se saca el artículo del encabezado.
        3. Si dos libros del mismo tipo son del mismo artículo, vale el modificado más recientemente; los otros
           no se leen y pierden sus mediciones (traerían los mismos rollos dos veces).
        4. Si el artículo ya se captura en un libro de Odoo, el de Drive deja de leerse y conserva lo que ya pasó.
        """
        hojas = {}
        for libro in self:
            motivo = google_api.motivo_no_principal(libro.name)
            if motivo:
                libro._qb_omitir(motivo)
                continue
            if libro.estado == 'en_odoo' and not forzar:
                continue
            if not forzar and libro.estado in ('leido', 'omitido') and libro.modificado_leido == libro.modificado_drive:
                continue
            try:
                valores = cliente.valores(libro.file_id, lector.HOJA_CAPTURA)
            except google_api.ErrorGoogle as exc:
                libro.write({'estado': 'error', 'motivo': False, 'leido_el': fields.Datetime.now(),
                             'lectura': _("No se pudo bajar la hoja: %s", exc)})
                continue
            if valores is None:
                libro._qb_omitir(_("No tiene la hoja «%s».", lector.HOJA_CAPTURA))
                continue
            celdas = google_api.a_celdas(valores)
            articulo = google_api.articulo_del_libro(celdas)
            libro.articulo = articulo
            hojas[libro.id] = celdas
        # 3. Un libro por artículo y tipo (entre todos los de la base, no solo los de esta pasada).
        todos = self.search([('articulo', '!=', False), ('estado', 'not in', ('omitido',)),
                             ('active', '=', True)]) | self.browse(list(hojas))
        grupos = {}
        for libro in todos:
            if libro.articulo and not google_api.motivo_no_principal(libro.name):
                grupos.setdefault((libro.tipo, libro.articulo), []).append(libro.id)
        for ids in grupos.values():
            orden = self.browse(ids).sorted(lambda lib: (lib.modificado_drive or datetime.min, lib.id), reverse=True)
            for perdedor in orden[1:]:
                perdedor._qb_omitir(_("Hay otro libro más reciente del mismo artículo: %s.", orden[0].name))
                hojas.pop(perdedor.id, None)
        leidos = 0
        for libro_id, celdas in hojas.items():
            libro = self.browse(libro_id)
            if libro._qb_en_odoo():
                libro.write({'estado': 'en_odoo', 'motivo': _("El artículo ya se captura en un libro de Odoo: "
                                                              "este deja de leerse y conserva sus mediciones.")})
                continue
            libro._qb_volcar(celdas)
            leidos += 1
        return leidos

    def _qb_omitir(self, motivo):
        self.ensure_one()
        if self.check_ids:
            self.check_ids.sudo().unlink()
        self.write({'estado': 'omitido', 'motivo': motivo, 'leido_el': fields.Datetime.now(),
                    'modificado_leido': self.modificado_drive, 'product_id': False})

    def _qb_volcar(self, celdas):
        self.ensure_one()
        Volcado = self.env['qb.calidad.volcado']
        producto = Volcado._qb_producto(self.articulo)
        ahora = fields.Datetime.now()
        if not self.articulo or not producto:
            self.write({'estado': 'error', 'leido_el': ahora, 'product_id': False,
                        'motivo': _("Sin producto en Odoo para el artículo «%s» del encabezado.",
                                    self.articulo or '?'),
                        'lectura': False})
            return
        partes = Volcado._qb_volcar(celdas, producto, self.tipo, _("Libro de Drive «%s»", self.name),
                                    'drive %s' % self.id, self.check_ids.sudo(), {'qb_drive_libro_id': self.id})
        self.write({'estado': 'leido', 'motivo': False, 'product_id': producto.id, 'leido_el': ahora,
                    'modificado_leido': self.modificado_drive, 'lectura': '\n'.join(partes)})

    def action_leer(self):
        try:
            cliente = self.env['qb.calidad.drive.carpeta']._qb_cliente()
        except google_api.ErrorGoogle as exc:
            raise UserError(str(exc)) from exc
        self._qb_leer(cliente, forzar=True)
        return True

    def action_ver_mediciones(self):
        self.ensure_one()
        return {
            'type': 'ir.actions.act_window', 'name': _("Mediciones de %s", self.name), 'res_model': 'quality.check',
            'view_mode': 'list,pivot,graph,form', 'domain': [('qb_drive_libro_id', '=', self.id)],
            'context': {'create': False},
        }

    def action_abrir_drive(self):
        self.ensure_one()
        return {'type': 'ir.actions.act_url', 'url': self.url, 'target': 'new'}
