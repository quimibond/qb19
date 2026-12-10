# -*- coding: utf-8 -*-
import contextlib
import logging
import time
from datetime import datetime, timedelta

import requests

from odoo import api, fields, models, _
from odoo.exceptions import UserError
from odoo.tools import config

from . import google_api
from . import libro as lector
from .volcado import TIPOS

_logger = logging.getLogger(__name__)

PARAM_CUENTA = 'qb_calidad_drive.cuenta_servicio'
# Libros que se bajan de Drive por carpeta en cada pasada. Google permite ~60 lecturas de Sheets por minuto y una
# petición de Odoo.sh se corta a los pocos minutos: se lee por lotes y el resto sigue en segundo plano.
LOTE = 20
# Segundos de trabajo por carpeta en cada pasada en segundo plano: un libro de Inspección puede traer miles de
# mediciones; al pasar este tiempo se guarda lo hecho y la acción planificada sigue en la siguiente vuelta.
TIEMPO = 120
ESTADOS = [('pendiente', "Por leer"), ('leido', "Leído"), ('omitido', "No se lee"),
           ('en_odoo', "Se captura en Odoo"), ('error', "Error")]


@contextlib.contextmanager
def _nada():
    yield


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
        """Lista la carpeta y registra sus libros; la lectura va en segundo plano (la acción planificada se lanza
        enseguida). Leer en la pantalla topaba con el límite de tiempo de una petición de Odoo.sh."""
        faltan = 0
        for carpeta in self:
            faltan += carpeta._qb_leer(limite=0) or 0
        if faltan:
            self._qb_seguir(minutos=0)
        mensaje = _("%s libro(s) por leer: se leen en segundo plano y cada uno se guarda al terminar. Actualice la "
                    "lista de libros para ver el avance.", faltan) if faltan else _("No hay libros nuevos que leer.")
        return {'type': 'ir.actions.client', 'tag': 'display_notification', 'params': {
            'type': 'info', 'title': _("Libros de Calidad en Drive"), 'message': mensaje}}

    @api.model
    def _qb_seguir(self, minutos=1):
        cron = self.env.ref('qb_calidad_drive.cron_leer_drive', raise_if_not_found=False)
        if cron:
            cron.sudo()._trigger(fields.Datetime.now() + timedelta(minutes=minutos))

    def action_ver_libros(self):
        self.ensure_one()
        action = self.env['ir.actions.act_window']._for_xml_id('qb_calidad_drive.qb_calidad_drive_libro_action')
        action.update(domain=[('carpeta_id', '=', self.id)], context={'active_test': False})
        return action

    # ------------------------------------------------------------------ lectura
    def _qb_leer(self, forzar=False, limite=LOTE):
        """Lista la carpeta (y subcarpetas), registra los libros y lee un lote de los principales que cambiaron
        (``limite`` = 0: solo registra). Devuelve cuántos libros quedan por leer."""
        self.ensure_one()
        Libro = self.env['qb.calidad.drive.libro'].with_context(active_test=False)
        try:
            cliente = self._qb_cliente()
            archivos = cliente.listar(self.folder_id)
        except google_api.ErrorGoogle as exc:
            self.write({'leido_el': fields.Datetime.now(), 'lectura': _("No se pudo leer la carpeta: %s", exc)})
            return 0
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
        leidos, faltan = libros._qb_leer(cliente, forzar=forzar, limite=limite)
        resumen = dict.fromkeys([k for k, _l in ESTADOS], 0)
        for lib in libros:
            resumen[lib.estado] += 1
        etiquetas = dict(ESTADOS)
        self.write({'leido_el': fields.Datetime.now(), 'lectura': _(
            "%(n)s libro(s) en la carpeta; %(l)s leído(s) en esta pasada y %(f)s por leer (siguen en segundo "
            "plano); %(q)s ya no están en Drive (se archivaron con sus mediciones). Por estado: %(e)s.",
            n=len(libros), l=leidos, f=faltan, q=len(quitados),
            e=', '.join('%s %s' % (etiquetas[k], v) for k, v in resumen.items() if v))})
        return faltan

    @api.model
    def _qb_en_prueba(self):
        # Odoo 19 ya no trae ``registry.in_test_mode`` (1.0.2 lo llamaba y la acción planificada fallaba antes de
        # leer); en pruebas no se confirma.
        en_prueba = getattr(self.env.registry, 'in_test_mode', None)
        return bool((en_prueba and en_prueba()) or config['test_enable'])

    @api.model
    def cron_qb_leer_drive(self):
        """Cada hora (y cada minuto mientras queden libros por leer): un lote por carpeta. Una carpeta que falla no
        detiene a las demás."""
        faltan = 0
        # Cada libro se guarda al terminar (qb_guardar), salvo en las pruebas, que no pueden guardar.
        guardar = not self._qb_en_prueba()
        for carpeta in self.search([]):
            try:
                with self.env.cr.savepoint() if not guardar else _nada():
                    faltan += carpeta.with_context(qb_guardar=guardar)._qb_leer() or 0
                if guardar:
                    self.env.cr.commit()
            except Exception as exc:  # noqa: BLE001 — se anota y sigue con la siguiente carpeta
                if guardar:
                    self.env.cr.rollback()
                _logger.exception("No se pudo leer la carpeta de Drive %s", carpeta.id)
                carpeta.write({'leido_el': fields.Datetime.now(), 'lectura': _("Error al leer: %s", exc)})
                if guardar:
                    self.env.cr.commit()
        if faltan:
            self._qb_seguir()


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

    def _qb_por_leer(self, forzar=False):
        """¿Hay que bajar este libro de Drive? Los que no son el libro principal se omiten sin bajarse."""
        self.ensure_one()
        if self.estado == 'en_odoo' and not forzar:
            return False
        if forzar or self.modificado_leido != self.modificado_drive:
            return True
        if self.estado == 'error':
            # Sin cambios en Drive, un libro con error (sin producto, límite de Google) se reintenta cada hora: si
            # se reintentara en cada pasada, la lectura en segundo plano nunca terminaría.
            return not self.leido_el or self.leido_el < fields.Datetime.now() - timedelta(hours=1)
        return self.estado == 'pendiente'

    def _qb_leer(self, cliente, forzar=False, limite=None):
        """Lee los libros que cambiaron, a lo más ``limite`` (los nunca leídos primero). Devuelve ``(leídos,
        faltan)``.

        1. Los que no son el libro principal (plantillas, copias, versiones) no se leen.
        2. De los demás se baja CAPTURA LAB si cambiaron en Drive y se saca el artículo del encabezado.
        3. Si dos libros del mismo tipo son del mismo artículo, vale el modificado más recientemente; los otros
           no se leen y pierden sus mediciones (traerían los mismos rollos dos veces).
        4. Si el artículo ya se captura en un libro de Odoo, el de Drive deja de leerse y conserva lo que ya pasó.
        """
        hojas, pendientes = {}, self.browse()
        for libro in self:
            motivo = google_api.motivo_no_principal(libro.name)
            if motivo:
                if libro.estado != 'omitido' or libro.motivo != motivo:
                    libro._qb_omitir(motivo)
                continue
            if libro._qb_por_leer(forzar):
                pendientes |= libro
        pendientes = pendientes.sorted(lambda lib: (bool(lib.leido_el), lib.leido_el or datetime.min, lib.id))
        faltan = 0
        if limite is not None and len(pendientes) > limite:
            faltan = len(pendientes) - limite
            pendientes = pendientes[:limite]
        for libro in pendientes:
            try:
                valores = cliente.valores(libro.file_id, lector.HOJA_CAPTURA)
            except google_api.ErrorGoogle as exc:
                libro.write({'estado': 'error', 'motivo': False, 'leido_el': fields.Datetime.now(),
                             'modificado_leido': libro.modificado_drive,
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
        leidos, inicio, guardar = 0, time.monotonic(), self.env.context.get('qb_guardar')
        for libro_id, celdas in hojas.items():
            if guardar and time.monotonic() - inicio > TIEMPO:
                faltan += 1  # sigue en la siguiente pasada: su versión de Drive aún no se marca como leída
                continue
            libro = self.browse(libro_id)
            if libro._qb_en_odoo():
                libro.write({'estado': 'en_odoo', 'motivo': _("El artículo ya se captura en un libro de Odoo: "
                                                              "este deja de leerse y conserva sus mediciones.")})
                continue
            # 1.0.8: un libro que truena queda en «Error» con su motivo y los demás siguen (antes se caía la carpeta
            # entera y la relectura no avanzaba).
            try:
                with self.env.cr.savepoint():
                    libro._qb_volcar(celdas)
            except Exception as exc:  # noqa: BLE001 — se anota en el libro y sigue con el siguiente
                _logger.exception("No se pudo leer el libro de Drive %s", libro.id)
                libro.write({'estado': 'error', 'motivo': _("Error al leer: %s", exc), 'leido_el': fields.Datetime.now(),
                             'modificado_leido': libro.modificado_drive, 'lectura': False})
                if guardar:
                    self.env.cr.commit()
                continue
            leidos += 1
            if guardar:
                self.env.cr.commit()
        return leidos, faltan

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
                        'modificado_leido': self.modificado_drive,
                        'motivo': _("Sin producto en Odoo para el artículo «%s» del encabezado.",
                                    self.articulo or '?'),
                        'lectura': False})
            return
        partes = Volcado._qb_volcar(celdas, producto, self.tipo, _("Libro de Drive «%s»", self.name),
                                    'drive %s' % self.id, self.check_ids.sudo(), {'qb_drive_libro_id': self.id})
        self.write({'estado': 'leido', 'motivo': False, 'product_id': producto.id, 'leido_el': ahora,
                    'modificado_leido': self.modificado_drive, 'lectura': '\n'.join(partes)})

    def action_leer(self):
        """1.0.7: el libro se vuelve a leer en segundo plano (como la carpeta): un libro grande de Inspección leído
        dentro de la petición se cortaba por tiempo en Odoo.sh."""
        try:
            self.env['qb.calidad.drive.carpeta']._qb_cliente()
        except google_api.ErrorGoogle as exc:
            raise UserError(str(exc)) from exc
        self.write({'modificado_leido': False})
        self.env['qb.calidad.drive.carpeta']._qb_seguir(minutos=0)
        return {'type': 'ir.actions.client', 'tag': 'display_notification', 'params': {
            'type': 'info', 'title': _("Libros de Calidad en Drive"),
            'message': _("Se lee en segundo plano en uno o dos minutos. Actualice el libro para ver el resultado.")}}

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
