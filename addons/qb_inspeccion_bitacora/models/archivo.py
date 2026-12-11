# -*- coding: utf-8 -*-
"""Archivo de la bitácora de Inspección: llega por correo (alias «bitacora-inspeccion») o se sube a mano, y un cron
lo lee en segundo plano.

Cada archivo trae la bitácora completa del año, así que leerlo es comparar: lo que ya estaba igual no se toca, lo nuevo
se agrega y lo que desapareció dentro de sus fechas (se corrigió en el Excel) se quita. Quitar solo se hace con el
archivo más reciente y si trae la hoja «Lecturas»; más de 50 rollos solo si no pasan del 5 % de lo que hay en esas
fechas (un archivo recortado no borra el historial)."""
import base64
import hashlib
import logging
from email.message import Message

from odoo import _, api, fields, models
from odoo.exceptions import UserError

from . import lectura

_logger = logging.getLogger(__name__)

LOTE_CREAR = 2000
MAX_BORRAR = 0.05
BORRAR_SIEMPRE = 50  # hasta 50 rollos corregidos se quitan siempre
EXTENSIONES = ('.xlsx', '.xlsm')


class QbInspeccionArchivo(models.Model):
    _name = 'qb.inspeccion.archivo'
    _description = 'Archivo de la bitácora de Inspección'
    _inherit = ['mail.thread']
    _order = 'fecha desc, id desc'

    name = fields.Char(string="Archivo", required=True, default=lambda self: _("Bitácora de Inspección"),
                       tracking=True)
    fecha = fields.Datetime(string="Recibido", default=fields.Datetime.now, required=True, index=True)
    datas = fields.Binary(string="Excel", attachment=True)
    checksum = fields.Char(string="Huella del archivo", readonly=True, index=True, copy=False)
    origen = fields.Selection([('manual', 'Subido a mano'), ('correo', 'Correo')], string="Origen", default='manual',
                              required=True, readonly=True)
    email_from = fields.Char(string="Remitente", readonly=True)
    state = fields.Selection([
        ('borrador', 'Sin leer'), ('pendiente', 'En cola'), ('leido', 'Leído'), ('repetido', 'Repetido'),
        ('descartado', 'Descartado'), ('error', 'Con error'),
    ], string="Estado", default='borrador', required=True, tracking=True, copy=False)
    fecha_desde = fields.Date(string="Rollos desde", readonly=True, copy=False)
    fecha_hasta = fields.Date(string="Rollos hasta", readonly=True, copy=False)
    rollos_archivo = fields.Integer(string="Rollos en el archivo", readonly=True, copy=False)
    rollos_nuevos = fields.Integer(string="Rollos nuevos", readonly=True, copy=False)
    rollos_quitados = fields.Integer(string="Rollos quitados", readonly=True, copy=False)
    descartados = fields.Integer(string="Renglones descartados", readonly=True, copy=False)
    folios = fields.Integer(string="Folios (2024–2025)", readonly=True, copy=False)
    resumen = fields.Text(string="Resumen de la lectura", readonly=True, copy=False)
    rollo_ids = fields.One2many('qb.inspeccion.rollo', 'archivo_id', string="Rollos que agregó")

    # ------------------------------------------------------------------------------------------------ acciones
    def action_leer(self):
        for archivo in self:
            if not archivo.datas:
                raise UserError(_("Adjunte el Excel de la bitácora antes de leerlo."))
            contenido = base64.b64decode(archivo.datas)
            archivo.checksum = hashlib.sha1(contenido).hexdigest()
            archivo.state = 'pendiente'
        self.env.ref('qb_inspeccion_bitacora.cron_leer_bitacora').sudo()._trigger()
        return True

    def action_ver_rollos(self):
        self.ensure_one()
        action = self.env['ir.actions.act_window']._for_xml_id('qb_inspeccion_bitacora.qb_inspeccion_rollo_action')
        action.update(domain=[('archivo_id', '=', self.id)], context={'create': False})
        return action

    # ------------------------------------------------------------------------------------------------ correo
    @api.model
    def _qb_dominios(self):
        valor = self.env['ir.config_parameter'].sudo().get_param('qb_inspeccion_bitacora.dominios', 'quimibond.com')
        return [d.strip().lower().lstrip('@') for d in valor.split(',') if d.strip()]

    @api.model
    def message_new(self, msg_dict, custom_values=None):
        """Un archivo por correo con su Excel; si trae varios, el que dice «INSPECCI» en el nombre."""
        email_from = msg_dict.get('email_from') or ''
        adjuntos = []
        for att in msg_dict.get('attachments') or []:
            nombre, contenido = att[0] or '', att[1]
            if isinstance(contenido, Message):
                contenido = contenido.as_bytes()
            elif isinstance(contenido, str):
                contenido = contenido.encode('utf-8')
            if contenido and nombre.lower().endswith(EXTENSIONES):
                adjuntos.append((nombre, contenido))
        adjuntos.sort(key=lambda a: 'INSPECCI' not in a[0].upper())
        valores = dict(custom_values or {}, origen='correo', email_from=email_from,
                       name=msg_dict.get('subject') or _("Bitácora de Inspección"))
        dominio_ok = any(email_from.lower().rstrip('>').endswith('@' + d) for d in self._qb_dominios())
        if adjuntos and dominio_ok:
            nombre, contenido = adjuntos[0]
            valores.update(name=nombre, datas=base64.b64encode(contenido))
        archivo = super().message_new(msg_dict, custom_values=valores)
        if not dominio_ok:
            archivo.state = 'descartado'
            archivo.resumen = _("El remitente %s no es de un dominio permitido (parámetro "
                                "qb_inspeccion_bitacora.dominios).", email_from)
        elif not adjuntos:
            archivo.state = 'descartado'
            archivo.resumen = _("El correo no trae un Excel.")
        else:
            archivo.action_leer()
        return archivo

    # ------------------------------------------------------------------------------------------------ lectura
    @api.model
    def cron_qb_leer(self):
        """Lee los archivos en cola, del más viejo al más nuevo. Se puede cortar y volver a correr: lo ya
        cargado no se repite."""
        for archivo in self.search([('state', '=', 'pendiente')], order='fecha, id'):
            try:
                archivo.with_context(qb_commit=True)._qb_leer()
            except Exception as e:  # noqa: BLE001 (un archivo malo no detiene la cola)
                self.env.cr.rollback()
                self.env.invalidate_all()
                _logger.exception("Bitácora de Inspección: no se pudo leer el archivo %s", archivo.id)
                archivo.write({'state': 'error', 'resumen': _("No se pudo leer: %s", e)})
            self._qb_commit()

    def _qb_commit(self):
        if self.env.context.get('qb_commit'):
            self.env.cr.commit()  # pylint: disable=invalid-commit

    def _qb_leer(self):
        self.ensure_one()
        contenido = base64.b64decode(self.datas or b'')
        checksum = hashlib.sha1(contenido).hexdigest()
        repetido = self.search([('id', '!=', self.id), ('checksum', '=', checksum), ('state', '=', 'leido')], limit=1)
        if repetido:
            self.write({'state': 'repetido', 'checksum': checksum,
                        'resumen': _("Es el mismo Excel que «%s» (%s); no se volvió a leer.",
                                     repetido.name, repetido.fecha)})
            return
        datos = lectura.leer_archivo(contenido)
        if not datos['rollos'] and not datos['folios']:
            self.write({'state': 'descartado', 'checksum': checksum,
                        'resumen': _("No se encontró una hoja con la bitácora (ARTICULO, CLAVE, MTS, LOTE, FOLIO, "
                                     "DIA) ni con folios (CONSECUTIVO). Hojas: %s", ', '.join(datos['hojas']) or '-')})
            return
        n_folios = self._qb_cargar_folios(datos['folios'])
        nuevos, quitados, nota = self._qb_cargar_rollos(datos)
        fechas = [r['fecha'] for r in datos['rollos']]
        motivos = {}
        for d in datos['descartados']:
            clave = d['motivo'].split(' (')[0]
            motivos[clave] = motivos.get(clave, 0) + 1
        resumen = [
            _("Hojas leídas: %s.", ', '.join(datos['hojas'])),
            _("Rollos en el archivo: %(n)s (%(d)s a %(h)s); nuevos: %(nu)s; quitados: %(q)s.",
              n=len(datos['rollos']), d=min(fechas) if fechas else '-', h=max(fechas) if fechas else '-',
              nu=nuevos, q=quitados),
            _("Folios de liberación (hojas CONSECUTIVO): %s.", n_folios),
            _("Renglones descartados: %s.", len(datos['descartados'])) + (
                ' ' + ', '.join('%s: %s' % m for m in sorted(motivos.items())) if motivos else ''),
        ]
        if nota:
            resumen.append(nota)
        ejemplos = datos['descartados'][:15]
        if ejemplos:
            resumen.append(_("Ejemplos de descartados: %s", '; '.join(
                '%s fila %s %s' % (d.get('hoja', ''), d['fila'], d['motivo']) for d in ejemplos)))
        self.write({
            'state': 'leido', 'checksum': checksum, 'fecha_desde': min(fechas) if fechas else False,
            'fecha_hasta': max(fechas) if fechas else False, 'rollos_archivo': len(datos['rollos']),
            'rollos_nuevos': nuevos, 'rollos_quitados': quitados, 'descartados': len(datos['descartados']),
            'folios': n_folios, 'resumen': '\n'.join(resumen),
        })

    # --- catálogos -------------------------------------------------------------------------------------------
    def _qb_productos(self, articulos):
        Product = self.env['product.product'].sudo().with_context(active_test=False)
        productos = {}
        for p in Product.search([('default_code', 'in', list(articulos))], order='active, id'):
            productos[p.default_code.upper()] = p  # el activo gana (va después)
        return productos

    def _qb_defectos(self, codigos):
        Defecto = self.env['qb.inspeccion.defecto'].sudo().with_context(active_test=False)
        defectos = {d.code: d.id for d in Defecto.search([('code', 'in', list(codigos))])}
        faltan = sorted(set(codigos) - set(defectos))
        if faltan:
            for d in Defecto.create([{'code': c, 'name': c, 'en_catalogo': False} for c in faltan]):
                defectos[d.code] = d.id
        return defectos

    def _qb_lotes(self, orden, producto, cache):
        if not orden or not producto:
            return []
        clave = (orden, producto.id)
        if clave not in cache:
            cache[clave] = self.env['qb.calidad.volcado'].with_context(
                qb_lotes_cache=cache.setdefault('_volcado', {}))._qb_lote_por_orden(orden, producto).ids
        return cache[clave]

    def _qb_cargar_folios(self, folios):
        if not folios:
            return 0
        Folio = self.env['qb.inspeccion.folio'].sudo()
        existentes = {f.folio: f for f in Folio.search([('folio', 'in', [f['folio'] for f in folios])])}
        productos = self._qb_productos({f['articulo'] for f in folios if f['articulo']})
        cache, crear = {}, []
        for f in folios:
            producto = productos.get(f['articulo'])
            vals = {
                'folio': f['folio'], 'fecha': f['fecha'] or False, 'articulo': f['articulo'],
                'product_id': producto.id if producto else False, 'clave': f['clave'], 'lote_texto': f['lote'],
                'orden': f['orden'] or False, 'cantidad': f['cantidad'], 'metros': f['metros'] or 0.0,
                'estiramiento': f['estiramiento'] or 0.0, 'archivo_id': self.id,
                'lot_ids': [(6, 0, self._qb_lotes(f['orden'], producto, cache))],
            }
            if f['folio'] in existentes:
                existentes[f['folio']].write(vals)
            else:
                crear.append(vals)
        for i in range(0, len(crear), LOTE_CREAR):
            Folio.create(crear[i:i + LOTE_CREAR])
            self._qb_commit()
        return len(folios)

    def _qb_cargar_rollos(self, datos):
        rollos = datos['rollos']
        if not rollos:
            return 0, 0, ''
        Rollo = self.env['qb.inspeccion.rollo'].sudo()
        llaves = {r['llave'] for r in rollos}
        desde, hasta = min(r['fecha'] for r in rollos), max(r['fecha'] for r in rollos)
        self.env.cr.execute("SELECT llave FROM qb_inspeccion_rollo WHERE llave IN %s", [tuple(llaves)])
        ya = {x for x, in self.env.cr.fetchall()}
        quitados, nota = 0, ''
        mas_nuevo = not self.search([('id', '!=', self.id), ('state', '=', 'leido'), ('fecha', '>', self.fecha),
                                     ('rollos_archivo', '>', 0)], limit=1)
        con_lecturas = any(h.strip().upper().startswith('LECTURAS') for h in datos['hojas'])
        if mas_nuevo and con_lecturas:
            self.env.cr.execute("SELECT id, llave FROM qb_inspeccion_rollo WHERE fecha BETWEEN %s AND %s",
                                [desde, hasta])
            en_fechas = self.env.cr.fetchall()
            sobran = [i for i, llave in en_fechas if llave not in llaves]
            if len(sobran) > BORRAR_SIEMPRE and len(sobran) > MAX_BORRAR * len(en_fechas):
                nota = _("No se quitaron %(n)s rollos que ya no vienen en el archivo: son más del 5 %% de los "
                         "%(t)s que había entre esas fechas. Revise que el Excel esté completo.",
                         n=len(sobran), t=len(en_fechas))
            elif sobran:
                Rollo.browse(sobran).unlink()
                quitados = len(sobran)
        elif not mas_nuevo:
            nota = _("Hay un archivo leído más reciente: este solo agregó rollos, no quitó.")
        faltan = [r for r in rollos if r['llave'] not in ya]
        productos = self._qb_productos({r['articulo'] for r in faltan})
        defectos = self._qb_defectos({c for r in faltan for c in r['defectos']})
        Folio = self.env['qb.inspeccion.folio'].sudo()
        folios = {}
        numeros = {r['folio'] for r in faltan if r['folio']}
        if numeros:
            folios = {f.folio: f.id for f in Folio.search([('folio', 'in', list(numeros))])}
        cache = {}
        for i in range(0, len(faltan), LOTE_CREAR):
            vals = []
            for r in faltan[i:i + LOTE_CREAR]:
                producto = productos.get(r['articulo'])
                vals.append({
                    'llave': r['llave'], 'fecha': r['fecha'], 'folio': r['folio'] or 0,
                    'folio_id': folios.get(r['folio'], False), 'articulo': r['articulo'],
                    'product_id': producto.id if producto else False, 'clave': r['clave'], 'calidad': r['calidad'],
                    'metros': r['metros'], 'kg': r['kg'], 'lote_texto': r['lote'], 'orden': r['orden'] or False,
                    'lot_ids': [(6, 0, self._qb_lotes(r['orden'], producto, cache))], 'letra': r['letra'],
                    'rollo': r['rollo'], 'defecto_ids': [(6, 0, [defectos[c] for c in r['defectos']])],
                    'defectos_texto': r['defectos_texto'], 'con_defecto': bool(r['defectos']), 'archivo_id': self.id,
                })
            Rollo.create(vals)
            self._qb_commit()
        return len(faltan), quitados, nota
