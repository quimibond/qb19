# -*- coding: utf-8 -*-
"""Metraje por rollo y empalmes por cliente y artículo (3.34.0; DAT P-I01-07 y P-I01-08, tablas de Calidad).

Cada renglón es un artículo terminado (código sin la «I» de kg) de un cliente, con los metros que lleva su rollo (texto de
la tabla: «500 ± 100», «120 [-10/+0]») y los empalmes que admite. La estación de Inspección compara los metros y los
empalmes de cada rollo contra el renglón del cliente de la orden; si se salen avisa y pide confirmar con motivo. Un renglón
sin rango calculable («1000», «1500» sin tolerancia) solo se muestra como referencia, sin validar.
"""
import re

from odoo import api, fields, models, _

NUM = r'(\d+(?:[.,]\d+)?)'
RE_MAS_MENOS = re.compile(r'^\s*' + NUM + r'\s*(?:±|\+\s*/\s*-|\+-)\s*' + NUM + r'\s*$')
RE_CORCHETES = re.compile(r'^\s*' + NUM + r'\s*\[\s*-\s*' + NUM + r'\s*/\s*\+\s*' + NUM + r'\s*\]\s*$')
RE_NUMERO = re.compile(r'^\s*' + NUM + r'\s*$')


def _num(texto):
    return float(texto.replace(',', '.'))


def parsear_metros(texto):
    """Texto de la tabla → ``(objetivo, mínimo, máximo)``. Sin rango calculable (solo el número, o texto que no se
    entiende) devuelve ``(objetivo o 0, 0, 0)`` y ``con_rango`` es falso para quien llama."""
    texto = (texto or '').strip()
    m = RE_MAS_MENOS.match(texto)
    if m:
        obj, tol = _num(m.group(1)), _num(m.group(2))
        return obj, max(obj - tol, 0.0), obj + tol
    m = RE_CORCHETES.match(texto)
    if m:
        obj = _num(m.group(1))
        return obj, max(obj - _num(m.group(2)), 0.0), obj + _num(m.group(3))
    m = RE_NUMERO.match(texto)
    return (_num(m.group(1)) if m else 0.0), 0.0, 0.0


def codigo_tela(producto):
    """Código del artículo sin la «I» al frente (DAT P-D02-01: con «I» es kg), en mayúsculas."""
    codigo = (producto.default_code or '').strip().upper()
    return codigo[1:] if codigo.startswith('I') else codigo


class MrpRolloMetraje(models.Model):
    _name = 'mrp.rollo.metraje'
    _description = 'Metraje y empalmes por cliente y artículo'
    _order = 'codigo, cliente'

    cliente = fields.Char('Cliente', required=True, index=True)
    codigo = fields.Char('Código del artículo', required=True, index=True,
                         help='Código del producto terminado sin la «I» de kg (la orden en kg lo busca así).')
    codigo_cliente = fields.Char('Código del cliente')
    metros_texto = fields.Char('Metros por rollo', required=True,
                               help='Como lo marca la tabla: «500 ± 100», «120 [-10/+0]», «1000 +/- 150». Solo un número '
                                    '(«1000») no tiene rango: se muestra de referencia y no se valida.')
    metros_objetivo = fields.Float('Metros objetivo', compute='_compute_rango', store=True, digits=(12, 2))
    metros_min = fields.Float('Mínimo (m)', compute='_compute_rango', store=True, digits=(12, 2))
    metros_max = fields.Float('Máximo (m)', compute='_compute_rango', store=True, digits=(12, 2))
    con_rango = fields.Boolean('Con rango', compute='_compute_rango', store=True)
    mts_entre_empalmes = fields.Float('Mts. entre empalmes', digits=(12, 2))
    max_empalmes = fields.Integer('Máximo de empalmes por rollo', help='Cero: sin límite capturado.')
    active = fields.Boolean(default=True)

    @api.depends('metros_texto')
    def _compute_rango(self):
        for r in self:
            obj, minimo, maximo = parsear_metros(r.metros_texto)
            r.metros_objetivo, r.metros_min, r.metros_max = obj, minimo, maximo
            r.con_rango = bool(maximo)

    @api.depends('cliente', 'metros_texto')
    def _compute_display_name(self):
        for r in self:
            r.display_name = '%s (%s m)' % (r.cliente or '', r.metros_texto or '')

    @api.model
    def _para_producto(self, producto):
        """Renglones del artículo (con o sin «I» al frente)."""
        if not producto or not producto.default_code:
            return self
        codigos = {codigo_tela(producto), producto.default_code.strip().upper()}
        return self.search([('codigo', 'in', list(codigos))])

    def _resumen(self):
        """Texto de referencia para la estación."""
        self.ensure_one()
        partes = [_('%(c)s: %(m)s m', c=self.cliente, m=self.metros_texto)]
        if self.con_rango:
            partes.append(_('(de %(a).0f a %(b).0f m)', a=self.metros_min, b=self.metros_max))
        else:
            partes.append(_('(sin rango: solo referencia)'))
        if self.max_empalmes:
            partes.append(_('máx. %s empalmes', self.max_empalmes))
        if self.mts_entre_empalmes:
            partes.append(_('%.0f m entre empalmes', self.mts_entre_empalmes))
        return ' '.join(partes)

    def _avisos(self, metros, empalmes):
        """Lista de avisos si ``metros`` o ``empalmes`` se salen del renglón (vacía si no hay renglón o todo cuadra)."""
        avisos = []
        for r in self:
            if r.con_rango and metros and not (r.metros_min - 0.005 <= metros <= r.metros_max + 0.005):
                avisos.append(_('Los %(m).2f m están fuera de lo que marca la tabla de %(c)s (%(t)s m: de %(a).0f a '
                                '%(b).0f m).', m=metros, c=r.cliente, t=r.metros_texto, a=r.metros_min, b=r.metros_max))
            if r.max_empalmes and empalmes > r.max_empalmes:
                avisos.append(_('%(n)s empalmes: la tabla de %(c)s admite máximo %(x)s por rollo.', n=empalmes,
                                c=r.cliente, x=r.max_empalmes))
        return avisos
