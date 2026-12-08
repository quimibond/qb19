# -*- coding: utf-8 -*-
"""Préstamos internos de la empresa a los trabajadores (1.46.0).

Pedido de Jose (8-dic-2026): RH captura el **monto del préstamo**, **cuánto descontar** y
**cada cuánto** (cada nómina, cada N nóminas, la primera o la última del mes). La nómina lo va
descontando y, cuando lo descontado llega al monto, deja de descontar y el préstamo queda
**Cerrado** solo. Nada se borra: el préstamo y sus abonos quedan como historial.

* El préstamo cuelga del **trabajador**, no de la versión del contrato: un aumento (versión
  nueva) no lo toca.
* Lo descontado sale de los **abonos**: uno por recibo cuando el recibo pasa a Validado o
  Pagado (si vuelve a borrador o se cancela, su abono se borra y el préstamo se reabre). RH
  puede capturar abonos a mano (pago en efectivo). Los recibos en borrador (corridas piloto)
  no bajan el saldo.
* La regla ``PRESTAMO`` de «Paga regular» llama a ``payslip._qb_prestamo_retencion()``: la
  entrada ``PRESTAMO`` del recibo, si la hay, manda (aunque sea 0, para saltar una nómina); si
  no, el descuento por periodo de las propiedades del contrato (el control viejo) más lo que
  toca de cada préstamo activo.
* Si un recibo retiene menos que la suma de sus préstamos (entrada capturada), lo retenido se
  abona en orden, del préstamo más viejo al más nuevo."""
from odoo import _, api, fields, models
from odoo.exceptions import UserError, ValidationError

from . import prestamos_calculo as calc
from .calendario import _qb_mes_de, _qb_pagos_en_ventana

ESTADOS_PAGADOS = ('validated', 'paid')


class NominaPrestamo(models.Model):
    _name = 'qb.nomina.prestamo'
    _description = "Préstamo interno a un trabajador"
    _inherit = ['mail.thread']
    _order = 'employee_id, fecha_inicio, id'

    name = fields.Char(string="Concepto", required=True, default=lambda s: _("Préstamo personal"),
                       tracking=True)
    employee_id = fields.Many2one('hr.employee', string="Trabajador", required=True, index=True,
                                  ondelete='restrict', tracking=True)
    company_id = fields.Many2one(related='employee_id.company_id', store=True)
    currency_id = fields.Many2one(related='company_id.currency_id')
    fecha_prestamo = fields.Date(string="Fecha del préstamo", default=fields.Date.context_today)
    fecha_inicio = fields.Date(
        string="Descontar desde", required=True, default=fields.Date.context_today, tracking=True,
        help="Primera fecha de pago en que se descuenta. «Cada N nóminas» cuenta desde aquí.")
    monto = fields.Monetary(string="Monto del préstamo", required=True, tracking=True)
    descuento = fields.Monetary(string="Descuento por nómina", required=True, tracking=True,
                                help="Lo que se descuenta cada vez que toca. La última vez, solo el saldo.")
    frecuencia = fields.Selection(calc.FRECUENCIAS, string="Cada cuánto", required=True, default='cada',
                                  tracking=True)
    cada_n = fields.Integer(string="N (nóminas)", default=2,
                            help="Con «Cada N nóminas»: 2 = una sí y una no, 3 = una de cada tres…")
    abono_ids = fields.One2many('qb.nomina.prestamo.abono', 'prestamo_id', string="Abonos")
    descontado = fields.Monetary(string="Descontado", compute='_compute_saldo', store=True)
    saldo = fields.Monetary(string="Saldo", compute='_compute_saldo', store=True)
    state = fields.Selection([('activo', "Activo"), ('pausado', "Pausado"), ('cerrado', "Cerrado")],
                             string="Estado", required=True, default='activo', tracking=True,
                             help="Activo: se descuenta. Pausado: no se descuenta hasta reanudarlo. Cerrado: "
                                  "pagado (se cierra solo al llegar al monto) o cerrado a mano.")
    pagado = fields.Boolean(string="Cerrado por pago", readonly=True, copy=False,
                            help="Se cerró solo al llegar al monto. Si se quita un abono, se reabre.")
    notas = fields.Text(string="Notas")
    active = fields.Boolean(default=True)

    @api.depends('monto', 'abono_ids.importe')
    def _compute_saldo(self):
        for rec in self:
            rec.descontado = round(sum(rec.abono_ids.mapped('importe')), 2)
            rec.saldo = round(rec.monto - rec.descontado, 2)

    @api.constrains('monto', 'descuento', 'frecuencia', 'cada_n')
    def _check_montos(self):
        for rec in self:
            if rec.monto <= 0 or rec.descuento <= 0:
                raise ValidationError(_("%s: el monto y el descuento deben ser mayores a cero.", rec.name))
            if rec.frecuencia == 'cada_n' and rec.cada_n < 1:
                raise ValidationError(_("%s: N debe ser 1 o más.", rec.name))

    def _qb_cerrar_si_pagado(self):
        """Cierra los préstamos pagados. Si a uno que se cerró solo se le quita un abono (el recibo
        volvió a borrador) y queda saldo, se reabre. Los cerrados a mano no se reabren."""
        for rec in self:
            if rec.state != 'cerrado' and rec.saldo <= calc.CENTAVO:
                rec.write({'state': 'cerrado', 'pagado': True})
                rec.message_post(body=_("Pagado: se descontaron %s. Ya no se descuenta.", rec.descontado))
            elif rec.state == 'cerrado' and rec.pagado and rec.saldo > calc.CENTAVO:
                rec.write({'state': 'activo', 'pagado': False})
                rec.message_post(body=_("Reabierto: se quitó un abono y queda saldo de %s.", rec.saldo))

    def action_pausar(self):
        self.filtered(lambda r: r.state == 'activo').write({'state': 'pausado'})

    def action_reanudar(self):
        self.filtered(lambda r: r.state == 'pausado' and r.saldo > calc.CENTAVO).write({'state': 'activo'})

    def action_cerrar(self):
        self.write({'state': 'cerrado', 'pagado': False})

    def unlink(self):
        if self.filtered('abono_ids'):
            raise UserError(_("Un préstamo con abonos no se borra: se cierra (o se archiva) para no perder "
                              "el historial."))
        return super().unlink()


class NominaPrestamoAbono(models.Model):
    _name = 'qb.nomina.prestamo.abono'
    _description = "Abono a un préstamo interno"
    _order = 'fecha, id'

    prestamo_id = fields.Many2one('qb.nomina.prestamo', string="Préstamo", required=True, ondelete='cascade',
                                  index=True)
    employee_id = fields.Many2one(related='prestamo_id.employee_id', store=True)
    currency_id = fields.Many2one(related='prestamo_id.currency_id')
    fecha = fields.Date(string="Fecha", required=True, default=fields.Date.context_today)
    importe = fields.Monetary(string="Importe", required=True)
    payslip_id = fields.Many2one('hr.payslip', string="Recibo", ondelete='cascade', index=True,
                                 help="Vacío = abono capturado a mano (pago en efectivo, por ejemplo).")
    notas = fields.Char(string="Notas")

    @api.model_create_multi
    def create(self, vals_list):
        abonos = super().create(vals_list)
        abonos.prestamo_id._qb_cerrar_si_pagado()
        return abonos

    def write(self, vals):
        res = super().write(vals)
        self.prestamo_id._qb_cerrar_si_pagado()
        return res

    def unlink(self):
        prestamos = self.prestamo_id
        res = super().unlink()
        prestamos.exists()._qb_cerrar_si_pagado()
        return res


class HrPayslip(models.Model):
    _inherit = 'hr.payslip'

    def _qb_prestamo_indice_en_mes(self):
        """``(qué nómina del mes es este recibo, cuántas paga el mes)``, por fecha de pago."""
        self.ensure_one()
        pago = self._qb_nomina_fecha_pago()
        if not pago:
            return 0, 0
        if self.version_id.schedule_pay == 'weekly':
            primero, ultimo = _qb_mes_de(pago)
            dia = self._qb_nomina_dia_pago()
            return _qb_pagos_en_ventana(primero, pago, dia), _qb_pagos_en_ventana(primero, ultimo, dia)
        return (1 if pago.day <= 15 else 2), 2

    def _qb_prestamos_que_tocan(self):
        """``[(préstamo, cuota)]`` de los préstamos activos del trabajador que se descuentan en
        este recibo, del más viejo al más nuevo."""
        self.ensure_one()
        pago = self._qb_nomina_fecha_pago()
        if not pago or not self.employee_id:
            return []
        prestamos = self.env['qb.nomina.prestamo'].sudo().search([
            ('employee_id', '=', self.employee_id.id), ('state', '=', 'activo'), ('fecha_inicio', '<=', pago),
        ])
        indice, periodos_mes = self._qb_prestamo_indice_en_mes()
        periodicidad = self.version_id.schedule_pay
        dia = self._qb_nomina_dia_pago()
        tocan = []
        for prestamo in prestamos:
            numero = calc.numero_de_periodo(periodicidad, prestamo.fecha_inicio, pago, dia)
            if not calc.toca_descontar(prestamo.frecuencia, prestamo.cada_n, numero, indice, periodos_mes):
                continue
            # Lo ya abonado por este mismo recibo no cuenta (recalcular un recibo validado).
            saldo = prestamo.saldo + sum(prestamo.abono_ids.filtered(lambda a: a.payslip_id == self).mapped('importe'))
            importe = calc.cuota(prestamo.descuento, saldo)
            if importe:
                tocan.append((prestamo, importe))
        return tocan

    def _qb_prestamo_entrada(self):
        """Suma de la entrada ``PRESTAMO`` del recibo, o ``None`` si no la trae."""
        lineas = self.input_line_ids.filtered(lambda l: l.input_type_id.code == 'PRESTAMO')
        return sum(lineas.mapped('amount')) if lineas else None

    def _qb_prestamo_propiedad(self):
        return float((self.version_id.payroll_properties or {}).get('prestamo_por_periodo') or 0)

    def _qb_prestamo_retencion(self):
        """Lo que retiene la regla ``PRESTAMO`` (positivo): la entrada del recibo si la trae;
        si no, el descuento de las propiedades del contrato más los préstamos que tocan."""
        self.ensure_one()
        entrada = self._qb_prestamo_entrada()
        if entrada is not None:
            return entrada
        return round(self._qb_prestamo_propiedad() + sum(c for _p, c in self._qb_prestamos_que_tocan()), 2)

    def _qb_prestamos_registrar_abonos(self):
        """Abona a los préstamos lo que el recibo retuvo en su línea ``PRESTAMO``."""
        Abono = self.env['qb.nomina.prestamo.abono'].sudo()
        for slip in self:
            Abono.search([('payslip_id', '=', slip.id)]).unlink()
            retenido = -sum(slip.line_ids.filtered(lambda l: l.code == 'PRESTAMO').mapped('total'))
            if retenido <= calc.CENTAVO:
                continue
            tocan = slip._qb_prestamos_que_tocan()
            if slip._qb_prestamo_entrada() is None:
                # Sin entrada: primero va el descuento viejo de las propiedades, el resto a los préstamos.
                disponible = retenido - slip._qb_prestamo_propiedad()
                reparto = calc.repartir(disponible, [(p.id, c) for p, c in tocan])
            else:
                # Con entrada (RH cambió el monto): lo retenido salda en orden, hasta el saldo de cada uno.
                activos = self.env['qb.nomina.prestamo'].sudo().search([
                    ('employee_id', '=', slip.employee_id.id), ('state', '=', 'activo'),
                    ('fecha_inicio', '<=', slip._qb_nomina_fecha_pago() or slip.date_to)])
                reparto = calc.repartir(retenido, [(p.id, p.saldo) for p in activos])
            fecha = slip._qb_nomina_fecha_pago() or slip.date_to
            Abono.create([{'prestamo_id': pid, 'importe': importe, 'payslip_id': slip.id, 'fecha': fecha}
                          for pid, importe in reparto])

    def _qb_prestamos_quitar_abonos(self):
        self.env['qb.nomina.prestamo.abono'].sudo().search([('payslip_id', 'in', self.ids)]).unlink()

    def write(self, vals):
        if 'state' not in vals:
            return super().write(vals)
        antes = {slip.id: slip.state for slip in self}
        res = super().write(vals)
        entran = self.filtered(lambda s: s.state in ESTADOS_PAGADOS and antes.get(s.id) not in ESTADOS_PAGADOS)
        salen = self.filtered(lambda s: s.state not in ESTADOS_PAGADOS and antes.get(s.id) in ESTADOS_PAGADOS)
        if entran:
            entran._qb_prestamos_registrar_abonos()
        if salen:
            salen._qb_prestamos_quitar_abonos()
        return res
