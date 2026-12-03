# -*- coding: utf-8 -*-
"""1.18.0: la energía se reparte por metros producidos, como la hoja
«Resultados de Mantenimiento» (Jose, 2026-12-03):

- 504.01.0002 ENERGÉTICOS (luz): entre los metros de Acabado y Entretelas
  (antes 100 % a Tejido Circular, por hora; a Entretelas no le tocaba nada).
- 504.01.0003 GAS: solo Acabado, ahora por metros con el promedio de
  `energia_metros_meses` (antes el mes real).
- 504.01.0004 AGUA: solo Acabado (la entretela es proceso seco; antes 100 %
  a Tintorería por kg).

Solo toca una cuenta si sigue como la dejó la importación (una fila por
porcentaje); lo que alguien ya cambió a mano se respeta."""
import logging

from odoo import api, SUPERUSER_ID

_logger = logging.getLogger(__name__)

NUEVO = {
    '504.01.0002': ('ACABADO', 'ENTRETELAS'),
    '504.01.0003': ('ACABADO',),
    '504.01.0004': ('ACABADO',),
}


def migrate(cr, version):
    env = api.Environment(cr, SUPERUSER_ID, {})
    Clase = env['qb.cuenta.clase']
    for company in env['qb.centro'].companias_con_costeo():
        centros = {c.code: c for c in env['qb.centro'].search(
            [('company_id', '=', company.id)])}
        for code, codigos in NUEVO.items():
            destino = [centros.get(c) for c in codigos]
            if not all(destino) or any(c.absorcion != 'unidad' for c in destino):
                _logger.warning('qb_costeo 1.18.0: %s sin centros por unidad '
                                '%s en %s; no se cambia', code, codigos,
                                company.name)
                continue
            filas = Clase.search([('company_id', '=', company.id),
                                  ('bucket', '=', 'energia')]).filtered(
                lambda f: f.account_id.with_company(company).code == code)
            if len(filas) != 1 or filas.reparto != 'pct':
                _logger.info('qb_costeo 1.18.0: %s en %s ya no está como se '
                             'importó (%d filas); no se cambia',
                             code, company.name, len(filas))
                continue
            antes = filas.centro_id.code
            cuenta = filas.account_id
            filas.unlink()
            for c in destino:
                Clase.create({
                    'account_id': cuenta.id, 'bucket': 'energia',
                    'centro_id': c.id, 'reparto': 'metros',
                    'company_id': company.id,
                    'nota': '1.18.0: por metros producidos (antes 100 %% %s)'
                            % antes})
            _logger.info('qb_costeo 1.18.0: %s en %s por metros entre %s',
                         code, company.name, ', '.join(codigos))
