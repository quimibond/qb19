# -*- coding: utf-8 -*-
"""La regla de la balanza de comprobación de Odoo México, sin Odoo.

``l10n_mx_reports_closing`` saca de la balanza normal las pólizas marcadas
«Asiento de cierre para el Mes 13» del ejercicio que se muestra
(``['|', ('move_id.l10n_mx_closing_move', '=', False), ('date', '<', inicio)]``).
Aquí se arma ese mismo filtro para cada columna de un reporte.

Vive aparte para probarlo con pytest puro (``tests_puros/cierre_anual``).
"""
from datetime import date

CAMPO = 'move_id.l10n_mx_closing_move'


def _fecha(valor):
    if not valor:
        return None
    if isinstance(valor, date):
        return valor
    return date.fromisoformat(str(valor)[:10])


def fecha_referencia(opciones_fecha):
    """Fecha que decide el ejercicio de una columna.

    En un rango (estado de resultados) manda el inicio: un estado de
    resultados de 2024 a 2025 deja fuera los dos cierres. En un saldo a una
    fecha (balance general) manda el corte.
    """
    opciones_fecha = opciones_fecha or {}
    if opciones_fecha.get('mode') == 'range':
        return _fecha(opciones_fecha.get('date_from')) or _fecha(opciones_fecha.get('date_to'))
    return _fecha(opciones_fecha.get('date_to'))


def dominio(inicio_ejercicio):
    """Fuera las pólizas de cierre del ejercicio que empieza en ``inicio_ejercicio`` y posteriores."""
    return ['|', (CAMPO, '=', False), ('date', '<', inicio_ejercicio.isoformat())]


def _ya_tiene(forced_domain):
    return any(isinstance(t, (list, tuple)) and len(t) == 3 and t[0] == CAMPO for t in forced_domain or [])


def aplicar(opciones, inicio_de):
    """Agrega la regla al ``forced_domain`` de cada grupo de columnas.

    ``inicio_de(fecha)`` regresa el primer día del ejercicio de esa fecha. Un
    grupo que ya filtra por el campo (por ejemplo, la balanza del mes 13) no
    se toca. Regresa cuántos grupos cambió.
    """
    cambiados = 0
    fecha_general = (opciones or {}).get('date') or {}
    for grupo in ((opciones or {}).get('column_groups') or {}).values():
        dominio_grupo = grupo.get('forced_domain') or []
        if _ya_tiene(dominio_grupo):
            continue
        fecha_grupo = (grupo.get('forced_options') or {}).get('date') or fecha_general
        ref = fecha_referencia(fecha_grupo)
        if not ref:
            continue
        grupo['forced_domain'] = list(dominio_grupo) + dominio(inicio_de(ref))
        cambiados += 1
    return cambiados
