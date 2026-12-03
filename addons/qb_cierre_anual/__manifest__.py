# -*- coding: utf-8 -*-
{
    'name': 'Quimibond - Póliza de cierre fuera del estado de resultados',
    'version': '19.0.1.0.0',
    'license': 'LGPL-3',
    'category': 'Accounting/Accounting',
    'summary': 'El estado de resultados, el balance general y el resumen ejecutivo no toman la póliza de cierre '
               '(mes 13) del ejercicio que muestran, con la misma regla que la balanza de comprobación de Odoo México.',
    'description': """
Póliza de cierre fuera del estado de resultados
===============================================

La localización mexicana de Odoo (``l10n_mx_reports_closing``) marca la
póliza que cancela las cuentas de resultados contra el resultado del ejercicio
con «Asiento de cierre para el Mes 13» y la saca de la balanza de comprobación
normal: solo aparece en la balanza del mes 13. El estado de resultados, el
balance general y el resumen ejecutivo de ``account_reports`` no aplican esa
regla, y con la póliza de cierre el resultado del año sale en cero.

Este módulo les aplica la misma regla, en código, sin tocar los renglones de
los reportes: se dejan fuera las pólizas de cierre fechadas en el ejercicio
que muestra cada columna. Las de ejercicios anteriores se quedan, porque ya
pasaron ese resultado a capital.

Sustituye el filtro que se escribió a mano en las seis fórmulas del estado de
resultados (que una actualización de ``account_reports`` borra).
    """,
    'author': 'Quimibond',
    'website': 'https://www.quimibond.com',
    'depends': ['account_reports', 'l10n_mx_reports_closing'],
    'data': [],
    'installable': True,
    'application': False,
    'auto_install': False,
}
