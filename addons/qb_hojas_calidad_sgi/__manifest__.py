# -*- coding: utf-8 -*-
{
    'name': 'Quimibond - Libros de calidad al SGI (mediciones para PPAP)',
    'version': '19.0.1.2.0',
    'license': 'OPL-1',
    'category': 'Manufacturing/Quality',
    'summary': 'Lee los libros de Revisión de tela acabada y pasa cada medición por rollo a Calidad '
               '(inspección con medida), de donde el PPAP saca resultados y Cpk sin capturar dos veces.',
    'description': """
Puente entre los libros de calidad (quimibond_hojas_calidad, de Consolti) y el SGI. No cambia el libro ni la forma de
capturar: el laboratorio sigue tecleando en su hoja de cálculo. Cada hora se leen los libros de Revisión de tela acabada
que cambiaron y cada rollo × característica queda como una inspección con medida nativa de Odoo (quality.check) del
punto de control de esa característica. El PPAP (elementos 9, 10 y 11) ya lee esas inspecciones. Ver README.
    """,
    'author': 'Quimibond',
    'website': 'https://www.quimibond.com',
    'depends': ['quimibond_hojas_calidad', 'qb_calidad_drive', 'quimibond_sgi', 'quality_control'],
    'data': [
        'views/hoja_calidad_views.xml',
        'data/ir_cron.xml',
    ],
    'installable': True,
    'application': False,
    'auto_install': True,
}
