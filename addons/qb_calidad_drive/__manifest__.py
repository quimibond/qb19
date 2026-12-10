# -*- coding: utf-8 -*-
{
    'name': 'Quimibond - Libros de Calidad en Google Drive (mediciones para PPAP)',
    'version': '19.0.1.0.7',
    'license': 'OPL-1',
    'category': 'Manufacturing/Quality',
    'summary': 'Lee cada hora los libros de Rama y de Revisión de tela acabada que Calidad lleva en Google Drive y '
               'pasa cada rollo a Calidad (inspección con medida), de donde el PPAP saca resultados y Cpk.',
    'description': """
Calidad captura sus libros (formato F-IT-P-C05-02-01, hoja CAPTURA LAB) en Google Sheets. Con una cuenta de servicio
de Google, de solo lectura, Odoo lee las carpetas, toma el libro principal de cada artículo y pasa cada rollo ×
característica a una inspección con medida nativa (quality.check). Los libros de Rama van a puntos propios
(«PESO · RAMA»): de ahí sale el estudio de habilidad. Ver README.
    """,
    'author': 'Quimibond',
    'website': 'https://www.quimibond.com',
    'depends': ['quimibond_sgi', 'quality_control'],
    'data': [
        'security/ir.model.access.csv',
        'views/drive_views.xml',
        'data/ir_cron.xml',
        'data/carpetas.xml',
    ],
    'installable': True,
    'application': False,
}
