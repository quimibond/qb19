# -*- coding: utf-8 -*-
{
    'name': 'Quimibond - Aprovechar las mediciones de Calidad (Cpk, avisos, ficha, CoA, trazabilidad)',
    'version': '19.0.1.0.2',
    'license': 'OPL-1',
    'category': 'Manufacturing/Quality',
    'summary': 'Sobre las mediciones de los libros de Calidad: tablero de Cpk por artículo y cliente, avisos de '
               'proceso fuera de especificación o de control, especificación contra la ficha técnica, certificado '
               'por embarque y trazabilidad del lote en reclamaciones y NC.',
    'description': """
Usa las inspecciones con medida que salen de los libros de Rama e Inspección de Calidad (qb_calidad_drive y el
puente qb_hojas_calidad_sgi). No cambia el lector ni los libros. Liga cada rollo con su lote de producción por la
orden del libro («20023-J» → lote «20023 J2») y guarda lo que anotó el laboratorio (máquina, rama, operador, hilo).
Ver README.
    """,
    'author': 'Quimibond',
    'website': 'https://www.quimibond.com',
    'depends': ['qb_calidad_drive', 'quimibond_sgi', 'quality_control', 'stock', 'helpdesk'],
    'data': [
        'security/ir.model.access.csv',
        'views/capacidad_views.xml',
        'views/mediciones_views.xml',
        'views/trazabilidad_views.xml',
        'report/coa_embarque.xml',
        'data/ir_cron.xml',
    ],
    'post_init_hook': 'post_init_hook',
    'installable': True,
    'application': False,
}
