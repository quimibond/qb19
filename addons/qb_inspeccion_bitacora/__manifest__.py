# -*- coding: utf-8 -*-
{
    'name': 'Quimibond - Bitácora de Inspección (defectos visuales por rollo)',
    'version': '19.0.1.0.0',
    'license': 'OPL-1',
    'category': 'Manufacturing/Quality',
    'summary': 'Lee el Excel de la bitácora de Inspección (FORMATOS DE INSPECCION) por correo o subido a mano: '
               'un registro por rollo con su calidad, metros, kg, defectos visuales y lote de producción, cruzado '
               'con las mediciones de los libros de Calidad.',
    'description': """
La bitácora que Control de Almacén lleva en Excel (hoja «Lecturas», un renglón por rollo) pasa a Odoo tal cual, con
todo su historial: calidad (primera, FE, segunda, desperdicio), metros, kg, defectos visuales con el catálogo de
Calidad, folio de liberación y el lote de producción por la orden («21118 J» → lote «21118 J1»), el mismo con el que
qb_calidad_mediciones liga las mediciones de Rama e Inspección. También los folios de 2024–2025 (hojas «CONSECUTIVO»).
Ver README.
    """,
    'author': 'Quimibond',
    'website': 'https://www.quimibond.com',
    'depends': ['qb_calidad_mediciones', 'mail'],
    'external_dependencies': {'python': ['openpyxl']},
    'data': [
        'security/ir.model.access.csv',
        'data/qb_inspeccion_defecto_data.xml',
        'data/mail_alias.xml',
        'data/ir_cron.xml',
        'views/bitacora_views.xml',
    ],
    'installable': True,
    'application': False,
}
