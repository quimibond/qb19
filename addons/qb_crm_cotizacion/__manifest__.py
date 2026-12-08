# -*- coding: utf-8 -*-
{
    'name': 'Quimibond - Cotizar desde el CRM',
    'version': '19.0.1.0.0',
    'license': 'LGPL-3',
    'category': 'Sales/CRM',
    'summary': '«Nueva cotización» de la oportunidad pregunta si es producto de línea (cotizador) '
               'o producto nuevo (proyecto de desarrollo), en lugar de abrir un pedido de venta.',
    'description': """
Cotizar desde el CRM
====================

En la oportunidad, el botón nativo **Nueva cotización** de ``sale_crm`` abre un
pedido de venta. En Quimibond una cotización no empieza en Ventas:

* **Producto de línea** (ya existe en Odoo): va al cotizador
  (``qb_cotizador``), con el cliente, el producto y el vendedor de la
  oportunidad.
* **Producto nuevo**: va a Proyectos, como proyecto de desarrollo creado desde
  la plantilla que se elija (Diseño y Desarrollo Entretelas o TAC). Con el SGI
  instalado nace como desarrollo de producto (C1) con cliente, equipo,
  vendedor y el producto que pide el cliente.

El botón abre un asistente que pregunta cuál de los dos es. La oportunidad
muestra sus cotizaciones del cotizador y sus proyectos en botones inteligentes,
y el pedido que nace al ganar una cotización queda ligado a la oportunidad.
    """,
    'author': 'Quimibond',
    'website': 'https://www.quimibond.com',
    'depends': ['sale_crm', 'project', 'qb_cotizador'],
    'data': [
        'security/ir.model.access.csv',
        'wizard/cotizar_wizard_views.xml',
        'views/crm_lead_views.xml',
        'views/cotizacion_views.xml',
        'views/project_views.xml',
    ],
    'installable': True,
    'application': False,
    'auto_install': False,
}
