# -*- coding: utf-8 -*-
{
    'name': 'Quimibond - Nómina (CFDI y centinela de reglas)',
    'version': '19.0.1.54.1',
    'license': 'LGPL-3',
    'category': 'Human Resources/Payroll',
    'summary': 'Registro patronal por contrato, SDI y SBC del recibo y nodo HorasExtra en el CFDI de nómina, '
               'y un centinela que avisa cuando una regla salarial cambia por detrás.',
    'description': """
Nómina Quimibond
================

Tres cosas que el módulo de Odoo (``l10n_mx_hr_payroll_account_edi``) no
resuelve y que hacen falta para timbrar la nómina de Quimibond:

* **Registro patronal por empleado.** Odoo guarda uno solo en la compañía
  (``res.company.l10n_mx_imss_id``); Quimibond tiene dos (Toluca y México).
  Se agrega el campo al contrato (``hr.version``) y se inyecta en
  ``nomina12:Emisor/@RegistroPatronal``, con la compañía como respaldo.
* **SalarioDiarioIntegrado y SalarioBaseCotApor.** El módulo los alimenta
  con el salario diario simple. Aquí salen de las líneas ``INT_DAY_WAGE_BASE``
  (SDI declarado) e ``INT_DAY_WAGE`` (topado a 25 UMA) del recibo ya
  calculado, buscadas POR CÓDIGO y nunca con ``env.ref()``: la regla de
  fábrica está archivada y en su lugar corre una copia con el mismo código.
* **Centinela de reglas.** Guarda un SHA-256 de la condición y la fórmula de
  las reglas vigiladas, revisa a diario y avisa a los responsables de nómina
  si cambiaron. No revierte nada solo.
* **Nodo ``nomina12:HorasExtra``.** Obligatorio en toda percepción 019 y el
  módulo de Odoo nunca lo emite. Sale de las entradas ``HE_DOBLE``/``HE_TRIPLE``
  y de las líneas ``HE_EXEMPT`` + ``HE_TAX``; ``Dias`` es la entrada ``HE_DIAS``
  que captura RH (días en que hubo tiempo extra) y, si falta, se estima.
  La herencia de la plantilla se configura sola al instalar y se apaga si Odoo
  ya emite el nodo.
* **ISR sobre el acumulado del mes.** NOI calcula el ISR del mes completo y
  en la última nómina del mes retiene la diferencia contra lo ya retenido;
  Odoo calculaba cada periodo por separado. ``payslip._qb_isr_mensual()``
  hace ese cálculo (tarifa mensual y subsidio de los parámetros de la
  localización, acumulado de los recibos validados del mes) y las reglas
  ``ISR`` y ``SUBSIDY`` lo llaman. Una nómina es del mes de su **fecha de
  pago** (viernes de la semana), como en NOI; ``_qb_nomina_periodos_del_mes``
  dice cuántas nóminas paga el mes para repartir el FONACOT.
* **Movimientos afiliatorios (SUA e IDSE).** Altas, bajas y modificaciones de
  salario detectadas de los contratos, más la modificación bimestral por
  salario variable calculada de los recibos; se agrupan en lotes por registro
  patronal que generan el ``MOVT.TXT`` que importa el SUA (igual al de NOI) y
  los ``.dat`` que se suben al IDSE.
* **Lista de incidencias semanal.** La F-P-A01-49 de RH armada desde las
  checadas del reloj (``qb_checador``), el horario del contrato y las
  ausencias: faltas, incapacidades, retardos, tiempo extra según checador y
  prima dominical, medidos contra el turno de la semana (de los 6 de RH) que
  se reconoce de las checadas, con el turno de RH de la ficha como
  confirmación. El supervisor autoriza las horas extra y «Pasar a recibos»
  las escribe en los recibos en borrador de la corrida.
* **Reportes de nómina con el formato de NOI.** «Reporte de la nómina» (cada
  trabajador con percepciones y deducciones con clave NOI y SAT, y el resumen
  por concepto con gravado y exento) y «Percepción/deducción» (por concepto,
  los trabajadores y el total), por lote o por periodo, en PDF o Excel. Un
  catálogo editable dice qué reglas forman cada concepto de NOI y a qué
  nómina aplica (NOI tiene un catálogo por nómina: semanal, quincenal
  Toluca y quincenal CDMX). Desde 1.41.0, también la **Lista de
  incidencias** por lote (días, ausencias aprobadas y entradas del recibo),
  para la quincenal, que no tiene lista de checador.
* **Revisión de contratos** (1.42.0). Lista los contratos que no cumplen con
  la ley o los parámetros vigentes a una fecha (salario mínimo, SDI, jornada
  máxima, datos para timbrar) para que RH abra cada uno y lo corrija. No
  cambia nada sola; una ley nueva es una revisión más en
  ``models/revision_contratos.py``.
* **SDI del bimestre automático** (1.50.0). El día 5 de los meses nones Odoo
  calcula el SDI por salario variable del bimestre que cerró, con los
  excedentes de premios y despensa (LSS art. 27), y le deja a RH una
  actividad para revisarlo y aplicarlo. No aplica nada solo.
* **Bajas y finiquitos** (1.51.0). Una baja por trabajador (fecha y causa)
  propone los días del finiquito, la prima de antigüedad, la indemnización,
  el fondo de ahorro y los préstamos, y calcula con el recibo de finiquito
  tres escenarios: irrenunciable, legal completo y negociado (neto acordado).
  Deja el recibo en borrador e imprime el convenio. Nunca valida ni timbra.
* **Vales de despensa a varios** (1.54.0). Columna de vales en la lista de
  incidencias que «Pasar a recibos» manda a la entrada VALES, cargada con la
  plantilla «Movimientos a la nómina» de NOI o con el mismo importe a todos;
  la lista se ordena por número de referencia (S-2 antes que S-10).
    """,
    'author': 'Quimibond',
    'website': 'https://www.quimibond.com',
    'depends': [
        'hr_payroll',
        'l10n_mx_hr_payroll',
        'l10n_mx_hr_payroll_account_edi',
        'hr_holidays',
        'qb_checador',
    ],
    'data': [
        'security/ir.model.access.csv',
        'data/cfdi_nomina_templates.xml',
        'data/cfdi_horas_extra.xml',
        'data/payslip_input_types.xml',
        'data/ir_cron_data.xml',
        'views/hr_employee_views.xml',
        'views/hr_payroll_structure_type_views.xml',
        'views/rule_sentinel_views.xml',
        'views/hr_payslip_run_views.xml',
        'views/imss_views.xml',
        'views/incidencias_views.xml',
        'data/turnos.xml',
        'views/turno_catalogo_views.xml',
        'views/turnos_views.xml',
        'data/conceptos_noi.xml',
        'report/reporte_nomina.xml',
        'views/reporte_nomina_views.xml',
        'views/dispersion_bbva_views.xml',
        'views/revision_contratos_views.xml',
        'views/prestamos_views.xml',
        'views/baja_views.xml',
        'report/baja_convenio.xml',
    ],
    'post_init_hook': 'post_init_hook',
    'installable': True,
    'application': False,
    'auto_install': False,
}
