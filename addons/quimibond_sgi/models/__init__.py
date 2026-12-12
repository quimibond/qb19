# -*- coding: utf-8 -*-
from . import sgi_base
from . import sgi_pin
from . import sgi_area
from . import sgi_norm
from . import sgi_alert_source
from . import sgi_legal
from . import sgi_context
from . import sgi_process
from . import sgi_process_procedure
from . import sgi_document
from . import sgi_doc_change
from . import sgi_nonconformity
from . import sgi_complaint
from . import sgi_improvement
from . import sgi_integration
from . import sgi_sale_commitment
from . import sgi_policy
from . import sgi_objective
from . import sgi_indicator
from . import sgi_audit
from . import sgi_risk
from . import sgi_supplier_eval
from . import sgi_management_review
from . import sgi_control_plan
from . import sgi_calibration
from . import sgi_fmea
from . import sgi_ppap
from . import sgi_incident
from . import sgi_competence
from . import sgi_format_map
from . import sgi_format_map_seed
from . import sgi_catalog
from . import sgi_deliverable
from . import sgi_deliverable_models
from . import sgi_load
from . import sgi_exec_stat
from . import sgi_load_wizard
from . import sgi_export
from . import sgi_diagnostic
from . import sgi_emergency
from . import sgi_msa
from . import sgi_settings
from . import sgi_sign_elearning
from . import sgi_cron
from . import sgi_activity_spec
from . import sgi_coa
from . import sgi_release
from . import sgi_indicator_detail
from . import sgi_indicator_i3
from . import sgi_indicator_p21
from . import sgi_indicator_formula
from . import sgi_indicator_plan
from . import sgi_indicator_trajectory
from . import sgi_my_procedure
from . import sgi_epp
from . import sgi_my_procedure_screen
from . import sgi_structure
from . import sgi_cleanup
from . import sgi_direction_board
from . import sgi_supplier_nc
from . import sgi_sign_record
from . import sgi_hierarchy
from . import sgi_diagram
from . import sgi_links
from . import sgi_diagram_iso
from . import sgi_diagram_view
from . import sgi_kpi_sales
from . import sgi_kpi_quality
from . import sgi_kpi_account
from . import sgi_kpi_review
from . import sgi_kpi_hr
from . import sgi_dev_characteristic
from . import sgi_dev_request
from . import sgi_dev_project
from . import sgi_dev_product
from . import sgi_dev_product_base  # 57.141.0: «Generar artículos» desde el artículo base (hereda mrp.bom.line)
from . import sgi_dev_analysis
from . import sgi_dev_measure
from . import sgi_dev_board
from . import sgi_dev_process
# 57.124.0 (C1, bloque E): arranque del desarrollo (compuerta, aviso, existencias, requisición).
from . import sgi_dev_start
# 57.125.0 (C1, bloque F): orden de muestra desde el proyecto.
from . import sgi_dev_sample
# 57.128.0 (Jose 3.1): aprobación del cliente para iniciar.
from . import sgi_dev_customer
from . import sgi_dev_shipment  # 57.129.0 (Jose 3.3): envío de muestra y respuesta del cliente
from . import sgi_dev_coa  # 57.130.0 (Jose 3.4): reporte de conformidad desde la tabla (hereda sgi.dev.shipment)
from . import sgi_dev_tech_sheet  # 57.132.0 (Jose 5.3): ficha técnica interna y especificaciones del producto
from . import sgi_dev_pilot  # 57.133.0 (Jose 5.4): pilotaje y estudio de habilidad
from . import sgi_dev_escalation  # 57.135.0 (Jose 5.5): escalamiento por tiempo del paso pendiente
from . import sgi_dev_review_notice  # 57.182.0 (Administración de Ventas): avisos de la revisión del análisis
from . import sgi_dev_start_approval  # 57.137.0 (Jessica 4): aprobación para iniciar el proyecto con folio FT
from . import sgi_dev_change  # 57.137.0 (Jessica 9): solicitud de modificación del proyecto (5 porqués)
from . import sgi_dev_dossier  # 57.137.0 (Jessica 3 y 8.3): ruta a la vista y expediente ISO 9001 8.3 / APQP
from . import sgi_machine_sheet
# 57.126.0 (C1, bloque G): ruta y ficha de tejido. Hereda sgi.machine.sheet: va después de él
# (57.128.1: el build de main cayó con «Model 'sgi.machine.sheet' does not exist in registry»).
from . import sgi_dev_process_sheet
from . import sgi_dev_fabric_sheet  # 57.155.0: control del desarrollo sobre las fichas de tela
from . import sgi_staff_efficiency
from . import sgi_epp_sign
from . import sgi_mp_change
from . import sgi_my_pending
from . import sgi_pending_actions
from . import sgi_approval_native
from . import sgi_relative_roles
from . import sgi_business_line
from . import sgi_doc_change_sign
from . import sgi_sign_builder
from . import sgi_my_procedure_sign
from . import sgi_external_doc
from . import sgi_hse_records
from . import sgi_checklist
from . import sgi_customer_reply
from . import sgi_norm_compliance
from . import sgi_archived_filters
from . import sgi_document_owner
from . import sgi_multicompany
from . import sgi_current_documents
from . import sgi_legacy_routine
from . import sgi_dropbox_views
from . import sgi_legacy_routine_import
from . import sgi_weekly_overdue
from . import sgi_daily_pending
from . import sgi_indicator_ind2
from . import sgi_business_calendar
from . import sgi_env_aspect
from . import sgi_work_permit
from . import sgi_loto
from . import sgi_sst_links
from . import sgi_formatos_bloque3
from . import sgi_deploy_change
from . import sgi_floor_kiosk
from . import sgi_company_fix
from . import sgi_env_aspect_transfer
from . import sgi_incident_leave
# 57.99.0: constantes sin modelos y, al final (hereda indicador, medición,
# proceso, Tablero y sgi.cron), la salud del SGI.
from . import sgi_health_const
from . import sgi_indicator_health
# 57.100.0: al final (heredan medición, desglose, indicador, empleado,
# currículum, encuestas, cursos y NC, todos definidos antes).
from . import sgi_indicator_integrity
from . import sgi_competence_grant
from . import sgi_ai
# 57.101.0: reportes y diagramas (heredan indicador, medición, proceso,
# sgi.diagram, programa de auditorías y riesgo, todos definidos antes).
from . import sgi_indicator_sheet
from . import sgi_report_print
# 57.103.0: registro de cumplimiento por actividad, responsable y periodo
# (hereda la actividad y lo lee Mis pendientes, ambos definidos antes).
from . import sgi_activity_execution
# 57.105.0: MIID desde Odoo (hereda approval.request —su extensión de Sign ya
# cargó— y sgi.cron; usa sgi_report_print).
from . import sgi_miid
# 57.107.0: revisión mensual de la medición por el dueño del proceso (hereda
# la actividad y la lee Mis pendientes, ambos definidos antes).
from . import sgi_measure_review
# 57.108.0: proponer una actividad en lenguaje normal (hereda la propuesta y
# approval.request, definidos antes en sgi_mp_change).
from . import sgi_mp_change_simple
# 57.109.0: asistente de aprobaciones (hereda el rol con su aprobación nativa
# y la actividad, definidos antes).
from . import sgi_approval_wizard
# 57.109.0: asistente «Nuevo indicador» y medición de la actividad sin nombres
# técnicos (heredan indicador, término y actividad, definidos antes).
from . import sgi_indicator_wizard
# 57.109.0: reportar un riesgo u oportunidad en lenguaje normal (crea sgi.risk).
from . import sgi_risk_report
# 57.111.0: quién hizo la actividad según el historial de su estado (hereda
# entregable y actividad, y usa los ganchos de sgi_process_procedure).
from . import sgi_measure_history
# 57.112.0: medición manual a propósito (hereda la actividad y extiende los
# campos de medición de sgi_measure_history).
from . import sgi_measure_manual_reason
# 57.116.0: asuntos de las categorías de Aprobaciones compartidas (hereda
# approval.request y approval.category, y usa el rol «Aprueba»).
from . import sgi_approval_subject
# 57.150.0: ligas de navegación NC ↔ hallazgo ↔ auditoría, proceso, documento e
# indicador (extiende modelos de varios archivos; va al final).
from . import sgi_nav_links
# 57.160.0: acabado en proceso (K) en C1; extiende project.project y mrp.production de varios archivos (va al final).
from . import sgi_dev_product_proceso
from . import sgi_dev_product_regen  # 57.190.0: después de proceso (suelta también el acabado en kg)
from . import sgi_indicator_autovalidate  # 57.176.0: va al final, después de las demás extensiones de la medición
from . import sgi_dev_release_specs  # 57.192.0: usa la ficha de acabado de sgi_dev_fabric_sheet y el acabado en kg
from . import sgi_dev_buttons  # 57.197.0: quién ve los botones de aprobación del desarrollo (extiende project.project)
from . import sgi_conectores  # 57.203.0: actividades manuales que ya dejan registro en Odoo se miden solas
from . import sgi_fmea_auto  # 57.205.0: AMEF de proceso armado desde la ruta, el plan de control y las NC
from . import sgi_fmea_aiag_vda  # 57.214.0: AMEF AIAG-VDA (AP, 4M, PC/DC, característica especial)
from . import sgi_ppap_auto  # 57.204.0: PPAP llenado desde Odoo (usa desarrollo, fichas, pilotaje y sgi_links; va al final)
from . import sgi_ppap_import  # 57.207.0: listado de Calidad F-P-C14-01 → antecedentes; revalidación anual
from . import sgi_ppap_sample  # 57.210.0: tabla de 10 rollos (elementos 9 y 10) y anexos solos
from . import sgi_ppap_copo  # 57.211.0: PPAP en el formato del cliente (COPO DESDP-008)
from . import sgi_supplier_code  # 57.212.0: código de proveedor por planta del cliente (extiende sgi.ppap)
from . import sgi_cron_failure  # 57.209.0: las fallas de los crons quedan a la vista (extiende sgi.cron)
