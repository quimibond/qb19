<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.ppap`

**PPAP - Proceso de Aprobación de Partes de Producción (P-C15)** (Model). Hereda de: `sgi.base.mixin`.

Expediente PPAP (P-C15) de un producto para un cliente, con sus elementos y la decisión del cliente.

Orden: `folio desc`.

Archivos: `addons/quimibond_sgi/models/sgi_ppap.py`, `addons/quimibond_sgi/models/sgi_links.py`, `addons/quimibond_sgi/models/sgi_ppap_auto.py`, `addons/quimibond_sgi/models/sgi_ppap_copo.py`, `addons/quimibond_sgi/models/sgi_ppap_import.py`, `addons/quimibond_sgi/models/sgi_ppap_sample.py`, `addons/quimibond_sgi/models/sgi_supplier_code.py`, `addons/quimibond_sgi_plm/models/mrp_eco.py`.

## Campos (42)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `customer_part_number` | Char | Número de parte del cliente | Sale del catálogo de partes del cliente (Ventas → Partes del cliente, confirmada) si está vacío. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:87` |
| `customer_po` | Char | PO del cliente | Sale del catálogo de partes del cliente si está vacío. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:90` |
| `date_decision` | Date | Fecha de decisión | Fecha en que el cliente aprobó, rechazó o dio aprobación interina. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:83` |
| `date_submitted` | Date | Fecha de envío | Fecha en que se envió el PPAP al cliente. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:81` |
| `design_revision` | Char | Revisión del registro de diseño | Revisión del desarrollo o, sin desarrollo, de la ficha de acabado. Se llena si está vacía. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:92` |
| `element_ids` | One2many | Elementos | La columna S/R se ajusta por elemento (p. ej. nivel 4, donde el cliente define qué pide). |  | `sgi.ppap.element` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:85` |
| `imds` | Selection | Sustancias reportadas (IMDS) | Si se reportó la composición del material (IMDS u otro formato del cliente). |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:100` |
| `imds_number` | Char | Número de IMDS |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:103` |
| `level` | Selection | Nivel | Nivel de envío que pide el cliente (1 a 5); define qué elementos se entregan. Presentar (S) va al cliente y Retener (R) se queda en planta; solo los elementos S pendientes bloquean «Marcar enviado». Cambiarlo en preparación re-aplica la tabla. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:55` |
| `notes` | Text | Notas |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:87` |
| `part_weight` | Float | Peso (kg por unidad) | Peso del producto en Odoo (kg por unidad de venta). Se llena si está vacío. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:95` |
| `partner_id` | Many2one | Cliente | Cliente que aprueba el PPAP. | sí | `res.partner` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:49` |
| `product_tmpl_id` | Many2one | Producto | Producto que se somete a aprobación. | sí | `product.template` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:52` |
| `project_id` | Many2one | Desarrollo | Proyecto de desarrollo (FT-…) del producto. Si está vacío, «Actualizar desde Odoo» lo busca por el artículo del desarrollo. |  | `project.project` |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:82` |
| `psw_application` | Char | Aplicación | Vehículo o uso de la parte, si el cliente lo da. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:118` |
| `psw_attachment_id` | Many2one | PSW emitido |  |  | `ir.attachment` |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:109` |
| `psw_customer_contact` | Char | Contacto de compras del cliente |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:117` |
| `psw_date` | Date | Fecha del PSW |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:108` |
| `psw_drawing_number` | Char | Número de dibujo / ficha | «Shown on Drawing Number» del PSW: la ficha técnica o el dibujo del cliente (p. ej. FT 232/2019). |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:114` |
| `psw_explanation` | Text | Explicación / comentarios del PSW | Obligatorio si algún resultado no cumple el registro de diseño. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:104` |
| `psw_process` | Char | Proceso (Mold / Cavity / Production Process) |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:122` |
| `psw_production_rate` | Char | Tasa de producción | «Production rate» de la declaración del PSW, calculada con el proceso cuello de botella (la escribe Calidad). |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:119` |
| `psw_signed_by_id` | Many2one | Firmó el PSW |  |  | `res.users` |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:106` |
| `psw_signed_title` | Char | Puesto de quien firma |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:107` |
| `psw_supplier_code` | Char | Código de proveedor | El código que el cliente le dio a Quimibond. Sale del cliente si está vacío. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:111` |
| `reason` | Selection | Motivo | Por qué se hace el PPAP. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:65` |
| `safety_regulatory` | Boolean | Requisito de seguridad o regulatorio | La parte tiene requisitos de seguridad o regulatorios del cliente. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:98` |
| `sample_blank` | Char | Rollos sin medición | Columnas de la tabla en las que esa característica no se midió. |  |  | compute `_compute_sample_blank`, sin guardar |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:67` |
| `sample_ids` | One2many | Tabla de 10 rollos |  |  | `sgi.ppap.sample` |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:64` |
| `sample_lots` | Char | Lotes de la tabla | Lotes u órdenes de los 10 rollos de la tabla. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:65` |
| `sample_period` | Char | Periodo de la tabla | Meses en que se midieron los 10 rollos. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:66` |
| `sgi_commercial_partner_id` | Many2one | Empresa del cliente |  |  |  | related `partner_id.commercial_partner_id`, sin guardar |  | `addons/quimibond_sgi/models/sgi_supplier_code.py:58` |
| `sgi_customer_format` | Selection | Formato del cliente | Formato de PPAP que pide el cliente (se configura en el contacto). |  |  | compute `_compute_sgi_customer_format`, sin guardar |  | `addons/quimibond_sgi/models/sgi_ppap_copo.py:51` |
| `sgi_filled_at` | Datetime | Actualizado desde Odoo el |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:127` |
| `sgi_import_ref` | Char | Referencia del listado |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:262` |
| `sgi_is_history` | Boolean | Antecedente | PPAP emitido antes de Odoo, cargado del listado de Calidad F-P-C14-01. No se llena desde Odoo. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:259` |
| `sgi_pending_submit_count` | Integer | Por presentar pendientes | Elementos a presentar (S) que siguen pendientes. |  |  | compute `_compute_sgi_pending_submit_count`, sin guardar |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:128` |
| `sgi_process_confidential` | Boolean | Proceso confidencial | Como en los PPAP que hoy manda Calidad: el diagrama de flujo, el AMEF de proceso y el plan de control no se mandan completos; el paquete trae su resumen y la nota de confidencialidad. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:123` |
| `sgi_revalidation_due` | Date | Revalidar antes del | Aprobación + meses de revalidación (parámetro quimibond_sgi.ppap_revalidacion_meses, 12). |  |  | compute `_compute_sgi_revalidation_due`, guardado |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:265` |
| `sgi_revalidation_of_id` | Many2one | Revalida a | El PPAP aprobado cuyo aniversario originó esta revalidación. |  | `sgi.ppap` |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:263` |
| `sgi_supplier_code_id` | Many2one | Planta del cliente | Planta a la que va el PPAP cuando el cliente tiene un código de proveedor por planta. |  | `sgi.supplier.code` |  |  | `addons/quimibond_sgi/models/sgi_supplier_code.py:54` |
| `state` | Selection | Estado | Preparación, enviado, aprobado, interino o rechazado. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:73` |

## Métodos públicos (12)

| Método | Qué hace (docstring) |
|---|---|
| `action_approve` | — |
| `action_mark_enviado` | — |
| `action_reject` | — |
| `action_reset` | — |
| `action_set_interino` | — |
| `action_sgi_build_package` | Adjunta al PPAP el paquete (PSW + índice + resultados) y el PDF de cada evidencia. |
| `action_sgi_customer_format` | Adjunta al PPAP el libro en el formato del cliente. |
| `action_sgi_fill` | — |
| `action_sgi_issue_psw` | — |
| `create` | — |
| `cron_sgi_ppap_revalidation` | Crea el PPAP de revalidación de cada parte de un cliente que exige PPAP, `aviso` días antes del aniversario del último aprobado, si no hay ya uno abierto (preparación o enviado) más reciente. |
| `write` | — |
