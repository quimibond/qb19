<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.ppap`

**PPAP - Proceso de Aprobación de Partes de Producción (P-C15)** (Model). Hereda de: `sgi.base.mixin`.

Expediente PPAP (P-C15) de un producto para un cliente, con sus elementos y la decisión del cliente.

Orden: `folio desc`.

Archivos: `addons/quimibond_sgi/models/sgi_ppap.py`, `addons/quimibond_sgi/models/sgi_links.py`, `addons/quimibond_sgi/models/sgi_ppap_auto.py`, `addons/quimibond_sgi_plm/models/mrp_eco.py`.

## Campos (24)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `customer_part_number` | Char | Número de parte del cliente | Sale del catálogo de partes del cliente (Ventas → Partes del cliente, confirmada) si está vacío. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:62` |
| `customer_po` | Char | PO del cliente | Sale del catálogo de partes del cliente si está vacío. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:65` |
| `date_decision` | Date | Fecha de decisión | Fecha en que el cliente aprobó, rechazó o dio aprobación interina. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:83` |
| `date_submitted` | Date | Fecha de envío | Fecha en que se envió el PPAP al cliente. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:81` |
| `design_revision` | Char | Revisión del registro de diseño | Revisión del desarrollo o, sin desarrollo, de la ficha de acabado. Se llena si está vacía. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:67` |
| `element_ids` | One2many | Elementos | La columna S/R se ajusta por elemento (p. ej. nivel 4, donde el cliente define qué pide). |  | `sgi.ppap.element` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:85` |
| `imds` | Selection | Sustancias reportadas (IMDS) | Si se reportó la composición del material (IMDS u otro formato del cliente). |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:75` |
| `imds_number` | Char | Número de IMDS |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:78` |
| `level` | Selection | Nivel | Nivel de envío que pide el cliente (1 a 5); define qué elementos se entregan. Presentar (S) va al cliente y Retener (R) se queda en planta; solo los elementos S pendientes bloquean «Marcar enviado». Cambiarlo en preparación re-aplica la tabla. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:55` |
| `notes` | Text | Notas |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:87` |
| `part_weight` | Float | Peso (kg por unidad) | Peso del producto en Odoo (kg por unidad de venta). Se llena si está vacío. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:70` |
| `partner_id` | Many2one | Cliente | Cliente que aprueba el PPAP. | sí | `res.partner` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:49` |
| `product_tmpl_id` | Many2one | Producto | Producto que se somete a aprobación. | sí | `product.template` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:52` |
| `project_id` | Many2one | Desarrollo | Proyecto de desarrollo (FT-…) del producto. Si está vacío, «Actualizar desde Odoo» lo busca por el artículo del desarrollo. |  | `project.project` |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:57` |
| `psw_attachment_id` | Many2one | PSW emitido |  |  | `ir.attachment` |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:84` |
| `psw_date` | Date | Fecha del PSW |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:83` |
| `psw_explanation` | Text | Explicación / comentarios del PSW | Obligatorio si algún resultado no cumple el registro de diseño. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:79` |
| `psw_signed_by_id` | Many2one | Firmó el PSW |  |  | `res.users` |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:81` |
| `psw_signed_title` | Char | Puesto de quien firma |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:82` |
| `reason` | Selection | Motivo | Por qué se hace el PPAP. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:65` |
| `safety_regulatory` | Boolean | Requisito de seguridad o regulatorio | La parte tiene requisitos de seguridad o regulatorios del cliente. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:73` |
| `sgi_filled_at` | Datetime | Actualizado desde Odoo el |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:85` |
| `sgi_pending_submit_count` | Integer | Por presentar pendientes | Elementos a presentar (S) que siguen pendientes. |  |  | compute `_compute_sgi_pending_submit_count`, sin guardar |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:86` |
| `state` | Selection | Estado | Preparación, enviado, aprobado, interino o rechazado. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:73` |

## Métodos públicos (10)

| Método | Qué hace (docstring) |
|---|---|
| `action_approve` | — |
| `action_mark_enviado` | — |
| `action_reject` | — |
| `action_reset` | — |
| `action_set_interino` | — |
| `action_sgi_build_package` | Adjunta al PPAP el paquete (PSW + índice + resultados) y el PDF de cada evidencia. |
| `action_sgi_fill` | — |
| `action_sgi_issue_psw` | — |
| `create` | — |
| `write` | — |
