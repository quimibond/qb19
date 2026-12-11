<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.control.plan`

**Plan de control (P-C11)** (Model). Hereda de: `sgi.base.mixin`.

Plan de control (P-C11): puntos de control de calidad por producto y fase, con su AMEF. Estados borrador, vigente y obsoleto.

Orden: `folio desc`.

Archivos: `addons/quimibond_sgi/models/sgi_control_plan.py`, `addons/quimibond_sgi/models/sgi_links.py`.

## Campos (26)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `change_level` | Char | Nivel de cambio de ingeniería | Último nivel de cambio del número de parte del cliente (AIAG: Latest Change Level). |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:195` |
| `customer_eng_approval` | Char | Aprobación de ingeniería del cliente | Nombre de quien aprueba en el cliente, si lo pide. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:202` |
| `customer_eng_date` | Date | Fecha de aprobación de ingeniería del cliente |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:204` |
| `customer_quality_approval` | Char | Aprobación de calidad del cliente | Nombre de quien aprueba en el cliente, si lo pide. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:205` |
| `customer_quality_date` | Date | Fecha de aprobación de calidad del cliente |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:207` |
| `date_origin` | Date | Fecha de origen | Fecha en que se hizo el plan por primera vez. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:191` |
| `date_revision` | Date | Fecha de revisión | Fecha de la revisión vigente del plan. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:193` |
| `document_id` | Many2one | Especificación del cliente | Especificación del cliente en la que se basa el plan. |  | `documents.document` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:180` |
| `fmea_count` | Integer | # AMEF |  |  |  | compute `_compute_fmea_count`, sin guardar |  | `addons/quimibond_sgi/models/sgi_control_plan.py:179` |
| `fmea_ids` | One2many | AMEF ligados |  |  | `sgi.fmea` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:178` |
| `key_contact_id` | Many2one | Contacto clave | Persona de contacto del plan (AIAG: Key Contact/Phone). Se imprime con su teléfono. |  | `res.users` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:185` |
| `name` | Char | Nombre |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:155` |
| `notes` | Text | Notas |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:182` |
| `other_approval` | Char | Otra aprobación |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:211` |
| `other_approval_date` | Date | Fecha de otra aprobación |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:212` |
| `partner_id` | Many2one | Cliente | Cliente para el que se hace el plan de control. |  | `res.partner` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:156` |
| `phase` | Selection | Fase | Fase del producto: prototipo, prelanzamiento, lanzamiento seguro (AIAG 2024) o producción. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:161` |
| `plant_approval_date` | Date | Fecha de aprobación de planta |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:210` |
| `plant_approval_id` | Many2one | Aprobación de planta | Quien aprueba el plan en Quimibond. |  | `res.users` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:208` |
| `point_count` | Integer | N° de puntos |  |  |  | compute `_compute_point_count`, sin guardar |  | `addons/quimibond_sgi/models/sgi_control_plan.py:177` |
| `point_ids` | One2many | Puntos de control |  |  | `quality.point` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:175` |
| `product_tmpl_ids` | Many2many | Productos | Productos que cubre el plan. |  | `product.template` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:159` |
| `revision` | Char | Revisión |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:168` |
| `state` | Selection | Estado | Borrador mientras se arma; vigente cuando aplica; obsoleto cuando se sustituye. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:169` |
| `supplier_code` | Char | Código de proveedor | Número de proveedor que el cliente le dio a Quimibond. Sale del cliente («Código de proveedor en el cliente»); se puede cambiar aquí. |  |  | compute `_compute_supplier_code`, guardado |  | `addons/quimibond_sgi/models/sgi_control_plan.py:198` |
| `team_ids` | Many2many | Equipo multidisciplinario | Equipo que hizo el plan (AIAG: Core Team). |  | `res.users` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:188` |

## Métodos públicos (9)

| Método | Qué hace (docstring) |
|---|---|
| `action_open_orphan_points` | Puntos de calidad reales del piso que no pertenecen a ningún plan. |
| `action_set_borrador` | — |
| `action_set_obsoleto` | — |
| `action_set_vigente` | — |
| `action_sgi_print_aiag` | — |
| `action_view_fmeas` | — |
| `action_view_points` | — |
| `create` | — |
| `write` | — |
