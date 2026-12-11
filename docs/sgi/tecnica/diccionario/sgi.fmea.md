<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.fmea`

**AMEF - Análisis de Modo y Efecto de Falla (P-C10)** (Model). Hereda de: `sgi.base.mixin`.

AMEF de proceso o de diseño (P-C10) con sus líneas y NPR máximo; ligado al plan de control. No pasa a vigente con NPR alto sin acción.

Orden: `folio desc`.

Archivos: `addons/quimibond_sgi/models/sgi_fmea.py`, `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py`, `addons/quimibond_sgi/models/sgi_fmea_auto.py`, `addons/quimibond_sgi/models/sgi_links.py`.

## Campos (21)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `ap_high_count` | Integer | AP alta | Modos de falla con Prioridad de Acción alta. |  |  | compute `_compute_ap_high_count`, guardado |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:147` |
| `confidentiality` | Selection | Nivel de confidencialidad |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:142` |
| `control_plan_id` | Many2one | Plan de control | Plan de control que materializa los controles de este AMEF (cadena IATF PFMEA → plan de control). |  | `sgi.control.plan` |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:39` |
| `date` | Date | Fecha | Fecha del AMEF. |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:44` |
| `date_revision` | Date | Fecha de revisión |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:139` |
| `fmea_type` | Selection | Tipo | De proceso (PFMEA) o de diseño (DFMEA). | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:27` |
| `line_ids` | One2many | Modos de falla | Escalas AIAG 1–10: severidad, ocurrencia y detección; NPR = S × O × D. Un NPR ≥ 100 marca la línea en rojo y, para marcar el AMEF vigente, exige acción terminada, re-evaluación capturada (S/O/D post) y un NPR post menor al inicial o la justificación escrita de por qué no baja. |  | `sgi.fmea.line` |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:52` |
| `max_npr` | Integer | NPR máximo | El NPR más alto de sus modos de falla. Se calcula solo. |  |  | compute `_compute_max_npr`, guardado |  | `addons/quimibond_sgi/models/sgi_fmea.py:56` |
| `model_platform` | Char | Modelo / plataforma | Vehículo o programa del cliente, si aplica. |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:138` |
| `name` | Char | Nombre |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:26` |
| `partner_id` | Many2one | Cliente |  |  | `res.partner` |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:137` |
| `process_id` | Many2one | Proceso | Proceso que analiza el AMEF. |  | `sgi.process` |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:34` |
| `product_tmpl_id` | Many2one | Producto | Producto que analiza el AMEF. |  | `product.template` |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:32` |
| `responsible_id` | Many2one | Responsable del proceso | Responsable del AMEF (AIAG-VDA: Process Responsibility). |  | `res.users` |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:140` |
| `revision` | Char | Revisión |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:43` |
| `sgi_auto_at` | Datetime | Actualizado desde Odoo el |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_auto.py:58` |
| `sgi_nc_count` | Integer | # NC ligadas |  |  |  | compute `_compute_sgi_nc_count`, sin guardar |  | `addons/quimibond_sgi/models/sgi_fmea.py:60` |
| `sgi_nc_ids` | One2many | NC ligadas |  |  | `quality.alert` |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:59` |
| `sgi_unrated_count` | Integer | Renglones sin calificar | Modos de falla sin severidad, ocurrencia o detección. |  |  | compute `_compute_sgi_unrated_count`, sin guardar |  | `addons/quimibond_sgi/models/sgi_fmea_auto.py:59` |
| `state` | Selection | Estado | Borrador, vigente u obsoleto. No pasa a vigente con un NPR alto sin acción. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:46` |
| `team_ids` | Many2many | Equipo AMEF | Personas que hicieron el AMEF. |  | `res.users` |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:45` |

## Métodos públicos (6)

| Método | Qué hace (docstring) |
|---|---|
| `action_set_borrador` | — |
| `action_set_obsoleto` | — |
| `action_set_vigente` | — |
| `action_sgi_fmea_from_odoo` | — |
| `action_view_sgi_ncs` | — |
| `write` | — |
