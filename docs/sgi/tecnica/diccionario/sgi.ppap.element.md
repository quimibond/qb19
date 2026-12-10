<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.ppap.element`

**Elemento de un PPAP** (Model).

Elemento de un PPAP con su documento, AMEF o plan de control y su estado.

Orden: `ppap_id, sequence, id`.

Archivos: `addons/quimibond_sgi/models/sgi_ppap.py`, `addons/quimibond_sgi/models/sgi_ppap_auto.py`.

## Campos (13)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `attachment_ids` | Many2many | Anexos | Archivos que se agregan al paquete en este elemento (p. ej. en el 17: hoja de empaque, MSDS, certificado ISO). Los PDF se adjuntan tal cual al generar el paquete. |  | `ir.attachment` |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:720` |
| `control_plan_id` | Many2one | Plan de control |  |  | `sgi.control.plan` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:306` |
| `document_id` | Many2one | Documento |  |  | `documents.document` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:307` |
| `fmea_id` | Many2one | AMEF |  |  | `sgi.fmea` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:305` |
| `name` | Char | Elemento |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:291` |
| `notes` | Text | Notas |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:308` |
| `ppap_id` | Many2one | PPAP |  | sí | `sgi.ppap` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:288` |
| `sequence` | Integer | N° |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:290` |
| `source_note` | Char | De dónde sale | Qué encontró Odoo para este elemento y por qué quedó listo o pendiente. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:745` |
| `source_ref` | Reference | Evidencia en Odoo | Registro de Odoo que respalda el elemento. Lo llena «Actualizar desde Odoo»; se puede cambiar. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_auto.py:742` |
| `state` | Selection | Estado |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:292` |
| `submission` | Selection | S/R | Según el nivel AIAG del expediente: S se presenta al cliente y bloquea el envío si está pendiente; R se retiene en planta a disposición. Editable por elemento (p. ej. nivel 4). | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:298` |
| `template_id` | Many2one | Elemento (catálogo) |  |  | `sgi.ppap.element.template` |  |  | `addons/quimibond_sgi/models/sgi_ppap.py:289` |

## Métodos públicos (2)

| Método | Qué hace (docstring) |
|---|---|
| `action_sgi_open_source` | — |
| `unlink` | — |
