<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.fmea.line`

**Línea de AMEF** (Model).

Modo de falla de un AMEF: severidad, ocurrencia y detección antes y después de las acciones (NPR).

Orden: `fmea_id, sequence, id`.

Archivos: `addons/quimibond_sgi/models/sgi_fmea.py`, `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py`, `addons/quimibond_sgi/models/sgi_fmea_auto.py`.

## Campos (33)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `action_line_ids` | One2many | Acciones |  |  | `sgi.action.line` |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:181` |
| `action_priority` | Selection | Prioridad de acción (AP) | Sale de la tabla de Prioridad de Acción (SGI → Configuración). Vacía si la tabla no tiene un renglón para esta severidad, ocurrencia y detección. |  |  | compute `_compute_action_priority`, guardado |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:114` |
| `action_priority_post` | Selection | AP post |  |  |  | compute `_compute_action_priority`, guardado |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:118` |
| `auto_key` | Char | Clave de origen | Identifica el renglón que generó Odoo para no duplicarlo al actualizar. |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_auto.py:43` |
| `cause` | Char | Causa |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:173` |
| `current_controls` | Char | Controles actuales |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:175` |
| `detection` | Selection | Detección (D) |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:176` |
| `detection_controls` | Char | Controles de detección (DC) | Lo que detecta la causa o el modo de falla antes de que salga. Califica la detección. Vacío: el formato impreso usa «Controles actuales». |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:107` |
| `detection_post` | Selection | Detección post |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:186` |
| `effect` | Char | Efecto |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:171` |
| `failure_mode` | Char | Modo de falla |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:170` |
| `fmea_id` | Many2one | AMEF |  | sí | `sgi.fmea` |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:167` |
| `function_item` | Char | Función del elemento del proceso |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:101` |
| `function_step` | Char | Función del paso y característica del producto |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:102` |
| `function_work` | Char | Función del elemento de trabajo y característica del proceso |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:103` |
| `nc_ids` | Many2many | NC del modo de falla |  |  | `quality.alert` |  |  | `addons/quimibond_sgi/models/sgi_fmea_auto.py:51` |
| `npr` | Integer | NPR | Severidad × ocurrencia × detección. Con 100 o más la línea pide acción terminada y re-evaluación antes de marcar el AMEF vigente. |  |  | compute `_compute_npr`, guardado |  | `addons/quimibond_sgi/models/sgi_fmea.py:177` |
| `npr_post` | Integer | NPR post |  |  |  | compute `_compute_npr_post`, guardado |  | `addons/quimibond_sgi/models/sgi_fmea.py:187` |
| `occurrence` | Selection | Ocurrencia (O) |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:174` |
| `occurrence_evidence` | Char | Datos de ocurrencia | NC del modo de falla contra órdenes terminadas del producto en los últimos 12 meses. Es el dato para calificar la ocurrencia; la calificación la pone el equipo. |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_auto.py:47` |
| `occurrence_post` | Selection | Ocurrencia post |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:185` |
| `post_note` | Char | Justificación NPR post | Obligatoria para marcar el AMEF vigente cuando el NPR post de un modo de falla con NPR alto no baja respecto al inicial (p. ej. la severidad no puede reducirse por diseño). |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:188` |
| `prevention_controls` | Char | Controles de prevención (PC) | Lo que evita que ocurra la causa. Califica la ocurrencia. |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:105` |
| `process_item` | Char | Elemento del proceso | Sistema, subsistema o producto que se analiza (AIAG-VDA paso 2). |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:91` |
| `requires_action` | Boolean | Requiere acción |  |  |  | compute `_compute_npr`, guardado |  | `addons/quimibond_sgi/models/sgi_fmea.py:180` |
| `sequence` | Integer | Secuencia |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:168` |
| `severity` | Selection | Severidad (S) |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:172` |
| `severity_post` | Selection | Severidad post |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:184` |
| `source_note` | Char | De dónde sale | Ruta, punto de control o NC de Odoo de donde salió el renglón. |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_auto.py:45` |
| `special_characteristic` | Char | Característica especial | Símbolo del cliente o de Quimibond para una característica especial (p. ej. F, R, S, CC, SC). |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:111` |
| `step` | Char | Paso / Función |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea.py:169` |
| `work_element` | Char | Elemento de trabajo | Máquina, persona, material o condición del paso que puede causar la falla. |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:99` |
| `work_element_type` | Selection | Tipo 4M | Tipo del elemento de trabajo (4M de AIAG-VDA). |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:93` |

## Métodos públicos (1)

| Método | Qué hace (docstring) |
|---|---|
| `unlink` | — |
