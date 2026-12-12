<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.fmea.ap.rule`

**Prioridad de Acción del AMEF (tabla AIAG-VDA)** (Model).

Renglón de la tabla de Prioridad de Acción AIAG-VDA: rangos de S, O y D → H, M o L.

Orden: `sequence, id`.

Archivos: `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py`.

## Campos (10)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `action_priority` | Selection | Prioridad de acción |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:27` |
| `active` | Boolean | Activo |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:29` |
| `detection_max` | Integer | Detección hasta |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:26` |
| `detection_min` | Integer | Detección desde |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:25` |
| `occurrence_max` | Integer | Ocurrencia hasta |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:24` |
| `occurrence_min` | Integer | Ocurrencia desde |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:23` |
| `sequence` | Integer | Secuencia |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:20` |
| `severity_max` | Integer | Severidad hasta |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:22` |
| `severity_min` | Integer | Severidad desde |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:21` |
| `source` | Char | Fuente | Manual y página de donde se tomó el renglón. |  |  |  |  | `addons/quimibond_sgi/models/sgi_fmea_aiag_vda.py:28` |

## Métodos públicos (3)

| Método | Qué hace (docstring) |
|---|---|
| `create` | — |
| `unlink` | — |
| `write` | — |
