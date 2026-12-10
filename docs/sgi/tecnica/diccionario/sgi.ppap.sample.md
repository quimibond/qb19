<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.ppap.sample`

**PPAP: tabla de 10 rollos (elementos 9 y 10)** (Model).

Orden: `ppap_id, kind, sequence, id`.

Archivos: `addons/quimibond_sgi/models/sgi_ppap_sample.py`.

## Campos (20)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `kind` | Selection | Tabla |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:34` |
| `measured` | Char | Rollos con medición | Una «x» por columna medida y un «-» por la vacía. |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:51` |
| `n` | Integer | Rollos medidos |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:50` |
| `name` | Char | Característica |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:36` |
| `point_id` | Many2one | Punto de control |  |  | `quality.point` |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:39` |
| `ppap_id` | Many2one | PPAP |  | sí | `sgi.ppap` |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:33` |
| `result` | Selection | Resultado |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:52` |
| `sequence` | Integer | Secuencia |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:35` |
| `spec` | Char | Especificación |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:37` |
| `unit` | Char | Unidad |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:38` |
| `v1` | Float | Rollo 1 |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:40` |
| `v10` | Float | Rollo 10 |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:49` |
| `v2` | Float | Rollo 2 |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:41` |
| `v3` | Float | Rollo 3 |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:42` |
| `v4` | Float | Rollo 4 |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:43` |
| `v5` | Float | Rollo 5 |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:44` |
| `v6` | Float | Rollo 6 |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:45` |
| `v7` | Float | Rollo 7 |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:46` |
| `v8` | Float | Rollo 8 |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:47` |
| `v9` | Float | Rollo 9 |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_sample.py:48` |

