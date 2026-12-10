<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.ppap.import.line`

**Renglón del listado de PPAP** (TransientModel).

Orden: `id`.

Archivos: `addons/quimibond_sgi/models/sgi_ppap_import.py`.

## Campos (15)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `action` | Selection | Qué pasa |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:238` |
| `article` | Char | Artículo (listado) |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:244` |
| `customer` | Char | Cliente (listado) |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:242` |
| `date_decision` | Date | Aprobación |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:248` |
| `date_submitted` | Date | Emisión |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:247` |
| `import_ref` | Char | Referencia |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:251` |
| `level` | Char | Nivel |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:245` |
| `note` | Char | Nota |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:252` |
| `part` | Char | Número de parte |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:243` |
| `partner_id` | Many2one | Cliente en Odoo |  |  | `res.partner` |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:249` |
| `product_tmpl_id` | Many2one | Artículo en Odoo |  |  | `product.template` |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:250` |
| `row` | Integer | Renglón |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:241` |
| `sheet` | Char | Hoja |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:240` |
| `status` | Char | Estatus |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:246` |
| `wizard_id` | Many2one |  |  | sí | `sgi.ppap.import` |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:237` |

