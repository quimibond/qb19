<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.supplier.code`

**Código de proveedor de Quimibond en una planta del cliente** (Model).

Orden: `partner_id, plant, id`.

Archivos: `addons/quimibond_sgi/models/sgi_supplier_code.py`.

## Campos (5)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `code` | Char | Código de proveedor | El número de proveedor que esta planta le dio a Quimibond. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_supplier_code.py:26` |
| `company_id` | Many2one | Compañía |  | sí | `res.company` |  |  | `addons/quimibond_sgi/models/sgi_supplier_code.py:28` |
| `note` | Char | Fuente | De dónde sale el código (correo, portal del cliente). |  |  |  |  | `addons/quimibond_sgi/models/sgi_supplier_code.py:30` |
| `partner_id` | Many2one | Cliente |  | sí | `res.partner` |  |  | `addons/quimibond_sgi/models/sgi_supplier_code.py:24` |
| `plant` | Char | Planta | Nombre o número de la planta del cliente. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_supplier_code.py:25` |

