<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.ppap.import`

**Importar el listado de PPAP de Calidad (F-P-C14-01)** (TransientModel).

Archivos: `addons/quimibond_sgi/models/sgi_ppap_import.py`.

## Campos (5)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `file` | Binary | Listado (Excel) |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:103` |
| `filename` | Char | Archivo |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:104` |
| `line_ids` | One2many | Renglones |  |  | `sgi.ppap.import.line` |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:106` |
| `summary` | Text | Resumen |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:107` |
| `tested` | Boolean |  |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_ppap_import.py:105` |

## Métodos públicos (2)

| Método | Qué hace (docstring) |
|---|---|
| `action_load` | — |
| `action_test` | — |
