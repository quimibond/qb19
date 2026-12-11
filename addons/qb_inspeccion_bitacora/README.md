# Bitácora de Inspección (`qb_inspeccion_bitacora`)

La bitácora de Inspección que Control de Almacén lleva en Excel («FORMATOS DE INSPECCION 2026.xlsx», hoja
«Lecturas (2)») pasa a Odoo con todo su historial: **un registro por rollo** con su calidad, metros, kg, defectos
visuales, folio de liberación y **lote de producción**, el mismo lote con el que `qb_calidad_mediciones` liga las
mediciones de Rama e Inspección. Así se ven juntos, lote por lote, lo que clasificó Inspección y lo que midió el
laboratorio.

Pedido de Jose (11-dic-2026): «necesito que subamos todo lo de inspección a Odoo igual como hicimos lo de calidad.
Quiero todo el histórico».

## Qué lee

| Hoja | Qué trae | Modelo |
|---|---|---|
| `Lecturas (2)` (o cualquier hoja que empiece con «Lecturas») | un renglón por rollo: ARTICULO, CLAVE, MTS, KG, LOTE, LETRA, ROLLO, DEFECTO, FOLIO, DIA (enero de 2026 en adelante) | `qb.inspeccion.rollo` |
| `CONSECUTIVO 2024…` (archivo «Copia de FORMATOS DE INSPECCIÓN 2024-2026») | un renglón por folio: FOLIO, ARTICULO, LOTE, CANTIDAD, FECHA, ESTIRAMIENTO (2024 a principios de 2026, sin rollos ni defectos) | `qb.inspeccion.folio` |

* **Calidad** sale de la letra al final de la CLAVE: sin letra = primera, F = FE, S = segunda, D = desperdicio.
* **Defectos**: separados por espacio («IDR AGU MDA OMC»). Catálogo de Calidad («Defectos_Inspeccion.xlsx», 64
  claves) cargado como datos; una clave que no está se agrega sola con «En el catálogo» apagado (en 2026 hay unas 60:
  FA, PSR, RAS, CONC, INIPAR…) para que Calidad le ponga nombre.
* **Lote**: «21118 J» → orden «21118-J» → lote de producción «21118 J1» del mismo artículo (con o sin «I»), con
  `qb.calidad.volcado._qb_lote_por_orden`. Los lotes de tricot, sin tejer o importación («P5011», «ORI-004-25»,
  «2840») no tienen orden y quedan sin lote.
* Las hojas «Hoja3», «Hoja8»… son copias de unos renglones para imprimir: si el archivo trae «Lecturas», solo se lee
  esa.
* Se descartan (y se cuentan en el resumen del archivo) los renglones sin artículo («#N/A») o con fecha imposible
  (1900); en el archivo del 10-dic-2026 son 565 de 52,520.

## Cómo llega

* **A mano**: Calidad → Archivos de la bitácora → Nuevo, adjuntar el Excel y **Leer**.
* **Por correo**: al buzón `bitacora-inspeccion@<dominio de Odoo>` (alias, `noupdate`). Solo remitentes de los
  dominios del parámetro `qb_inspeccion_bitacora.dominios` (por omisión `quimibond.com`). Si el correo trae varios
  Excel, toma el que dice «INSPECCI».
* Un cron («Calidad: leer los archivos de la bitácora de Inspección», cada hora y en cuanto llega un archivo) los lee
  del más viejo al más nuevo, en tandas de 2,000 rollos con `commit`: si Odoo.sh lo corta, la siguiente vuelta sigue
  donde se quedó.

## Leer sin duplicar

El renglón no trae una llave propia (hay folios sin número de rollo y renglones idénticos), así que cada rollo lleva la
**huella** de todo lo que trae más cuántas veces se repite en el archivo. Cada archivo es la bitácora completa del año:

* lo que ya estaba igual no se toca y lo nuevo se agrega;
* lo que desapareció dentro de las fechas del archivo (se corrigió o se borró en el Excel) se quita, solo si es el
  archivo leído más reciente y trae la hoja «Lecturas»; si son más de 50 rollos y más del 5 % de lo que hay en esas
  fechas no se quitan y el resumen lo dice (un archivo recortado no borra el historial);
* el mismo Excel otra vez (misma huella del archivo) queda «Repetido».

## Pantallas (Calidad)

* **Bitácora de Inspección**: rollos en lista, pivote (artículo × calidad, metros) y gráfica por mes; filtros por
  calidad, con defecto, con o sin lote; agrupar por artículo, lote, defecto, folio o mes. Desde el rollo:
  «Mediciones del lote» (las de los libros de Calidad del mismo lote o, sin lote, de la misma orden y artículo) y
  «Rollos del mismo lote».
* **Lotes: Inspección y mediciones**: cada lote con rollos inspeccionados, metros, % de primera, FE, segunda y
  desperdicio, defectos que más metros bajaron, mediciones y mediciones fuera de especificación.
* En el **lote** (ficha de lote): botón «Rollos inspeccionados» y la sección «Inspección (bitácora)».
* **Folios de liberación (2024–2025)**, **Archivos de la bitácora** y **Defectos visuales** (catálogo editable, con
  rollos y metros por defecto).

## Lo que no hay

* Rollos con defectos solo desde el 5-ene-2026. De 2024 y 2025 solo existen los folios (hojas CONSECUTIVO). Las
  versiones de oct–dic 2025 de la bitácora no están en la memoria de correo.
* La bitácora no dice quién inspeccionó ni en qué mesa. Eso llega con `quimibond_rollos_bitacora` (Inspección por
  rollo en Odoo, aún no en producción); cuando entre, esta bitácora en Excel deja de hacer falta.

## Pruebas

* Puras: `python -m pytest -q tests_puros/inspeccion_bitacora` (lectura del Excel).
* Odoo (Enterprise, Odoo.sh): `--test-tags qb_inspeccion_bitacora`.
