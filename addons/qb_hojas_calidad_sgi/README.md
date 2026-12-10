# Libros de calidad al SGI (mediciones para PPAP)

Puente entre `quimibond_hojas_calidad` (libros de Rama y de Revisión de tela acabada en Odoo Spreadsheet, de Consolti)
y el SGI. **No cambia el libro ni la forma de capturar**: el laboratorio sigue tecleando en su hoja de cálculo, una
columna por rollo.

## Qué hace

Cada hora (acción planificada «Libros de calidad: pasar mediciones a Calidad») lee los libros de **Rama** y de
**Revisión de tela acabada** que cambiaron desde la última lectura (vigentes, y los cerrados que nunca se leyeron) y, de la hoja
`CAPTURA LAB` (formato F-IT-P-C05-02-01):

* cada **característica** (PESO, ESPESOR, ANCHO DE TELA, ELONGACION…) se liga a un **punto de control con medida**
  del producto (`quality.point`, por su «Característica» del SGI o su título). Si no existe, se crea con la unidad, el
  método y la especificación del propio libro, con frecuencia **Bajo pedido** (Odoo no genera inspecciones en las
  órdenes) y sin plan de control: Calidad lo pasa a su plan cuando lo arme;
* cada **rollo × característica** queda como una **inspección con medida** nativa (`quality.check`) con el promedio de
  las repeticiones (como la hoja PROMEDIOS del libro), las repeticiones en la nota, la fecha del libro, el lote del
  rollo (por el nombre del rollo final o por orden y número de rollo) y la orden;
* se dictamina contra la tolerancia: «38 +5/-3» → aprobado entre 35 y 43. Una especificación sin tolerancia arriba y
  abajo se lee por valor absoluto desde qb_calidad_drive 1.0.3 (decisión de Dirección): «MÁX -3» aprueba entre −3 y 3 y «MIN 40» con 40 o más. Una especificación sin número («170 +/-») no se dictamina;
* si una celda cambia o se borra en el libro, la inspección se corrige o se borra en la siguiente lectura.

**Rama** (desde 1.1.0): el libro de Rama trae su propia `CAPTURA LAB` (rollos a la salida de la Rama, con su propia
especificación). Va en puntos aparte, «PESO · RAMA», «ESPESOR · RAMA»…, para no mezclar dos etapas en un Cpk. De esos
puntos sale el **estudio de habilidad** de Calidad: el formato F-IT-P-C14-02-01 de Eduardo Santiago (pestañas PESO,
ESPESOR, ANCHO… del libro de Rama) calcula sobre esos mismos promedios por rollo; el SGI 57.208.0 da su mismo Pp/Ppk y
Cp/Cpk. Si un libro de Rama no tiene `CAPTURA LAB` (solo condiciones de operación), la lectura lo dice y no pasa nada.

El PPAP (elementos 9, 10 y 11 en una revalidación) ya lee esas inspecciones: resultados dimensionales y de material,
fuera de tolerancia y Cpk con 25 mediciones o más. Calidad las ve también en Calidad → Inspecciones (lista, pivote,
gráfica).

**Desde 1.2.0** el código que pasa la hoja a inspecciones (`volcado.py`) y el lector (`libro.py`) viven en
`qb_calidad_drive`, que lee los mismos libros cuando Calidad los tiene en Google Drive. Este puente además le avisa a
Drive cuándo un artículo ya se captura en Odoo: en cuanto un libro de Odoo del mismo tipo y artículo pasa mediciones,
el libro de Drive deja de leerse (conserva lo que ya pasó). La celda del libro pasó de `qb_hoja_ref` a `qb_libro_ref`
(la migración la copia).

## Dónde se ve

Calidad → Laboratorio tela acabada → **Libros y mediciones**: cada libro con la última lectura, cuántas mediciones
pasó, qué no pudo leer y el botón «Pasar mediciones ahora».

## Cómo lee la hoja de cálculo

Odoo Spreadsheet guarda un JSON base más las revisiones de cada usuario. `qb_calidad_drive/models/libro.py` (Python puro, con pruebas en
`tests_puros/hojas_calidad`) aplica las revisiones vigentes (captura, borrado, deshacer y rehacer, insertar y quitar
renglones o columnas, mover rangos) y lee el contenido tecleado; las fórmulas no cuentan como medición. Un comando que no
interpreta queda anotado en la lectura del libro.

## Fuera de alcance (por ahora)

* La hoja `CAPTURA PROCESO` de Rama (condiciones de operación: temperaturas, velocidades).
* Fórmulas: solo cuenta lo tecleado.

## Pruebas

`tests_puros/hojas_calidad` corre en el CI. Las de Odoo (`tests/test_pasar_mediciones.py`, mediciones de prueba
inventadas para la prueba) necesitan Enterprise: en el shell del build, `--test-tags qb_hojas_calidad_sgi`.
