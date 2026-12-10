# Aprovechar las mediciones de Calidad (qb_calidad_mediciones)

Se monta sobre las inspecciones con medida (`quality.check`) que salen de los libros de Rama e Inspección de Calidad
(`qb_calidad_drive` para Google Drive y el puente `qb_hojas_calidad_sgi` para los libros de Odoo). **No cambia el lector
ni los libros**: hereda `qb.calidad.volcado` y agrega lo que hace falta al pasar cada libro.

Pedido de Dirección (10-dic-2026, «Todas»), revisado contra los libros de Drive y producción antes de construir.

## 1. Lote y datos del rollo

* **Lote por la orden del libro.** El libro anota la orden como «20023-J» y producción nombra el lote «20023 J2»
  (folio, letra del proceso del código y un número). Si el rollo no se encuentra como rollo final de Odoo, la medición
  se liga con los lotes del mismo artículo (o su par en kg, «I…») cuyo nombre es ese folio con esa letra. No confunde
  «200231» con «20023» (`models/calculos.py`, `lote_de_la_orden`). Comprobado: el lote «20023 J2» de WJ042Q22JNN160
  salió a TQ-1 en TL/OUT/13207.
* **Un lote que se llama solo con un número no cuenta** (1.0.5): «1», «2»… son lotes de carga de inventario (producción
  tiene 111, uno por artículo) y el «# ROLLO» del libro es el número de rollo de la orden; tomarlos ligaba órdenes
  distintas al mismo lote. Se descartan y manda la orden del libro.
* **Lo que anotó el laboratorio** queda en la medición: etapa (Rama o Inspección), especificación como viene en el libro
  («42 +5/-5», «MÁX -3»), orden, rollo, máquina de tejido, rama, operador de rama, laboratorista e hilo con su lote.
* Calidad → **Mediciones de los libros**: lista, carta (gráfica por fecha) y pivote, con filtros por etapa, fuera de
  especificación, sin lote y agrupaciones por característica, orden, máquina, rama y operador.

Las mediciones que ya estaban antes de instalar se completan solas: al instalar (y al subir a 1.0.2, para main) se
marcan para volver a leer todos los libros de Drive ya leídos y la acción planificada de `qb_calidad_drive` los lee
en segundo plano; la lectura corrige las mediciones existentes, no duplica (`hooks.py`, `releer_libros`).

**Límites de un solo lado** (desde 1.0.2, decisión de Jose del 10-dic): «MÁX -3» se dictamina por valor absoluto
(−3 a 3) y «MIN 40» se guarda como mínima 40 y máxima 0, que quiere decir «sin máximo» (`calculos.limites`, la misma
regla que `qb_calidad_drive` 1.0.3). El CoA y el Cpk usan solo el límite que hay.

## 2. Avisos de proceso

Al pasar un libro se revisan sus mediciones con **fecha del libro** («FECHA» del rollo, campo `qb_fecha_libro`) desde
`qb_calidad_mediciones.alertas_desde` hasta hoy (se pone sola con la fecha de instalación: el historial no avisa;
vaciarlo apaga los avisos). Un rollo sin fecha en el libro (o con una que no se entiende) no avisa ni entra a la carta
ni al tablero de capacidad (desde 1.0.6, una fecha futura, como 2029 por 2025, queda vacía): su fecha de medición sería la de la lectura (en main, 10-dic-2026, eso abrió ~10,500 avisos
de todo el historial; 1.0.3 los borra y vuelve a leer). Desde 1.0.4 los datos del rollo se escriben sin notas en el
chatter de la inspección:

* **Fuera de especificación**: un rollo cuyo promedio cae fuera de la tolerancia del libro.
* **Fuera de control** (manual SPC de AIAG, carta de individuales con todos los rollos del punto, mínimo 20): un rollo
  fuera de la media ± 3 σ dentro (rango móvil ÷ 1.128, la misma σ del Cp/Cpk del SGI) o 7 seguidos del mismo lado de la
  media. Avisa aunque el rollo esté en especificación: el proceso cambió.

**Sin correos**: los avisos (y el de «CoA listo para enviar») se crean sin el correo de «se le asignó una
actividad»; quedan en la campana y en Mis pendientes. Como mucho **20 avisos nuevos por lectura de un libro**
(`MAX_AVISOS_POR_LIBRO`); los demás salen en las lecturas siguientes.

Un aviso (actividad) por característica y orden, en la primera medición que lo disparó, con clave del SGI para no
repetirse. Va al usuario del parámetro `qb_calidad_mediciones.usuario_alertas` (id), si no al responsable del punto
de control y si no al Jefe de Calidad del SGI (el de «Salida sin CoA»). No levanta NC: la NC la decide Calidad.

## 3. Capacidad (Cpk) y especificación contra la ficha

Calidad → **Capacidad (Cpk) y ficha**: un renglón por artículo, característica y etapa con las mediciones de los
últimos meses (`qb_calidad_mediciones.meses`, 6): rollos, media, mínimo, máximo, Pp/Ppk y Cp/Cpk (el cálculo del estudio
de habilidad del SGI, `sgi_capability.py`), rollos fuera y cliente principal (el de más entregas del artículo en la
ventana; todos los clientes en «Clientes»). Lista con color (rojo Cpk < 1, amarillo < 1.33, gris con menos de 25
rollos), pivote artículo × característica con el peor Cpk, y gráfica. Se recalcula cada noche y con «Recalcular».

En los renglones de **Inspección** se compara la especificación del libro con la **ficha técnica de acabado**
(`quimibond_ficha_tecnica_tela`, si está): peso, ancho, espesor, elongación y encogimiento, pasando unidades (cm ↔ m,
in ↔ mm). «Libro contra ficha»: igual, distinta, la ficha no lo trae, el libro no da tolerancia o unidades no
comparables. «Media contra la ficha»: si lo medido cae en el rango de la ficha.

**Ancho de tela (desde 1.0.7)**: el libro mide el ancho de la **tela relajada**, no el de venta (el del código, …160 =
160 cm) ni el del rollo (Ventas, 10-dic-2026). El libro lo comparaba contra el ancho del código y casi todo salía fuera
(94 % en las telas que tienen el dato, contra 38 % con la ficha). Si la ficha de acabado trae «Ancho de tela relajada»
en la pestaña Características (`ficha.tecnica.spec`, con su tolerancia), el punto de control de ancho (Rama e
Inspección) toma esa especificación al leer el libro: el dictamen de cada rollo, los avisos, el Cpk, el certificado y
el PPAP salen contra la ficha, y «Especificación del libro» muestra la de la ficha. Sin ese renglón en la ficha se queda
la del libro (no se inventa un límite; el «Ancho de rollo» es otra medida y no se usa). En el tablero, el ancho se
compara contra el relajado de la ficha. Al subir a 1.0.7 se vuelven a leer los libros.

**Rendimiento (m/kg, calculado)**: renglón informativo con 1000 ÷ (peso × ancho) de cada rollo de Inspección (lo que el
libro llama «RENDIMIENTO»), junto al rendimiento de la ficha y el «Rendimiento medido» que la ficha propone a
Ingeniería. **No es para costear**: el ancho del laboratorio es el de tela relajada y da menos m/kg que lo pesado en la
lista de empaque (WJ042Q22JNN160: 13.9 contra 14.94 medido y 14.88 de la ficha).

## 4. Certificado por embarque

En la salida a un cliente que exige CoA (`sgi_requires_coa` del SGI):

* «**CoA con las mediciones**» arma el certificado (PDF bilingüe, un bloque por producto y lote: especificación del
  libro, rollos, mínimo, máximo, promedio, resultado) con las mediciones de **Inspección** del lote y lo adjunta. Solo
  si **cada lote** tiene mediciones y **ninguna** característica con tolerancia sale no conforme; si no, dice qué falta
  y no adjunta nada. «MÁX x» sale con su especificación y sin dictamen.
* Se intenta solo **cada hora** (acción planificada, hasta 50 salidas por corrida) con las salidas hechas de los últimos
  30 días, y nunca antes de `alertas_desde` (la fecha de instalación: lo de antes no genera CoA ni avisos solo), que
  siguen pendientes (parámetro `qb_calidad_mediciones.coa_automatico`, encendido). Desde 1.0.4 **no** se
  genera al validar la salida: el PDF dentro de la validación alargaba el surtido. Desde la lista de salidas: Acción → «Generar CoA con
  las mediciones» (sirve para las pendientes de antes).
* **Adjuntar no manda nada.** Deja el aviso «CoA listo para enviar»; «**Enviar CoA**» lo manda a «Reciben el CoA» del
  cliente con la plantilla del SGI y cierra el aviso. «Vista previa del CoA» enseña el PDF en cualquier momento (con la
  leyenda VISTA PREVIA si está incompleto).

## 5. Trazabilidad en reclamaciones y NC

* **Lote**: botones «Mediciones» y «Embarques» (salidas a clientes con ese lote, para la contención) y el bloque «Lo que
  anotó el laboratorio» (rollos medidos, orden, máquina, rama, operador, laboratorista, hilo).
* **Reclamación** (`helpdesk.ticket` con `sgi_lot_id`) y **NC** (`quality.alert` con lotes): botones «Mediciones del
  lote» y «Embarques del lote».

Necesita que la reclamación o la NC traigan el lote: al 10-dic ninguna reclamación ni NC externa de producción lo tenía.

## Pendiente

* Receta de rama desde la hoja `CAPTURA PROCESO` (temperaturas por zona, velocidades, alimentación): los libros la traen
  incompleta y con columnas distintas por libro; va en una segunda fase.

## Pruebas

`tests_puros/calidad_mediciones` (CI). Las de Odoo (`tests/test_mediciones.py`, mediciones inventadas para la prueba)
necesitan Enterprise: en el shell del build, `--test-tags qb_calidad_mediciones`.
