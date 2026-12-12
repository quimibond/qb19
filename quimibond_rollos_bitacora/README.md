# quimibond_rollos_bitacora

Taras por producto y operación, bitácora de rollos, pesaje en Rama, Inspección y desperdicio de la MO en kg.
Diseño técnico v5.4 (§3.2, §8, §9, §10, §12, §13, §16). Entregas: **Rama** (1.x) e **Inspección + desperdicio** (2.0).

## Qué hay
- `mrp.tara.producto`: Manufactura → Configuración → Taras por producto. Rama y Clasificación final.
  Botón **Cargar taras iniciales** (66 de Rama, 36 de Clasificación final; archivos en `data/`).
  Empata por referencia interna: primero el «I…» (kg), luego el código tal cual.
- `mrp.rollo.bitacora` (+ `mrp.rollo.medicion.rama`): Manufactura → Reportes → Bitácora de rollos.
- Botones en la lista de operaciones (como PESAR en tejido), solo en operaciones listas o en proceso:
  - **PESAR ROLLO** (Rama): bruto − tara = neto, lote `<último segmento de la MO>-<NNNN>`, etiqueta ZPL
    solo con el código de barras. La ventana se cierra al imprimir la etiqueta.
  - **PESAR DESPERDICIO** (Rama): un pesaje por orden de cada subproducto, Desperdicio Tejido y Desperdicio Orillas (3.23.0; peso real,
    báscula IoT o captura manual). Requiere el subproducto en la lista de materiales del «I…». Si el
    subproducto lleva seguimiento por lote, usa el lote mensual de la planta («MM-AAAA») y lo crea si no existe.
  - **INSPECCIONAR** (Inspección): se escanea la etiqueta de Rama; clasificación inicial (PQ/FE/2das/DESP),
    no. de empalmes, metros, defectos, máquina (Revisadora) y operador (número de empleado). Imprime la
    etiqueta preliminar F-P-I01-02 (ZPL; Kgs = neto de Rama). Inspección no pesa y no tiene QC.
- La operación de Inspección y la MO **no cierran** si queda algún rollo sin inspeccionar.
- `calidad.defecto.tela`: Configuración → Defectos de tela. 64 siglas de Tejido/Acabado cargadas desde
  `CATALOGO DE DEFECTOS.xlsx` (hoja ACABADO; incluye MERMA). Las siglas de un rollo se separan con espacio.
- `mrp.inspeccion.restriccion`: Configuración → Restricciones de Inspección (botón **Cargar restricciones
  iniciales**: el centro 9 no revisa «WD» y revisa solo WN075Q66JBL205 y WJ070Q66JBL205). Se evalúa sobre el
  código sin el prefijo «I» al registrar la inspección.
- `es_desarrollo` en la MO (pestaña Rollos); la MO en kg lo hereda de la de metros por MTO.
- En las órdenes con Rama se oculta el lote único de la orden (los lotes son los de cada rollo).
- Ajustes de Manufactura: alertas de metros y tamaño de las etiquetas de Rama y preliminar.

## Ajustes de la prueba en piso con operadores (3.34.0, 2026-12-08)

- **El rollo de Rama es solo registro.** Ya no se lee su etiqueta en Inspección, no se corta ni se junta, y la bitácora ya no
  lleva «pendiente/inspeccionado»: el rollo de Inspección (`mrp.rollo.final`, lote `<baño>-F001`) es el definitivo y se
  registra directo contra la orden. El baño ya no se bloquea por rollos de Rama sin inspeccionar ni por tramos; solo exige
  al menos un rollo registrado en Inspección. Los campos viejos (`estado_inspeccion`, `rollo_final_insp_ids`, `mrp.rollo.tramo`)
  se quedan para ver lo registrado antes.
- **Metraje y empalmes por cliente** (`mrp.rollo.metraje`, Manufactura → Configuración → «Metraje por cliente»; 103 renglones de
  las tablas P-I01-07 y P-I01-08 cargados con `noupdate`). El cliente se pone en la orden (`cliente_metraje_id`, pestaña Rollos): se
  llena solo si el artículo tiene un solo cliente; con varios, la estación lo pregunta y lo deja en la orden. El artículo se busca
  por su código sin la «I» de kg. Los metros del rollo se validan contra el rango de la tabla (`500 ± 100`, `120 [-10/+0]`) y los
  empalmes contra el máximo; fuera de la tabla avisa y pide «Sí, registrar fuera de la tabla» con motivo (queda en el rollo y en
  el chatter). Renglones sin rango (`1000`, `1500` sin tolerancia) solo muestran la referencia; sin renglón no se valida.
- **Merma del baño**: ya no se compara rollo contra rollo con Rama. Se compara el total de kg pesados en Rama contra el total
  registrado en Inspección (rollos, tramos y desperdicio). La estación lo muestra y, al cerrar, si pasa del límite de Ajustes
  (3 %) deja una nota en el chatter; nunca bloquea. El baño cierra al terminar INSPECCION.
- **QUITAR TRAMO se retira** y **JUNTAR TRAMOS pasa a ETIQUETAR TRAMOS** (`rollo.tramos.etiquetar.wizard`, misma clave de acceso
  `juntar_tramos`): el botón siempre está junto a INSPECCIONAR, pregunta si el tramo es de FE, Segunda o Desperdicio, y se usa las
  veces que haga falta. Cada tramo de FE o Segunda toma el siguiente número de rollo final y sus metros los captura el operador
  (alerta contra los teóricos de la ficha). El Desperdicio se etiqueta DESPERDICIO TEJIDO y sus kg se suman al mismo lote mensual
  del desperdicio de Rama (`<baño>-<mm-aaaa>`), no a un lote por tramo (revierte esa parte de 3.33.0).

## Una sola etiqueta en Inspección (3.34.4, 2026-12-10)

- En la **orden en kg (OP-KG)** solo se imprime la **etiqueta de Inspección** (68 × 38 mm), al registrar y al reimprimir. Se quitó el
  botón «Etiqueta final» de la pestaña Rollos de la orden en kg y del rollo final, y la etiqueta final ya no sale en el menú
  Imprimir del rollo (la prueba de piso imprimió las dos al reimprimir).
- La **etiqueta final** (76 × 102 mm) se imprime solo en la **orden en metros (OP-M)**, con el ícono de cada renglón de Empaque.
- Se retira el ajuste «Etiqueta al confirmar en la revisadora» (`inspeccion_imprime`): ya no cambia nada. Sin migración.

## Ajustes menores tras la prueba en piso (3.34.3, 2026-12-09)

- **La validación del estándar del cliente solo aplica a rollos PQ.** En FE y Segunda no se compara contra la tabla (metros ni
  empalmes), no se pide cliente ni renglón y no hay excepción con motivo. La ventana lo dice en «Tabla del cliente».
- **Defectos en PQ:** se pueden registrar defectos leves o menores, opcionales y solo de referencia. No cambian la
  clasificación, no van a las siglas del lote ni a la etiqueta. En FE y Segunda siguen siendo obligatorios.
- **Tramos de Desperdicio:** los metros no se capturan; se calculan como kg netos × rendimiento de tela acabada de la ficha (0 si
  la ficha no tiene rendimiento) y se muestran como «Metros (calculados con el rendimiento)». En FE y Segunda se siguen capturando.
- Sin migración. Pruebas nuevas: 99, 99b y 99c (166 en total).

## Tramos con su propio consecutivo y desperdicio aparte (3.34.2, 2026-12-09)

- Los rollos de tramos (FE, Segunda y Desperdicio) se numeran **`<baño>-T001`, `T002`, …**, por baño, y **no gastan número de
  rollo final**: los rollos de Inspección siguen `F001`, `F002`, … continuos. La etiqueta y su código de barras llevan `T001`.
- El **Desperdicio de un tramo es otra partida**: su propio lote (`<baño>-T001`) y su propia etiqueta, aparte del desperdicio
  de Tejido que pesa Rama (lote del mes). En el traslado DESPERDICIOS ACABADO Almacén lee una etiqueta por cada una. Revierte la
  parte de 3.34.0 que los sumaba en el lote mensual (vuelve a lo de 3.33.0, con el código `T`).
- Los tramos viejos con nombre `F…` o `D…` se respetan tal cual.

## Cliente de la orden desde Contactos (3.34.1, 2026-12-08)

- La orden en kg lleva el **Cliente** (`cliente_rollo_id`, contacto de Odoo, pestaña Rollos). Ya **no se asigna solo**: se
  elige a mano, en la orden o en la estación de Inspección (que lo pide cuando el artículo tiene tabla de metraje, y lo deja en la
  orden). Con el cliente y el artículo se busca el renglón de las tablas P-I01-07 y P-I01-08; si el cliente tiene varios renglones
  del artículo se elige uno, y si no tiene ninguno no se valida (la estación lo dice).
- El catálogo «Metraje por cliente» trae ahora **Contactos del cliente** (`partner_ids`, varios por renglón: hay renglones de
  varias plantas). El botón **Ligar a Contactos** (y la migración 19.0.3.34.1) liga por nombre solo cuando el nombre da un único
  contacto; el resto se liga a mano (filtro «Sin contacto de Odoo»). Un renglón sin contacto no se usa para validar.

## 3.24.2 (2026-11-25)

- La casilla del exceso de peso se llama «Sí, registrar con el exceso»: tenía la misma etiqueta que la de «sin tramo» y Odoo.sh marcaba el aviso de etiquetas duplicadas.

## 3.24.1 (2026-11-25)

- «Quitar tramo» con rendimiento en la ficha propone los metros teóricos (kg teóricos × rendimiento); en 3.24.0 salían en 0.00.

## Ajustes del piloto de Contitech (3.24.0, 2026-11-24)

- **Empaque vs. laboratorio**: si Empaque cambia la calidad que dejó el laboratorio pide un motivo distinto del del laboratorio, y queda en el chatter.
- **Exceso de peso**: Inspección con más kg que Rama ya no bloquea; pide «Sí, registrar con el exceso» y motivo (chatter). Parámetro `quimibond_rollos_bitacora.tolerancia_peso_pct` (1 % de fábrica, se carga una vez): dentro de ese porcentaje solo avisa.
- **Medición del exceso**: el rollo final guarda `exceso_rama_kg`, `exceso_rama_pct` y su motivo (también dentro de la tolerancia); filtro «Con exceso contra Rama» y columnas opcionales en la lista.
- **Tramo teórico**: el operador no pesa el tramo; se registra con kg teóricos (peso de Rama − rollo − lo ya registrado) y metros teóricos (kg × rendimiento de la ficha; se capturan si la ficha no lo tiene). El rollo armado se pesa y etiqueta al final con JUNTAR TRAMOS.
- **Aviso de cierre**: kg en rollos de Rama + desperdicio de Rama contra el crudo surtido (con la orden como respaldo); la misma base para `cierre_minimo_pct`.
- **Nota del laboratorio** con saltos de línea (antes mostraba `<br/>`); mensaje de «sin tramo» con el total registrado contra Rama.

## Dos desperdicios en Rama y rollos finales en la orden en metros (3.23.0, Dirección, 2026-11-22)

- **PESAR DESPERDICIO (Rama) pesa dos subproductos**, cada uno una vez por orden, con su lote, su peso y su etiqueta:
  - **DESPERDICIO TEJIDO**: los lienzos o tela que se elimina durante el proceso (campos `desperdicio_*`, como hasta ahora).
  - **DESPERDICIO ORILLAS**: la orilla de la tela que se retira en la Rama (campos nuevos `desperdicio_orillas_*`).
  La ventana pregunta cuál se pesa (por defecto, Tejido) y avisa si ese ya se pesó; el otro sigue disponible. Los dos
  deben estar en la lista de materiales del «I…» como subproductos de la operación Rama, con **cantidad 0** (fichas
  2.29.1 los agrega al generar listas; en las 31 listas cargadas se agregaron a mano). Si falta uno, el error dice cuál.
  Cada uno entra a la Ubic. 10 y, al cerrar la orden en kg, pasa a la 17 (3.18.0); el historial de pesaje guarda cada
  uno con su referencia. Etiquetas: la de Tejido sale como siempre y la de Orillas con su reporte propio
  (`action_imprimir_etiqueta_desperdicio_orillas`); la pestaña Rollos muestra los dos y permite reimprimir.
  `desperdicio_rama_total_kg` suma los dos (cancelación, mensaje de cierre).
- Los pesos de órdenes anteriores quedan en Desperdicio Tejido: no hay migración.
- **Rollos finales en la orden en metros.** Los rollos finales siempre se registraron en `mrp.rollo.final` (campo
  `production_m_id`, la orden en metros), pero la pestaña Rollos solo mostraba la lista de la orden en kg (sección 2) y en la
  orden en metros quedaba vacía. Ahora la orden en metros muestra «Rollos finales: Clasificación final en Empaque» con
  lote, baño, calidad de Inspección, de laboratorio y definitiva de Empaque, kg y metros (de Inspección, de Empaque y los
  registrados), defectos, operador, fecha, estado y la etiqueta final.
- Pruebas: 89 a 92 de `test_inspeccion_estacion.py`.

## Tramos y calidades PQ, FE y Segunda (3.22.0, Junta con el cliente, 2026-11-13)
- **Quitar tramo** (3.22.1, ajuste del 2026-11-16: vive **dentro de INSPECCIONAR**, ya no hay botón aparte). La ventana tiene
  dos botones: REGISTRAR E IMPRIMIR ETIQUETA y QUITAR TRAMO. Primero se escanea el rollo de Rama y se **pesa el rollo**; el peso inicial del
  tramo es **el peso de Rama menos el peso neto de ese rollo**. Con QUITAR TRAMO se abre `rollo.tramo.wizard` con ese peso: se pesa
  el tramo, se capturan sus metros y al menos un defecto y ACEPTAR TRAMO regresa a la misma ventana INSPECCIONAR. **El tramo no se
  guarda solo** (3.22.2): queda capturado en la ventana y se crea (`mrp.rollo.tramo`, sin etiqueta) junto con el rollo al pulsar
  REGISTRAR E IMPRIMIR ETIQUETA; si se cancela la ventana no queda ningún tramo.
  Rollo + tramo no pueden pesar más que el rollo de Rama (error; tolerancia de 0.005 kg de la báscula). REGISTRAR imprime solo la
  etiqueta del rollo que quedó sin el tramo.
- **Alerta sin tramo** (3.22.1): al registrar, si el rollo pesa menos que Rama más que el límite de merma (parámetro, 3 %) y no se
  quitó ningún tramo, la ventana avisa y pide confirmar con «Sí, registrar así» (por defecto **No**). Los tramos cuentan en la merma
  de la estación y de la orden. Con el rollo sin pesar, merma, metros teóricos y alertas arrancan en cero (antes mostraban la
  diferencia de rollos previos).
- **Juntar tramos** (botón JUNTAR TRAMOS **fuera de Inspección**, en la operación; solo aparece con tramos pendientes y no se
  confirma hasta que todos los rollos de Rama del baño estén inspeccionados): junta todos los tramos pendientes del baño en un
  rollo nuevo de **FE o Segunda** (`rollo.tramos.juntar.wizard`). Se pesa el rollo armado con la tara de Inspección, se miden
  sus metros (propone la suma de los tramos) y se eligen la calidad y los defectos (propone la unión de los de los tramos). Avisa,
  sin bloquear, si el peso o los metros se apartan de la suma de los tramos más del límite de merma (parámetro, 3 %). El
  rollo es un `mrp.rollo.final` normal (lote `<baño>-F###`, etiqueta preliminar y final, `es_tramos`), sin rollos de Rama propios.
  Entra a su calidad al cerrar el baño y pasa por Empaque como cualquier otro rollo.
- El baño **no cierra** con tramos sin juntar. Lo quitado como tramo no cuenta como merma en la estación ni en el resumen de la
  orden. Anular el rollo de tramos (responsable de Manufactura) deja sus tramos pendientes otra vez; un tramo ya juntado no se borra.
- **Desperdicio ya no es una calidad que se elija:** al capturar un rollo en Inspección y al clasificarlo en Empaque solo hay PQ,
  FE y Segunda, y los metros son obligatorios en las tres. Los rollos que ya traen «Desperdicio» conservan su valor (historial,
  etiquetas, traspaso a la ubicación 17), pero Empaque pide elegir PQ, FE o Segunda para clasificarlos. El pesaje de desperdicio
  de Rama y de Empaque (subproductos DESPERDICIO TEJIDO y SALDO TEJIDO D) no cambia.
- Sin migración. Pruebas 83 a 88 (tramos desde Inspección, validaciones, alerta sin tramo, calidades, anular); las pruebas que capturaban Desperdicio
  desde la pantalla ahora crean el rollo como Segunda y lo dejan como Desperdicio, para seguir cubriendo el historial.

## Los traspasos 10 → calidad los valida Almacén (3.19.2 y 3.19.3, 2026-11-11)

- Las transferencias internas que pasan lo producido de la Ubic. 10 a su calidad (14, 15, 16, 17 o 31) ya **no se validan solas**:
  quedan *Listas* (reservadas en la 10) y **Almacén las valida al recibir**; la orden deja una nota en el chatter. Aplica al
  desperdicio de Rama al cerrar la orden en kg (3.19.2) y a la tela, los saldos y el desperdicio de Empaque al cerrar la orden en
  metros (3.19.3). Hasta que Almacén valida, lo producido sigue en la 10.
- Parámetro de sistema `quimibond_rollos_bitacora.validar_traspasos_calidad`: con `1` se validan solas al cerrar (como en 3.18.0);
  sin el parámetro, las valida Almacén. Pruebas: `test_78` y `test_82` (el resto de las pruebas fija el parámetro en `1`).

## Componentes con lote consumidos al cerrar (3.19.1, 2026-11-11)

- Odoo 19 (build de feb-2026) detiene el cierre de la orden si un componente con seguimiento por lote no está marcado como
  consumido, con «Debe proporcionar el número de lote o serie para los productos y "consumirlos"», aunque ya tenga su lote
  surtido (J00006-002: crudo, engomado, químicos y colorantes). `button_mark_done` marca como consumidos los componentes cuyas
  líneas ya traen lote (`_marcar_componentes_con_lote_consumidos`); uno con una línea sin lote se deja como está y el core
  pide el lote. Se consume lo surtido completo; la diferencia contra los kg netos es merma. Prueba: `test_81`.
- Si la lista de materiales tiene el consumo en «Advertencia» (el valor por defecto de Odoo) y se cierra con una cantidad
  distinta de la planeada, Odoo muestra el aviso de consumo; se acepta con «Confirmar». Para que no salga, la lista A se
  pone en consumo «Flexible» (dato, no código).

## Requisición de Engomado Piso → 2 (3.19.0, 2026-11-11)

- La ruta «Surtido Engomado» queda igual que la de químicos y colorantes: la requisición (REQ-MP) toma del *Químicos-Colorantes
  Piso* y surte a la Ubic. 2 (destino del tipo de operación), y la orden en kg consume el engomado de la Ubic. 2. La ruta pasa
  a llamarse «Surtido Engomado (Piso → Ubic. 2)». Antes salía de la Ubic. 1 y la orden lo consumía del Piso.
- `hooks.configurar_requisicion_surtido` (antes `configurar_requisicion_quimicos`, que queda como alias) procesa las dos rutas;
  `configurar_piso` ya no repunta el engomado por su cuenta. Migración 3.19.0, idempotente. No toca la ruta de tela cruda.
- Consecuencia: el sobrante de engomado ya no se devuelve desde el Piso (queda en la Ubic. 2), igual que los químicos.
- Pruebas: `test_51` (cambia a la nueva configuración) y `test_79`.

## Inventario de la cadena kg → metros: Ubic. 10, traspasos a calidad y requisición de químicos (3.18.0, 2026-11-10)

Desviaciones de la misma prueba (J00002) que tocan inventario. **Aplicar después de 3.17.0.**

- **La orden en metros consume los rollos finales, no los de Rama.** Al cerrar la orden en kg (flujo de Empaque) lo que entra
  a la Ubic. 10 es un lote por rollo final, `<baño>-F001`, `-F002`… (la «F» lo distingue del lote de Rama `<baño>-0001`, que
  es del mismo producto), con los **kg de Inspección** (`kg_neto`); el rollo final guarda ese lote en `lot_kg_id`. La orden
  en metros consume exactamente esos lotes y kg (`_insp_consumo_lotes`). Los baños que ya cerraron antes de 3.18.0 (sus
  rollos finales no tienen `lot_kg_id`) siguen consumiendo los rollos de Rama con sus kg de Rama. Los rollos finales nuevos se
  llaman `J00002-F001`; los ya capturados conservan su nombre.
- **Traspasos 10 → calidad al cerrar la orden en metros.** La tela (PQ, FE, Segunda), los saldos en kg y el desperdicio que
  Empaque pesó entran a la Ubic. 10 y transferencias internas, ya validadas y ligadas a la orden (una por destino: 14, 15, 16,
  17 o 31 en desarrollo), los pasan a su ubicación. Lo mismo en la orden de saldos de un baño sin primera ni FE. Si no se
  puede crear o validar una transferencia no se cierra nada (como el resto del registro). El baño para venta en kg (sin
  orden en metros) no cambia: sus rollos entran directo a 14/15.
- **Desperdicio de Rama 10 → 17.** El subproducto ya no se fuerza a la 17 al pesarlo: entra a la 10 con el terminado y, al
  cerrar la orden en kg, una transferencia lo pasa a la 17. Si el desperdicio ya estaba en la 17 (pesado antes de 3.18.0) no
  se hace nada.
- **Requisición de Tintorería (REQ-TIN) Piso → 2.** En la ruta «Surtido Químicos y Colorantes» la regla de surtido toma del
  *Químicos-Colorantes Piso* y surte a la Ubic. 2 (el destino del tipo de operación; con «destino de la regla» apagado Odoo
  ignora el destino de la regla), y la orden en kg consume de la 2. La ruta pasa a llamarse «(Piso → Ubic. 2)». El engomado
  no cambia: sigue surtiéndose al Piso y consumiéndose de ahí. `_surte_desde_piso` solo cuenta reglas de consumo de la orden
  en kg. Migración 3.18.0 (`hooks.configurar_requisicion_quimicos`), idempotente. Por consecuencia, el sobrante de químicos ya
  no se devuelve desde el Piso: queda en la Ubic. 2 (el engomado sí se sigue devolviendo).

Pruebas: `test_77`, `test_77b`, `test_77c`, `test_78`, `test_79`; `test_01`, `05_06`, `13`, `14`, `15`, `32`, `39` y `54`
cambian al nombre `-F001` y a los kg de Inspección.

## Prueba de Dirección en el equipo local: etiquetas, anular y botones (3.17.0, 2026-11-10)

Desviaciones de la prueba de punta a punta (órdenes J00002), validadas contra la base local:

- **Anular captura** ya no avisa «no encontramos el registro»: el botón lleva `close="1"` y la ventana se cierra sin
  recargar el rollo que acaba de borrarse.
- **Etiqueta del desperdicio de Rama**: sale al pesar (como la de Empaque) con fecha, producto, nombre, lote, cantidad y
  código de barras del lote; botón «Imprimir etiqueta» en la pestaña Rollos (Rama y Empaque) para reimprimir.
- **Lote del desperdicio con la orden**: `<orden>-MM-AAAA` (ej. `J00002-11-2026`), en Rama y en Empaque. Antes solo el mes.
- **CLASIFICAR EN EMPAQUE y PESAR DESPERDICIO** ya no están en la orden en metros: solo en la operación CLASIFICACION del
  resumen de los centros de trabajo, como los botones de la orden en kg.
- **Etiqueta final PQ/FE/Segunda/Desperdicio** con el diseño de «Etiqueta producto terminado PQ y FE»: banda con el código
  (con `..`, `.` o `*` según la calidad), color y ancho, metros y yardas, peso neto y bruto (PQ) o kilos y libras, lote y
  rollo, código de barras `metros-neto-lote-rollo`, en las defectivas un segundo con el rollo y las siglas, fecha de
  fabricación y siglas del operador. Sin título de empresa ni clave del producto (Dirección: ya no lleva clave).

## Desperdicio sin metros sin alerta de metros (3.16.1, prueba piloto en main, 2026-11-09)

Un rollo final de Desperdicio puede ir sin metros (3.6.2), pero la estación de Inspección le marcaba la «Alerta de metros»
al guardarlo, porque comparaba 0 m contra los metros teóricos de la ficha (en la prueba del 9 de noviembre, el
J00005-001-0006: 0 m contra 61.41). Ahora la alerta se calcula solo cuando se capturaron metros, igual que el aviso de la
pantalla. Prueba: `test_48_desperdicio_sin_metros`.

## Segunda en metros y etiqueta del desperdicio (3.15.0, José, 2026-11-08)

Alinea el módulo con el diseño técnico (§2, §8 paso 13 y §16), que la decisión D5 del spec del 3-nov había cambiado a kg:

- **Segunda es la tela en metros.** Al registrar la orden en metros, PQ, FE y Segunda entran como el mismo producto en metros, cada rollo con su lote, a 14, 15 y 16. Solo el **Desperdicio** sigue siendo subproducto en kg (SALDO TEJIDO D, ubicación 17). Un baño sin primera ni FE pero con Segunda ya no cancela la orden en metros: la cierra con la Segunda. La Segunda entra con el costo normal del producto (ya no a costo cero); el desperdicio sigue a costo cero.
- **Baño para venta en kg** (sin orden en metros): no cambia; la Segunda sigue saliendo como saldo en kg, porque no hay producto en metros donde registrarla.
- **Etiqueta del desperdicio de Empaque:** al pesar el desperdicio sale una etiqueta (ZPL, 68 x 38 mm, el tamaño de la preliminar) con fecha, producto, nombre, número de lote (el del mes), cantidad con su unidad y el código de barras del lote.
- Sin migración de datos: lo ya registrado no cambia.

## Retiro del esquema anterior y de su interruptor (3.16.0, A3.5, José, 2026-11-08)

La Clasificación final en Empaque (3.11.0 a 3.15.0) queda **siempre activa**, como el diseño técnico (§8 paso 13, §16):

- Se quita el parámetro `quimibond_rollos_bitacora.clasificacion_empaque` (la migración lo borra). Al cerrar la orden en kg, sus rollos pasan siempre a la orden en metros y esta los registra al cerrarse; el baño para venta en kg (sin orden en metros) no cambia.
- Se retira el asistente anterior `rollo.clasificacion.wizard` (y su acceso), el campo `production_b_id` de la bitácora, `rollo_final_ids` de la orden y el cierre de la orden en metros que dependía de ellos. El botón CLASIFICAR de la operación abre la estación de Empaque.
- La etiqueta final de la bitácora (`action_report_etiqueta_final`, botón «Reimprimir etiqueta final») se retira: solo la llenaba el asistente anterior. La información definitiva de cada rollo y su etiqueta final viven en el **rollo final** (`mrp.rollo.final`, reporte `action_report_etiqueta_rollo_final`).
- Los demás campos «finales» de la bitácora (pestaña Clasificación final) se quedan sin cambio. La migración borra las columnas huérfanas `production_b_id` y `zpl_etiqueta_final`.

## Clasificación final (3.0) — histórico, retirado en 3.16.0
- Botón **CLASIFICAR** en la lista de operaciones de la MO en metros (operación en centro EMPAQUE).
- Se escanea el lote-serie del rollo de A (debe estar inspeccionado, tener existencia en el origen del consumo
  —Ubic. 10— y no haber sido clasificado). Segundo pesaje con la tara de «Clasificación final» (kg finales =
  referencia), metros finales (los de Inspección; si se cambian pide motivo), clasificación definitiva y defectos.
- Al registrar: lote de B con el mismo nombre del de A y cantidad = metros finales; consumo del **kg real** del lote
  de A (la demanda de la lista de materiales es teórica); alertas 1 y 2 en la bitácora (se avisan antes de guardar).
- Etiqueta final ZPL: **PQ** (neto/bruto del segundo pesaje, 1 código de barras `Metros;Peso Neto;OF;No. Rollo`) o
  **PNC** FE/Segunda/Desp (kilos y libras, siglas de defectos, sufijo `..` / `.` / `*` en el código, 2.º código
  `No. Rollo + siglas`). Tamaño provisional 812x1218; parámetros `quimibond_rollos_bitacora.etiqueta_final_ancho/alto`.
- Color: decodificado de las posiciones 10-11 del código (DAT P-D02-01); ancho: ficha de acabado (`ancho_acabado`) o,
  si no hay, posiciones 12-14 del código. La clave corta del producto ya no se usa.
- Campo **Siglas** en el empleado: Manufactura → Configuración → Siglas de operadores (botón «Cargar siglas
  iniciales», archivo MAQUINA Y OPERADOR INSPECCION). Se imprimen las del operador que inspeccionó el rollo.
- Cierre de la MO en metros: cantidad = suma de rollos, consumo de A = kg reales por lote (se iguala la demanda).

## Inspección como estación única (3.1.0, Dirección General 2026-11-03)

Diseño: `docs/superpowers/specs/2026-11-03-inspeccion-clasificacion-rollos-design.md`. Se agrega a lo de arriba; Rama,
pesaje, taras, bitácora, defectos y el bloqueo de cierre se quedan igual.

- **INSPECCIONAR** (operación de Inspección de la orden en kg, en cuanto el rollo sale de rama) abre la estación
  `rollo.inspeccion.estacion.wizard`: se escanea el rollo de Rama (o varios **del mismo baño** para juntarlos), se pesa
  el rollo final con la tara de Inspección (la de «Clasificación final» en la tabla de taras; báscula IoT o manual con
  motivo), se capturan metros, empalmes, calidad y defectos y se imprime la **etiqueta final** (PQ o PNC).
- **Dividir un rollo en varios (3.16.2, antes «pedazos»):** un registro por rollo con «Último rollo de esta tela»
  apagado; el último (con él encendido) cierra el rollo de Rama, que queda inspeccionado. La pedacería defectuosa que
  se retira no se captura como rollo: queda como merma y se pesa después como desperdicio de la orden. Quitar el
  defecto y dejar el rollo como PQ, o quitarlo y unirlo con otro rollo, son una sola captura (en la unión se escanean
  los dos códigos). Un rollo de Rama que ya se dividió no se junta con otros en la misma captura.
- **Rollo final** (`mrp.rollo.final`, Manufactura → Reportes → Rollos finales): lote `M<orden en metros>-NNNN`, kg,
  metros, calidad, rollos de Rama de los que sale. Merma del grupo (kg de Rama − kg de los rollos finales) con alerta
  por porcentaje antes de guardar (parámetro `quimibond_rollos_bitacora.alerta_merma_inspeccion_pct`, 3 %).
- **Sin inventario hasta cerrar el baño:** el supervisor cierra la orden en kg con «Marcar como hecho» (no cierra con
  rollos sin inspeccionar) y en la misma operación se registra la orden en metros que la orden en kg abastece:
  consume cada rollo de Rama completo y produce cada rollo final con su lote: **PQ** la tela en metros a 14, **FE** la
  tela a 15, **Segunda** `SALDO DE TELA TEJIDO` en kg a 16 y **Desperdicio** `SALDO TEJIDO D` en kg a 17 (ubicaciones
  en los parámetros `quimibond_rollos_bitacora.ubicacion_pq/_fe/_segunda/_desperdicio`; saldos en los de fichas). Si
  algo falla no se cierra nada. Filtro y menú «Baños inspeccionados sin cerrar».
- Sale el botón **CLASIFICAR** de Empaque (la lista en metros ya no lleva operación, fichas 2.25.0). El asistente de
  Clasificación final y la etiqueta preliminar quedan en el código sin uso.
- **Baño para venta en kg (3.2.0):** si la orden en kg no abastece una orden en metros (el cliente compra el «I…» en
  kg, o es inventario en kg), Inspección funciona igual y los lotes son `K<orden en kg>-NNNN`. Al cerrar, la orden en
  kg produce los rollos finales con su peso real (no los de Rama): PQ a 14 y FE a 15 como el acabado en kg, y la
  Segunda y el Desperdicio como saldos en kg a 16 y 17. Cada rollo guarda también sus metros.
- **Baño sin primera ni FE (3.2.0):** la orden en metros se cancela, la orden en kg cierra como siempre y una orden de
  saldos (tipo Fabricación Tela en m) consume los rollos de Rama completos y saca cada rollo final como saldo en kg.
  Odoo no cierra una orden con cero de su producto, por eso va aparte.
- Si la lista no trae el subproducto del saldo, se agrega a la orden al cerrar.
- Pruebas: `tests/test_inspeccion_estacion.py` (casos 1 a 11 del diseño, baño en kg y baño solo de saldos).

## Revisión del flujo (3.3.0, 2026-11-05)

Revisión de punta a punta del flujo (código, configuración de producción y pruebas de qbtesting). Arreglos:

- **Varios baños para una orden en metros.** La programación de tintorería divide la orden en kg en baños (v5.4 §17.3)
  y todos abastecen la misma orden en metros. Antes el primer baño la cerraba y el segundo ya no podía cerrar. Ahora
  cada baño registra sus metros y la orden en metros deja **pendiente** nativo (`TL/OP-M/…-002`) con lo planeado de los
  baños que siguen (kg de esos baños ÷ kg por metro de la lista); el último baño la cierra con sus metros reales. Los
  lotes siguen un solo consecutivo por orden (`M<orden>-NNNN`, sin el sufijo del pendiente).
- **Cierre por estado:** el registro de la orden en metros se decide por el estado de la orden en kg después del cierre
  nativo. Antes, si el cierre venía del piso de producción (devuelve una acción), la orden en kg quedaba hecha y la de
  metros sin registrar.
- **Baño sin primera ni FE:** ya no cancela la orden en metros mientras otro baño la abastezca; se cancela solo si es
  el último.
- **Lote reutilizable:** si Odoo pide confirmar algo al cerrar y el cierre se repite, los lotes ya creados (sin
  movimientos) se reutilizan en vez de dar «Ya existe el lote».
- **Anular captura** (botón en el rollo final, responsable de Manufactura): borra un rollo final sin registrar y deja
  pendientes sus rollos de Rama para volver a inspeccionarlos. Un rollo registrado no se anula ni se borra.
- **Alerta 2 de José (v5.4 §9.1):** en la estación, metros contra kg netos × rendimiento de tela acabada de la ficha;
  avisa si se aparta más del parámetro de Ajustes «Alerta 2» (3 %). Se guarda en el rollo final (`metros_teoricos`,
  `alerta_metros`). Un 585 capturado como 58.5 ya no pasa sin aviso.
- **Motivo de la captura manual** obligatorio también en PESAR ROLLO (Rama) y PESAR DESPERDICIO (v5.4 §8.8 y §13).
- **Dos revisadoras a la vez:** la estación bloquea los rollos de Rama y la orden mientras registra (no se duplica un
  rollo ni el consecutivo); el rollo escaneado se busca primero en este baño.
- **Aviso al cerrar el baño:** en el chatter, kg pesados en Rama contra kg planeados. Con el parámetro
  `quimibond_rollos_bitacora.cierre_minimo_pct` capturado (vacío por defecto) no cierra un baño abajo de ese
  porcentaje: en la prueba de qbtesting se cerró un baño con 2 de ~7 rollos y el 73 % del crudo quedó como merma.
- La prueba 11 (falla el registro, no cierra nada) usaba `assertRaisesRegex`, que no revierte; ya usa `assertRaises`
  con savepoint, como la transacción de la pantalla. El cierre sí es atómico.
- Pruebas 15 a 20 en `tests/test_inspeccion_estacion.py`. Corridas en local con Odoo 19 Community y un `iot` mínimo
  de prueba: 42 de 42 pasan.

## Prueba de punta a punta en main (3.3.1, 2026-11-05)

Corrida con las cuatro telas piloto en el ambiente de main (un baño, crudo en el 5, dos baños por capacidad del jet,
corte y unión, anular, motivo manual, saldos, venta en kg, alertas, costeo, programación y dosificación). Dos errores
de código, arreglados con su prueba:

- **El último baño no cerraba si uno anterior tuvo Segunda o Desperdicio** y él no: la división nativa copiaba al
  pendiente la línea sin lote del saldo y el cierre pedía lote. Ahora los saldos pendientes van en cero con sus líneas
  (`_insp_limpiar_saldos`), en el pendiente y en el baño que no trae esa calidad (prueba 23).
- **La orden de saldos creaba una orden en kg que nadie pidió**: su consumo tomaba la regla bajo pedido de la ruta del
  producto en kg. Ahora se confirma con el contexto `qb_insp_sin_abastecer` y su consumo sale de existencias
  (`stock.move._adjust_procure_method`, prueba 24).

Decisiones de Dirección del mismo día:

- **Los saldos entran a costo cero** (se venden a 1–2 $/kg según las facturas del último año). En la orden en metros y
  en la venta en kg ya era así (subproductos con `cost_share` 0). En la orden de saldos de un baño sin primera ni FE,
  Segunda y Desperdicio entran a cero (`_cal_price` con el contexto `qb_insp_saldos_sin_costo`) y el costo del baño
  se queda en la cuenta de la ubicación de producción como merma del periodo, no como inventario de saldo (en la
  prueba entraba a 131.79 $/kg). El módulo depende ahora de `mrp_account` (prueba 25).
- **Segunda y FE piden al menos un defecto** en la estación de Inspección: sin defecto no queda la causa de la baja de
  calidad (prueba 26).

Pruebas de integración con `quimibond_tintoreria_programacion` (21 y 22, se saltan si no está instalado): la
programación divide la orden en kg en baños con la división nativa y cada baño cierra su parte de la orden en metros.

## Consumo de crudo al cerrar (3.3.2, 2026-11-05)

La revalidación en main mostró que, con el consumo flexible, un baño cerraba aunque no hubiera crudo en existencia (19 y
0 kg consumidos) y el kg de la tela salía casi gratis. Ahora la orden en kg con rollos de Rama **no cierra si el crudo
consumido es menor que los kg que pesó Rama** (la tela teñida no puede pesar más que el crudo que entró). El crudo es el
componente en peso con más kg planeados. Con el parámetro `quimibond_rollos_bitacora.crudo_minimo_pct` capturado,
además pide ese porcentaje del crudo planeado; vacío, no aplica (prueba 27).

## Orden en metros cancelada y dos crudos (3.14.1, revisión de código, 2026-11-08)

- **Orden en metros cancelada después de inspeccionar** (pedido cancelado, o cerrada por fuera): el baño ya no se queda
  sin poder cerrar («no hay orden en metros abierta»). Al cerrar, se crea otra orden en metros de la misma tela y lista
  de materiales, sin abastecer, y el baño se registra en ella como siempre: la tela queda en metros. Nota en el baño y en
  la orden nueva. Prueba 72.
- **Dos crudos en un baño:** todos los componentes de una categoría de tejido cuentan como crudo para validar el cierre
  (antes solo el de más kg, y el otro se trataba como químico y se le borraban las reservas sin lote). Prueba 73. Con
  dosificación 1.4.2, la carga del jet también suma los dos.

## Solo el acabado abastece la orden en metros (3.6.4, ronda 13 en main, 2026-11-06)

Las órdenes que abastecen una orden en metros (`_ordenes_previas`) se cuentan solo por los movimientos del acabado en kg
que no están cancelados. El desperdicio de Rama de cada baño (subproducto en cero) también queda ligado al consumo y hacía
creer que otro baño seguía abasteciendo: el cierre dejaba un pendiente que nadie iba a cubrir. Las pruebas de
programación ahora llevan ese subproducto.

## Un baño = una orden en metros (3.6.3, con programación 1.8.0, 2026-11-06)

Con la programación de Tintorería 1.8.0, cada baño tiene su propia orden en metros desde que se programa, así que al
cerrar no hay otros baños que la abastezcan: se registra completa con los metros reales del baño. Las pruebas 21 y 22
cambian a ese caso (cada baño cierra su orden; el baño sin primera ni FE cancela solo la suya). El cierre con varios
baños para una orden en metros (3.3.0) se conserva para las órdenes que no se dividen (pruebas 15, 16 y 23).

## Último baño sin orden fantasma y Desperdicio sin metros (3.6.2, rondas 11 y 12 en main, 2026-11-06)

- **Orden en kg fantasma.** Al cerrar el último baño de una orden en metros, el cierre iguala la demanda del acabado en kg
  a lo que pesó Rama. Cuando ese baño pesaba más que la parte que Odoo le había dejado al pendiente (Odoo reparte la
  demanda entre el cierre y el pendiente por metros, no por kg), Odoo abastecía la diferencia con una orden en kg nueva
  que nadie pidió (ronda 12: TL/OP-KG/00066, 20.6 kg, con crudo reservado). El ajuste de la demanda ya no abastece
  (`no_procurement`); los baños que la cubren ya existen (prueba 47).
- **Desperdicio sin metros.** El Desperdicio sale en kg («con I es kg, sin I es metros») y puede ser pedacería u orillas
  sin metros: Inspección ya no los pide en Desperdicio. Primera, FE y Segunda siguen pidiéndolos (prueba 48).
- Formación de baños valida que lo escaneado sea igual a la demanda (`mrp_caja_surtido`, Consolti). No se cambia: en
  producción la demanda del baño formado es lo producido por su orden de Tejido, así que con sus 12 rollos cuadra exacto;
  es el control de que entren todos. Solo falla si el baño formado se crea a mano.

## Baño sin rollos pesados (3.6.1, prueba de Dirección en main, 2026-11-06)

En la prueba de Dirección se dio «Hecho» a las 5 operaciones de un baño sin pesar ningún rollo y Odoo lo dejó pasar: las
revisiones de rollos e Inspección solo corren cuando ya hay rollos, así que la orden habría cerrado con los kg planeados,
sin pesaje ni clasificación. Ahora, en una orden del tipo «Fabricación Tela en kg» (código de secuencia `OP-KG`) con
operación de Rama, **Rama no termina y la orden no cierra sin al menos un rollo pesado en Rama**. Si el baño no llegó a
Rama (se echó a perder antes), la orden se cancela: sin rollos la cancela cualquiera (3.5.2). Las órdenes de otros tipos
con Rama (flujo viejo en metros, pruebas de costeo) no cambian.

## Metros del cuentametros en Rama (3.6.0, Dirección, 2026-11-06)

- La Rama tiene un cuentametros al final y hoy todo se registra en metros: para no perder ese dato, «PESAR ROLLO» pide
  los **metros del cuentametros** junto con el peso. Son obligatorios; si no se pudieron leer, el rollo se registra con
  el motivo («Motivo sin metros»), igual que la captura manual del peso.
- Quedan en el rollo de Rama (`metros_rama`, `motivo_sin_metros_rama`), con su rendimiento en Rama
  (`rendimiento_rama` = metros entre kg netos), en la etiqueta preliminar de Rama («M:» debajo de los kg), en la
  lista de rollos de Rama de la pestaña Rollos y en el resumen del baño (`rollos_rama_metros`).
- No cambian el inventario ni el cierre: la orden sigue en kg; los metros son el dato de proceso de la Rama.
- Prueba: `test_45_metros_de_rama_obligatorios_con_motivo`.

## Operador inexistente en Rama (3.5.3, ronda 7 de pruebas, 2026-11-05)

Rama y el desperdicio de Rama registraban el rollo con «EMPLEADO NO ENCONTRADO» cuando el número tecleado no existía;
Inspección ya lo rechazaba. Ahora las tres estaciones usan la misma regla (`hr.employee._qb_operador_requerido`): si el
número no corresponde a nadie, no se registra y el mensaje pide la referencia completa si es de otra nómina.

## Cancelar una orden en kg (3.5.2, ronda 5 de pruebas, 2026-11-05)

Una orden en kg con rollos o desperdicio pesados en Rama **no se cancela**: la tela ya existe, cancelar la saca del
inventario y deja la bitácora pendiente, y regresar a medio baño descuadra el inventario (plan de regreso). Se termina
el baño; lo que no sirva sale como Segunda o Desperdicio. Solo un administrador de Fabricación la cancela (rollos
pesados en la orden equivocada), y queda una nota con los lotes y los kg. Si el baño abastecía una orden en metros,
esa orden recibe la nota de que se quedó sin abasto. Los rollos de una orden cancelada ya no salen en «Pendientes de
inspección». En la programación de tintorería (1.6.2), cancelar sus órdenes lo anota y, sin órdenes vivas, la
programación pasa a «Cancelada».

## Operador por referencia de nómina (3.5.1, Dirección 2026-11-05)

El número de trabajador se repite entre nóminas (85 es Lorena Santiago, S, y Franco Huerta, Q; 34 es un operador de
Abridora y el director de Operaciones). La «Referencia de empleado» con prefijo es única. En Rama, desperdicio,
Inspección y Clasificación el operador teclea **solo su número**, como en Tejido, y Odoo lo busca como **S-<número>**
(toda la planta es nómina semanal); alguien de otra nómina teclea su referencia completa (Q-7, C-26, también «q7»).
Sin referencia, cae al número de trabajador solo si un único empleado activo lo tiene. La búsqueda va con sudo: un
operador sin permisos de RH busca en `hr.employee.public`, que no tiene esos campos (lo detectó la prueba 28).
Tejido (`pesaje_rollos_tejido`, de José) sigue con su búsqueda por número y puesto.

**Crudo por categoría (3.5.1, Ingeniería 2026-11-05).** Para validar el consumo de crudo al cerrar, el crudo es el componente
en kg de una categoría de tejido («Producto en Proceso / Tejido Circular»), si lo hay; si no, el de más kg como antes.
En IWJ032Q22JNT155 y JNT160 el LAVADO001 (detergente que se aplica en la abridora, «Aux. acabado») va a 2.2 kg por kg y
se tomaba como crudo: la orden no podía cerrar. Ahora cuenta como componente (si falta, avisa y no detiene).

## Número de baño y lotes (3.5.0, Dirección 2026-11-05)

El folio de la tarjeta viajera (serie del 21 mil, impresa por bloques; el «21244» de «21244I1» y «21244 J1») daba
nombre a los lotes de tintorería y acabado, tecleado a mano. La tarjeta se deja de usar con los centros de trabajo, así
que **Odoo asigna el número de baño**:

- **`numero_bano`** en la orden en kg (3.7.0): el nombre de la orden sin el prefijo del tipo de operación
  (`TL/OP-KG/J00001` → `J00001`; en un baño dividido por la programación, `J00001-001`). La «J» y el consecutivo
  (5 cifras, **desde 00001**) vienen de la secuencia de cada tipo de operación (OP-KG y OP-M), que el módulo deja con
  prefijo `…/J` al instalar o actualizar (`hooks.py`; idempotente, no reinicia si ya termina en «J»). Antes (3.5.0)
  era una secuencia aparte. Único, no se copia al duplicar. Si otra orden vieja ya tiene ese número, se usa el nombre
  completo con guiones.
- **Cuándo se asigna:** cuando el baño ya es definitivo, porque la programación de tintorería divide la orden después
  de confirmarla. Al empezar la primera operación de una orden con Rama (Tintorería lo usa al cargar el jet), al abrir
  el pesaje de Rama o la estación de Inspección, o con «Asignar número» en la pestaña Rollos. Un baño cancelado deja
  su número sin usar.
- **Lotes (3.7.0):** Rama e Inspección `<baño>-0001` (p. ej. `J00001-0001`; en un baño dividido `J00001-001-0001`). Son
  de productos distintos (el «I…» y el B), como pide el diseño; el de Inspección es el que queda en inventario y llega al cliente (antes `<orden>-NNNN`, `M<orden en metros>-NNNN` y `K<orden en kg>-NNNN`). Sin I ni
  número de rama: la tintorería, la rama y la inspección son la misma orden, el jet queda en la programación y la rama
  en la bitácora del rollo.
- **Cada baño su serie:** los rollos finales numeran por baño desde 0001, aunque varios baños abastezcan una orden en
  metros (antes compartían el consecutivo de la orden en metros).
- **Ubicación «Químicos-Colorantes Piso» (3.8.0):** `Toluca/Stock/Químicos-Colorantes Piso`. El engomado, los químicos y
  los colorantes se surten (requisición automática, como antes) al Piso de Tintorería y la orden en kg los consume de
  ahí; el crudo sigue en la Ubic. 2. La migración (`hooks.configurar_piso`, idempotente) crea la ubicación si no existe,
  guarda su id en el parámetro `quimibond_rollos_bitacora.ubicacion_piso` y en las rutas «Surtido Engomado» y «Surtido
  Químicos y Colorantes» pone el Piso de destino en la regla que surte y de origen en la de consumo (tipo OP-KG). Un
  producto consume del Piso si tiene —por producto (engomado) o por categoría (químicos y colorantes)— una ruta con una
  regla que sale del Piso. Solo cuentan los componentes que la lista de materiales pone al crear la orden. Si la base no
  tiene `Toluca/Stock`, no hace nada. Las órdenes que ya existen conservan sus movimientos.
- **Sobrante del Piso (3.9.0):** al cerrar la orden en kg, lo que se surtió al Piso para un componente y no se consumió
  (surtido menos consumido, por lote, sin pasar de lo que hay en el Piso) regresa a la ubicación exacta de donde salió con
  una transferencia interna que queda en el chatter de la orden. Se apoya en los movimientos de la requisición ligados al
  consumo; si un componente no tiene requisición ligada no se devuelve nada. Si la devolución falla, el cierre no se
  deshace: queda una nota para hacerla a mano. Para lo que ya no sirve, el botón de scrap nativo.
- **Clasificación final en Empaque (3.10.0, A3.1):** el rollo final guarda, además de la calidad preliminar de Inspección, la
  definitiva de Empaque (`clasificacion_final`), su peso (`kg_neto_final`, manda sobre el de Inspección si existe), sus metros
  y defectos, el operador y la fecha, y el estado pasa por «Clasificado en Empaque» antes de «Registrado». Los campos «de
  registro» (`clasificacion_registro`, `kg_registro`, `metros_registro`) valen lo de Empaque si ya clasificó y, si no, lo de
  Inspección; con ellos registrará la orden en metros (A3.2). Esta versión solo agrega campos y vistas.
- **Registro en la orden en metros (3.11.0, A3.2):** parámetro `quimibond_rollos_bitacora.clasificacion_empaque`. En «1», al
  cerrar la orden en kg los rollos finales pasan a la orden en metros (nota en las dos) sin tocar inventario, y la orden en
  metros los registra al cerrarse (PQ y FE a 14 y 15 en metros, Segunda y Desperdicio a 16 y 17 en kg) con la calidad, el
  peso y los metros de registro. Si ningún rollo queda en primera ni FE, se cancela la orden en metros y los saldos salen en
  una orden aparte (como en 3.2.0). Exige un baño por orden en metros y el baño cerrado. Sin el parámetro (por defecto), el
  cierre de la orden en kg registra y cierra la orden en metros como siempre; el baño para venta en kg no cambia. La estación
  de Empaque que llena los campos definitivos viene en A3.3.
- **Estación de Clasificación final en Empaque (3.12.0, A3.3):** con el parámetro en «1», la orden en metros con rollos por
  clasificar muestra el botón **CLASIFICAR EN EMPAQUE** (y la operación CLASIFICAR de la orden lo abre). El operador teclea
  su número, escanea el lote de la etiqueta preliminar y confirma o cambia la calidad (con defectos en Segunda y FE) y los
  metros; un cambio pide motivo. El peso es opcional: si Empaque pesa, usa la misma tara que Inspección (operación
  «Clasificación final») y ese peso manda; si no, el de Inspección. Al confirmar el rollo queda «Clasificado en Empaque»
  (`clasificacion_final`, `metros_final`, `kg_neto_final`, operador, centro y fecha) y **sale siempre la etiqueta final**
  con lo definitivo (Inspección imprime la preliminar). La orden en metros **no cierra con rollos sin clasificar**. Todo
  esto solo con el parámetro encendido; el desperdicio de la orden en metros (se pesa en Empaque) viene en A3.3b y la
  operación CLASIFICACION en las listas de materiales en A3.4 (fichas 2.28.0 y rollos 3.14.0). La etiqueta final conserva «Operador inspección» (sin
  decisión de Dirección sobre las siglas del operador de Empaque).
- **Desperdicio de la orden en metros (3.13.0, A3.3b):** el botón **PESAR DESPERDICIO** de la orden en metros (mismo
  momento que CLASIFICAR EN EMPAQUE) pesa neto, sin tara, el SALDO TEJIDO D de Empaque (diseño §16). Queda en campos propios
  de la orden (`desperdicio_empaque_*`, no los de Rama) y se puede volver a pesar mientras la orden siga abierta (el último
  peso sustituye al anterior y queda nota). Al cerrar la orden, **se suma** al saldo Desperdicio de los rollos que
  Inspección clasificó como tal (mismo producto y movimiento, ubicación 17), con un lote del mes como el desperdicio de
  Rama; si Inspección no clasificó ninguno, sale solo ese peso. Si el baño es de puros saldos (la orden en metros se
  cancela), el desperdicio sale en la orden de saldos. No exige que la lista en metros traiga el subproducto: si falta, se
  agrega al cerrar.
- **Operación CLASIFICACION en la orden en metros (3.14.0, A3.4b):** cuando la lista en metros trae la operación
  CLASIFICACION en el centro EMPAQUE (`quimibond_ficha_tecnica_tela` 2.28.0), la operación de la orden en metros muestra
  **CLASIFICAR** y **PESAR DESPERDICIO** (las mismas estaciones del botón de la orden) mientras la orden tiene rollos que
  le pasó un baño. La operación **no termina con rollos por clasificar**; al cerrar la orden en metros termina con ella y
  registra la tela. Sin el interruptor encendido nada cambia.
- La etiqueta final imprime el número de baño como «Lote de producción» y en el código de barras
  (metros;kg;baño;rollo). La orden se busca por número de baño.

## Empaque ya no pesa desperdicio (3.29.0, junta del piloto 26-nov-2026)

- Se retiraron el botón **PESAR DESPERDICIO** de la operación CLASIFICACION y su ventana (`rollo.empaque.desperdicio.wizard`).
  El desperdicio ya sale de Rama (tejido y orillas) y de Inspección (Juntar Tramos). Lo que ya se hubiera pesado en Empaque en
  una orden anterior se conserva (`desperdicio_empaque_kg`) y se sigue sumando al cerrar.
- `quimibond_ficha_tecnica_tela` 2.30.0: la lista en metros que genera la ficha lleva solo el subproducto de Segunda
  (`SALDO DE TELA TEJIDO`), sin `SALDO TEJIDO D`. Las listas ya existentes no se tocan: quitarles el subproducto a mano.

## Juntar Tramos en varios rollos (3.28.0, junta del piloto 26-nov-2026)

- Los tramos de un baño no se juntan por fuerza en un solo rollo: en **JUNTAR TRAMOS** se eligen los tramos de ESTE rollo
  (por defecto vienen todos los pendientes; se quitan los que van en otro), se captura su calidad (**FE, Segunda o
  Desperdicio**), peso, metros y defectos, y se registra con su número de rollo y etiqueta. Al terminar, el botón se vuelve
  a pulsar para los tramos que quedan. Ejemplo: 5 tramos → 3 en un rollo FE, 1 Segunda, 1 Desperdicio.
- **Tara opcional:** la casilla «Lleva tara» (activa por defecto) se desmarca para rollos sin tubo ni empaque; entonces el
  neto es el bruto y no se exige tara capturada.
- **Desperdicio** se registra con el artículo `DESPERDICIO TEJIDO` (parámetro `quimibond_rollos_bitacora.producto_desperdicio`;
  si no existe, el saldo de las fichas), en kg y puede ir sin metros; pide defectos como FE y Segunda. En la orden en kg
  comparte movimiento con el desperdicio pesado en Rama (se conservan sus líneas).

## Desperdicio Orillas en varias bolsas (3.27.0, junta del piloto 26-nov-2026)

- «Pesar desperdicio (Rama)» → Desperdicio Orillas se puede pesar **varias veces por baño**: cada bolsa es un registro
  `mrp.desperdicio.bolsa` (B01, B02…) con su peso, operador, captura manual, su **lote propio** (`<baño>-<mm-aaaa>-B01`) y
  su etiqueta con código de barras. Al confirmar sale la etiqueta de esa bolsa; las reimpresiones están en la pestaña Rollos
  de la orden (botón por bolsa). El Desperdicio Tejido sigue pesándose una sola vez.
- `desperdicio_orillas_kg` de la orden es la suma de las bolsas; el movimiento del subproducto lleva una línea por bolsa y
  todas pasan a la 17 al cerrar. La migración 3.27.0 convierte el desperdicio de orillas ya pesado en la bolsa B01.

## Empleados por botón (3.26.0, junta del piloto 26-nov-2026)

- Manufactura → Configuración → **Empleados por botón**: Rama (registro y etiquetado de rollos), desperdicios de Rama,
  Inspección (registro y etiquetado), Juntar Tramos y Clasificación (clasificar y etiquetar). Calidad → Laboratorio tela
  acabada → **Empleados por botón**: Registro Rama, Revisión tela acabada y Liberar para Empaque.
- Modelo `mrp.rollo.acceso` (un registro por botón, datos `noupdate`). **Lista vacía = sin restricción** (como antes); con
  lista, solo esos empleados: el asistente busca el número como siempre (`hr.employee._qb_operador_requerido(numero, clave)`)
  y rechaza a quien no esté.
- Registro Rama y Revisión tela acabada (`quimibond_hojas_calidad` 3.1.0) piden número de empleado solo cuando su botón tiene lista.
- Quitar tramo se valida con el botón de Inspección; el legado `rollo.inspeccion.wizard` también.

## Etiquetas de 10 x 7.6 cm (3.25.0, junta del piloto 26-nov-2026)

- **Todas las etiquetas** (Rama, preliminar de Inspección, desperdicios y finales PQ, FE, Segunda y Desperdicio) miden
  10 x 7.6 cm = 800 x 608 puntos a 203 dpi. Parámetros únicos `quimibond_rollos_bitacora.etiqueta_ancho/alto`
  (Ajustes → Tamaño de las etiquetas); la migración 3.25.0 borra los seis parámetros anteriores por tipo.
- **Impresión:** el ZPL sale sin acentos ni caracteres fuera de ASCII (`ARTICULO`, no `ARTÍCULO`) y todas empiezan con
  `^XA^PW..^LL..^CI28^LH0,0`. Las de desperdicio, que no llevaban acentos, sí imprimían; las de Rama e Inspección no.
  Si siguen sin salir, revisar en la IoT Box la impresora asignada a cada reporte de etiqueta.
- **Final:** banda con el código del producto, metros y yardas, peso neto y bruto (PQ) o kilos y libras (FE, Segunda,
  Desperdicio), lote, rollo, **un solo** código de barras, fecha de fabricación y siglas. Ya no lleva color, ancho
  ni el segundo código con siglas de defectos; **conserva** al pie «Nuestras entretelas nunca van solas» y «Hecho en México».

## Etiquetas preliminares de 68 x 38 mm (3.4.0, Dirección 2026-11-05)

Hay dos etiquetas preliminares, una de Rama y otra de Inspección, de **68 mm de ancho x 38 mm de alto**
(544 x 304 puntos a 203 dpi). La **final** sigue en 76 x 102 mm (3.3.7) y es la que lleva código, color, ancho,
metros, yardas, kilos y libras. Acomodo común en `mrp.rollo.bitacora._zpl_preliminar_acomodo` (escala si se cambia el
tamaño en Ajustes).

| Etiqueta | Lleva |
|---|---|
| Preliminar de Rama | Artículo, orden de trabajo, fecha y hora, centro de trabajo (la Rama), **kg** netos y el código de barras del lote con su texto (el lote ya lleva el número de rollo) |
| Preliminar de Inspección | Artículo, orden de trabajo, fecha y hora, centro de trabajo (la revisadora), **kg** y **metros** del rollo final, la **calidad** (PQ, FE, 2DA, DESP) en un recuadro y el código de barras del lote `M…`/`K…` |

- **Qué sale al confirmar en la revisadora:** la preliminar (por defecto). En Ajustes («Etiqueta al confirmar en la
  revisadora», retirado en 3.34.4) se cambiaba a la final; hoy solo sale la de Inspección en OP-KG. La final se imprime
  con su botón en el rollo final, con los íconos de cada renglón en la pestaña Rollos de la orden, o desde Imprimir
  en la lista de rollos finales (varios a la vez). Las dos se guardan al confirmar.
- La preliminar de Rama se reimprime con el ícono de su renglón en la pestaña Rollos.
- Los tamaños por defecto pasan a 544 x 304 en Rama y en la preliminar de Inspección; ninguna base tenía guardado otro
  valor (verificado en main), así que no hay migración.

## Captura manual sin báscula (3.3.9, Dirección 2026-11-05)

En planta el peso se captura a mano, en Tejido, Rama e Inspección. Mientras no haya báscula IoT registrada
(`iot.device` de tipo báscula), PESAR ROLLO, PESAR DESPERDICIO e INSPECCIONAR abren en captura manual con el motivo
«Sin báscula IoT» ya escrito, así que no se pide nada extra en cada rollo y queda el rastro. Con una báscula registrada
vuelven a abrir en automático, y capturar a mano pide motivo, como antes. No toca `iot_scale_common` ni Tejido.

## Historial de Pesaje y pestaña Rollos (3.3.8, Dirección 2026-11-05)

- **Historial de Pesaje:** cada pesada de Rama (rollo y desperdicio) y de Inspección (rollo final) deja una copia en la
  pestaña «Historial de Pesaje» de la orden (`mrp.weighing.log`, de `pesaje_rollos_tejido`), con fecha, lote, operador,
  bruto, tara, neto y máquina, para ver en un solo lugar lo pesado en Tejido, Rama e Inspección. Es copia de consulta:
  la fuente sigue siendo la pestaña Rollos. Al anular un rollo final, su pesada sale del historial. Sin ese módulo no
  hace nada.
- **No toca Tejido:** el cierre de Tejido depende de su contador `roll_count`, que solo sube al pesar en Tejido (las
  órdenes en kg lo dejan en 0); el número de rollo circular queda en 0, que su validación ignora; el ritmo de Tejido
  (`qb_tejido_ritmo` 1.0.3) lee solo órdenes con `roll_count > 0`. El reporte resumen de la orden imprime el historial
  de esa orden, así que el de una orden en kg muestra sus pesadas de Rama e Inspección.
- **Pestaña Rollos rediseñada:** resumen del baño arriba (rollos y kg de Rama, porcentaje contra lo planeado,
  desperdicio, rollos por inspeccionar, rollos finales con kg y metros, merma de Inspección y kg por calidad) y dos
  secciones en el orden del proceso: 1. Rama (máquina, fecha, operador, bruto, tara, neto, captura manual y estado de
  inspección) y 2. Inspección (lote, calidad con color, rollos de Rama de origen, pesos, metros, defectos, revisadora,
  operador y estado). Solo aparece en órdenes que pesan en Rama.

## Tamaño real de las etiquetas (3.3.7, Sistemas 2026-11-05)

Impresora Zebra ZD230 de 203 dpi (8 puntos = 1 mm). Los tamaños se cambian en Ajustes de Manufactura → Rollos de
tela acabada.

- **Rama**: 63 mm de ancho x 38 mm de alto = 504 x 304 puntos (antes 406 x 203), solo el código de barras del
  lote-serie. Desde 3.4.0, 68 x 38 mm con datos.
- **Final del rollo** (PQ / PNC, la que imprime la estación de Inspección): 76 mm de ancho x 102 mm de alto =
  608 x 816 puntos (antes 812 x 1218). Acomodo nuevo compartido por el rollo final y la bitácora
  (`mrp.rollo.bitacora._zpl_final_acomodo`): metros/yardas, neto/bruto y kilos/libras en dos columnas, y escala si
  se cambia el tamaño en Ajustes (nuevo par «Etiqueta final del rollo»).
- **Código de barras**: Code 128 con los subconjuntos explícitos (`_code128_zpl`: los dígitos seguidos van de dos en
  dos), para que `metros;kg;orden;rollo` quepa en 76 mm con barras de 2 puntos aun con metros de 4 cifras y rollo
  de 2 cifras. Lo que lee el escáner es el mismo dato.
- La **preliminar de Inspección** no se imprimía en la estación única (3.1.0). Desde 3.4.0 sí, en 68 x 38 mm.
- Pendiente: probar con las impresoras y básculas que llegan el viernes 7-nov (lectura del código con el escáner
  de Almacén).

## Reserva sin lote de un químico (3.3.6, 2026-11-05)

En la prueba de main, dos órdenes en kg no cerraban con «Debe proporcionar un número de lote para ENGOMADO002»: Odoo
había apartado engomado de un registro sin lote y sin existencia en 2 PRODUCCIÓN. Al cerrar, esas líneas sin lote de
un componente con lote (químicos, colorantes, engomado; no el crudo, que se captura con su lote) se quitan y la
cantidad queda como faltante, con la nota y la actividad de 3.3.4.

## Propuesta de Consolti que se adopta (3.3.5, 2026-11-05)

De la propuesta de José Sacramento (Consolti) del 5-nov se toma lo que sirve al diseño vigente (estación única):

- **Desarrollos a la 31.** La primera y la FE de una orden marcada «Orden de Desarrollo» (en la orden en metros o en la
  orden en kg) van a «31 DESARROLLOS TOLUCA» (parámetro `quimibond_rollos_bitacora.ubicacion_desarrollo`); los saldos
  en kg siguen a 16 y 17. El campo existía pero ningún ruteo lo leía: en la prueba de main los desarrollos entraron a 14.
- **Número de rollo final consecutivo, sin huecos.** Al anular un rollo de en medio, el siguiente que se inspecciona
  toma su número (el anulado no tiene lote: el lote nace al cerrar el baño).
- **Inspección en paralelo a Rama.** En cuanto Rama pesó un rollo, la operación de Inspección pasa sola a «Por hacer»
  y ese rollo ya se puede inspeccionar (antes del primer pesaje sigue «Bloqueada»). Inspección no termina mientras Rama
  siga abierta, y la orden en kg no cierra con rollos sin inspeccionar (como antes). Probado en main el 5-nov.
- **Una sola tara por artículo para el rollo final.** Ya era así: Inspección usa la tara «Clasificación final» de la
  tabla de taras (Rama tiene la suya). No cambia nada.
- **No se captura en una orden cerrada o cancelada.** Los asistentes de Rama y de Inspección lo rechazan aunque estén
  abiertos (en la prueba de main se capturó un rollo final en una orden cancelada).

Lo que no se adopta (dos estaciones, lotes J, ubicación nueva de químicos, quitar el registro automático, los varios
baños y la venta en kg) queda como está por decisión de Dirección.

## Faltante de componentes al cerrar (3.3.3 → 3.3.4, 2026-11-05)

Decisión de Dirección para el piloto: los químicos se quedan en 2 PRODUCCIÓN, se surten por requisición de tambo cuando
se acaban y la orden en kg consume la cantidad teórica de la fórmula (sin orden de Cocina Tintorería para las telas del
flujo nuevo). Su existencia en Odoo es una estimación: el agua no se mide (Almacén le suma 2,000,000 L por ajuste cada
2 o 3 semanas) y el engomado tiene reservas sin existencia. Por eso un faltante **no detiene el cierre**:

- La 3.3.3 bloqueaba el cierre si a un químico, colorante, engomado o agua le faltaba existencia. La 3.3.4 lo cambia por
  un aviso: la orden en kg con rollos de Rama consume lo que sí está apartado (también lo parcial, que Odoo cancelaba) y
  cierra; deja en la orden una nota con cada faltante y una actividad «Faltante de componentes» para el usuario del
  parámetro `quimibond_rollos_bitacora.usuario_faltantes` (login; vacío = el responsable de la orden). El conteo
  periódico corrige la diferencia (pruebas 29 y 30).
- **Solo el crudo bloquea** (3.3.2): son rollos reales con lote y el costo grande.
- Recomendación de configuración: el agua (costo 0, sin medidor) como producto sin inventario (consumible), para que
  siga en la fórmula sin descontarse.

## Pendiente (siguientes entregas)
Ruteo a 14/15/16/17/31 al cerrar la MO de B, Quality Points, QC de laboratorio, Saldo Tejido D, captura de las
mediciones de Rama.

## Puntos a verificar al probar
- El producto en kg debe tener seguimiento por lote.
- Cierre de la MO en kg: se porta el patrón de `pesaje_rollos_tejido` (demanda en 0 al pesar, igualar la
  cantidad antes del cierre) pero **sin escalar los componentes**: la tela cruda se consume completa.
- Desperdicio: el movimiento del subproducto se iguala al peso y se marca `picked`; verificar al cerrar la MO que
  el subproducto llega a su destino (Almacén 17) y no se cancela.
- Etiqueta preliminar: tamaño (812x609 puntos) y posición de los campos son provisionales; «Operador» imprime
  número y nombre del empleado (no las siglas del archivo de operadores); «Calidad» repite la clasificación.

## Ingreso de rollos a Liberación (3.30.0, junta del piloto 26-nov-2026)

- Todos los rollos terminados (PQ, FE, Segunda y Desperdicio) entran a la ubicación **Toluca/Stock/Liberación**; ya no se
  generan los traspasos automáticos 10 → 14/15/16/17. Almacén los mueve a mano a su ubicación final.
- La ubicación debe existir (parámetro `quimibond_rollos_bitacora.ubicacion_liberacion`, nombre `Liberación`); si falta,
  el sistema avisa cuál crear.
- El lote de cada rollo guarda su **clasificación** y las **siglas de defectos** (solo FE, Segunda y Desperdicio), visibles
  en el formulario, la lista y la búsqueda de lotes.
- El desperdicio de orillas de Rama sigue yendo a la ubicación 17.
- Interruptor: Ajustes → "Ingreso a Liberación" (`quimibond_rollos_bitacora.ingreso_liberacion`, por defecto activo).
  Apagado se regresa al flujo anterior.
- Migración: llena clasificación y siglas en los lotes de rollos ya existentes.

## Liberación parcial y cierre parcial de la orden en metros (3.31.0, junta del piloto 26-nov-2026)

- **Liberar para Empaque rollo por rollo:** cada renglón tiene la casilla «Liberar»; solo los marcados se liberan
  (`liberado_lab`). La orden queda «liberada» cuando ya no le falta ningún rollo PQ por revisar; mientras tanto el chatter
  anota la liberación parcial.
- **Empaque** solo clasifica los rollos liberados (y los que no son PQ); un rollo PQ sin liberar se rechaza.
- **Cerrar la orden en metros con rollos por liberar:** entran al inventario los rollos liberados y clasificados; los PQ
  que faltan pasan a una **orden en metros parcial** (pendiente nativo, `-002`) con sus metros y kg, y solo ellos
  aparecen en Calidad para liberar y en la orden parcial para clasificar. Sin ningún rollo liberado no se puede cerrar.
- Migración: los rollos de órdenes ya liberadas quedan como liberados.
- `quimibond_hojas_calidad` 3.2.0: Registro Rama y Revisión tela acabada son listas de órdenes abiertas con botón «ABRIR LIBRO».

## 3.31.1 (corrección del build de qbtesting, 1-dic-2026)

- Etiquetas repetidas: `mrp.rollo.acceso.name` pasa a «Nombre del botón» y `mrp.desperdicio.bolsa.name` a «Nombre de la bolsa»
  (Odoo.sh avisaba «Two fields … have the same label»).
- `quimibond_hojas_calidad` 3.2.1: las listas de órdenes de Registro Rama y Revisión usaban `no_open`, que Odoo 19 no acepta
  en `<list>` (el registro no cargaba); ahora la fila abre el libro con `action` + `type="object"`.

## 3.31.2 (acceso por botón al entrar, 1-dic-2026)

Prueba del piloto: con «Rama: registro y etiquetado de rollos» restringido a un empleado, otro número (50) abría el
formulario completo y el error salía hasta «REGISTRAR E IMPRIMIR ETIQUETA».

- Nuevo mixin `rollo.acceso.mixin` (`models/mrp_rollo_acceso.py`): `onchange` de `empleado_numero` que consulta la lista del
  botón (`clave_acceso`). Si el número no está en la lista o no existe, avisa «… no tiene acceso al botón «…»» y limpia el
  campo; el formulario no se abre. Sin lista no se restringe a nadie.
- Lo heredan los asistentes de los 8 botones: pesaje y desperdicio de Rama, inspección (estación y `rollo.inspeccion.wizard`),
  juntar tramos, clasificación de Empaque y liberación de Calidad. `quimibond_hojas_calidad` 3.2.3 lo aplica a Registro Rama
  y Revisión (`calidad_rama`, `calidad_revision`).
- La validación al registrar se conserva (`_qb_operador_requerido`).
- Prueba `test_acceso.test_03`.

## 3.31.3 (etiqueta del Desperdicio como subproducto, 1-dic-2026)

Prueba del piloto en JUNTAR TRAMOS: un tramo marcado como Desperdicio salía con el código de la tela. Es el subproducto
DESPERDICIO TEJIDO (`producto_desperdicio`), así que:

- Las etiquetas del rollo de Desperdicio (preliminar y final) son las del desperdicio: PRODUCTO (código), NOMBRE, FECHA, LOTE
  (el del rollo, `<baño>-F###`), CANTIDAD en kg y el código de barras del lote. Sin metros ni código de la tela.
- El rollo nace con `product_id` = DESPERDICIO TEJIDO (antes se llenaba solo al cerrar el baño). Al cerrar, entra a inventario
  como siempre: subproducto en kg, lote del rollo, ubicación de Desperdicio (o Liberación con `ingreso_liberacion`).
- Prueba `test_clasificacion.test_09`.

## 3.31.4 (Desperdicio de JUNTAR TRAMOS = subproducto de Rama, 1-dic-2026)

Prueba del piloto: el rollo de Desperdicio de JUNTAR TRAMOS debe registrarse igual que el desperdicio que se pesa con el
botón de Rama.

- Al confirmar, los kg entran al movimiento del subproducto DESPERDICIO TEJIDO de la **orden en kg** con el **lote del mes**
  (`<baño>-<mm-aaaa>`, el mismo de Rama; si ya tiene línea se suman los kg) y el movimiento queda marcado. Al cerrar el baño pasa
  a la 17 con la transferencia que Almacén valida (`_traspasar_desperdicio_rama`).
- El rollo de Desperdicio nace **Registrado** (`product_id`, lote y ubicación 17): ya no pasa a la orden en metros ni a Empaque.
  Su etiqueta (3.31.3) lleva ese lote y los kg.
- Campo `desperdicio_tramos_kg` en la orden en kg: no entra en «Desperdicio de Rama» (esos kg ya están en el peso de los rollos).
  Si Rama pesa su desperdicio después, suma lo de tramos en la misma línea.
- Anular el rollo de tramos de Desperdicio (responsable de Manufactura, baño abierto) quita sus kg del subproducto y deja el
  tramo pendiente.
- Vista de JUNTAR TRAMOS: «Lleva tara (tubo o empaque)» ahora tiene etiqueta y está junto a la tara y el peso.
- Pruebas: `test_83b` (ampliada) y `test_83e`.

## 3.33.1 (la lectura de etiquetas guarda desde el formulario, 3-dic-2026)

Prueba de punta a punta en la base local: al escanear una etiqueta en el traslado de entrada, el campo se limpiaba pero la línea
no quedaba como leída. El cliente web lanza el onchange sobre una copia virtual del formulario y el cambio de `picked` solo se
hacía en memoria. Ahora la lectura trabaja sobre el registro real del traslado (`_origin`), igual que la lectura de
`mrp_caja_surtido`. Prueba 96 (falla sin el arreglo).

## 3.33.0 (traslados abiertos de rollos para Almacén, 3-dic-2026)

Dirección (2026-12-03): al cerrar las órdenes, la tela y el desperdicio salen en traslados que **quedan abiertos** y Almacén
valida **leyendo cada etiqueta** (escaneo de `mrp_caja_surtido` 1.1.0, que ahora es dependencia).

- **Orden en kg → un traslado «DESPERDICIOS ACABADO»** (`DESP-ACA`, Ubic. 10 → 17) con DESPERDICIO TEJIDO (lote del mes de
  Rama y un lote por rollo de Juntar Tramos) y DESPERDICIO ORILLAS (una bolsa por lote). Reservado y sin validar.
- **Orden en metros → un traslado «ENTRADA PRODUCTO TERMINADO»** (`ENT-PT`, Ubic. 10 → Stock) con todos los rollos y el destino
  de cada línea según su clasificación al confirmar la producción: PQ → 14, FE → 15, Segunda → 16 (Desarrollo → 31). La
  orden en metros ya no genera traslado de desperdicio.
- El tramo de desperdicio de Juntar Tramos tiene lote propio (`<baño>-D001`) y no pasa a la orden en metros: sale en el
  traslado de desperdicios de la orden en kg.
- **Solo se leen rollos de la orden del traslado**: un rollo de otra orden se rechaza al leerlo y la validación se detiene
  si hay líneas ajenas. Un rollo ya leído avisa «Etiqueta ya leída»; no se valida con etiquetas sin leer.
- Si Almacén limpia las líneas (LIMPIAR) y lee desde cero, cada lectura agrega el rollo con su destino por clasificación.
  Acepta el código de la etiqueta final (`metros-kg-baño-rollo`) y el nombre del lote.
- Se retira Liberación (`ingreso_liberacion` en 0 por defecto y en la migración) y el pesaje de desperdicio de Empaque
  (`desperdicio_empaque_kg` de órdenes viejas se conserva pero se ignora).
- Los dos tipos de operación se crean solos por almacén (migración y al cerrar). Desarrollo (31) y saldos en kg siguen igual.
- Pruebas 91 a 95; las que medían existencias al cerrar ahora hacen que Almacén valide.

## 3.32.4 (consecutivo de rollos finales continuo, 1-dic-2026)

Prueba del piloto (J00011-003): el rollo de Desperdicio de JUNTAR TRAMOS tomaba el F005 y el consecutivo quedaba con un hueco
(F004, F006).

- El rollo de Desperdicio de Juntar Tramos ya no gasta un número del consecutivo de rollos finales: lleva `secuencia` 0 y su
  propio código `<baño>-D001`, `-D002`… El siguiente rollo de tela toma el siguiente número sin hueco. La ventana de Juntar
  Tramos muestra ese código al elegir Desperdicio.
- Lo ya capturado no se renumera: el F005 de la orden de prueba se queda; aplica a los desperdicios que se capturen en
  adelante.
- Prueba: `test_83e` ampliada.

## 3.32.3 (Empaque: rollos pendientes de liberar y desperdicio fuera de la lista, 1-dic-2026)

Prueba del piloto con la orden TL/OP-M/J00011-003 (hojas_calidad 3.2.5):

- **Rollo PQ sin liberar:** el asistente de Clasificar en Empaque ya lo avisa en rojo en cuanto se escanea y oculta el botón
  CLASIFICAR E IMPRIMIR ETIQUETA FINAL (antes lo dejaba elegir y solo rechazaba al confirmar). «Rollos por clasificar» no
  cuenta los PQ pendientes de liberar, y así debe ser.
- **Desperdicio de Juntar Tramos:** el rollo que ya es subproducto registrado (con su traspaso) no sale en «Rollos finales:
  Clasificación final en Empaque» ni suma kg o metros a la orden en metros (campo `rollo_final_m_empaque_ids`).
- **hojas_calidad 3.2.5:** se quita el menú «Liberar para Empaque» de Calidad → Laboratorio tela acabada; se libera con el botón
  LIBERAR de «Órdenes en liberación».
- Pruebas: `test_83d` ampliada; hojas `test_11` (menús).

## 3.32.2 (códigos de barras de las etiquetas, 1-dic-2026)

Prueba del piloto: ninguna etiqueta impresa se leyó con el escáner. Los códigos salían muy anchos, cortados por la derecha y con
«&gt;:» en el texto de abajo.

- Causa: los reportes de etiqueta (`qweb-text`) escapaban el ZPL como HTML; el «>:» (o «>;», «>5») que fija el subconjunto del
  Code 128 llegaba como «&gt;:». La etiquetadora codificaba esos caracteres como parte del dato, con lo que el código quedaba
  más ancho de lo calculado (se salía de la etiqueta y no se centraba) y con un dato distinto al lote.
- Corrección: las ocho plantillas de etiqueta emiten el ZPL sin escapar (`Markup`). Con el dato correcto, el código cabe y queda
  centrado (el cálculo del módulo y del centrado ya existía).
- Prueba: `test_clasificacion.test_10` renderiza los reportes y comprueba que no haya entidades HTML.

## 3.32.1 (un rollo clasificado no se vuelve a clasificar, 1-dic-2026)

Prueba del piloto: después de clasificar un rollo e imprimir su etiqueta final, el asistente «Clasificar en Empaque» dejaba
escanearlo y clasificarlo otra vez.

- Un rollo en estado «Clasificado en Empaque» ya no se reclasifica: el asistente avisa en rojo al escanearlo, oculta el
  botón CLASIFICAR E IMPRIMIR ETIQUETA FINAL y, si se intenta confirmar, lanza un error. Si solo falta la etiqueta, se
  reimprime desde el rollo (botón «Etiqueta final»).
- **Corrección controlada:** un responsable de Manufactura (grupo `mrp.group_mrp_manager`) sí puede reabrirlo; debe capturar el
  motivo y queda la nota «CORRECCIÓN» en la orden con lo anterior, lo nuevo y quién corrigió.
- Prueba: `test_inspeccion_estacion` (la de la estación de Empaque, ampliada).

## 3.32.0 (liberación parcial en Empaque y seguimiento de liberaciones, 1-dic-2026)

Prueba del piloto: con una liberación parcial, el rollo liberado no aparecía en Empaque para clasificar y no había dónde ver el
avance ni lo ya liberado.

- **Corrección:** el botón CLASIFICAR de la operación de Clasificación final se ocultaba mientras la orden tuviera algún rollo
  PQ sin liberar (`liberacion_pendiente`), aunque otros ya estuvieran liberados. Ahora usa `clasificacion_disponible`: se muestra
  si hay al menos un rollo que Empaque pueda clasificar (de otra calidad que PQ, o PQ ya liberado por laboratorio). La
  validación en Python (3.31.0) no cambia. La columna «Pend. liberación lab» sigue indicando que falta algo.
- **Seguimiento** (`mrp.production`): `liberacion_pq_total`, `liberacion_liberados`, `liberacion_por_liberar` y `liberacion_estado`
  (Sin liberar / Parcial / Liberada). Lista «Órdenes en liberación» (`action_lista_ordenes_liberacion`, vista de prioridad 99 para
  no sustituir la lista general): órdenes en metros abiertas con rollos PQ, con el botón LIBERAR.
- **Registro de liberaciones realizadas:** acción «Liberaciones realizadas» sobre `mrp.rollo.final` con `liberado_lab`: fecha, rollo,
  orden en metros y en kg, calidad de Inspección y de laboratorio, defectos, causa, metros, kg y quién liberó. Filtros (cambió de
  calidad, hoy, 7 días), agrupación (orden, laboratorista, calidad, día) y exportación nativa. Sin modelo nuevo: sale del propio
  rollo final.
- Los menús están en `quimibond_hojas_calidad` 3.2.4: Calidad → Laboratorio tela acabada → «Órdenes en liberación» y «Liberaciones
  realizadas».
- Prueba: `test_83d` ampliada.

## 3.35.0 (control por empleado de iniciar, pausar y terminar, 11-dic-2026)

Pruebas en piso: se quiere saber y controlar quién inicia, pausa o termina cada operación. En planta se comparte un usuario de Odoo,
así que el control real es por número de empleado.

- **Manufactura → Configuración → «Permisos de operaciones»** (`mrp.operacion.permiso`): un registro por acción (Iniciar, Pausar,
  Terminar) con los **usuarios de Odoo** autorizados y los **empleados** con sus **centros de trabajo** (o «Todos los centros»).
  Una línea sin centros y sin «Todos» no autoriza nada; un usuario que no esté en la lista no puede hacer la acción.
- **Interruptor** en Ajustes de Manufactura («Control de operaciones por empleado»), apagado por defecto: apagado todo funciona como antes.
- Encendido, en la lista de operaciones (también la pestaña de la orden) ▶ ⏸ ✓ se cambian por botones que abren el asistente
  `mrp.operacion.wizard`: pide el número de empleado (el mismo de «Empleados por botón»), valida usuario + empleado + centro y llama
  al método nativo. Al teclear el número avisa de inmediato si no tiene permiso. Basta con tener el permiso: no hace falta ser
  el mismo empleado que inició.
- **Servidor:** `button_start`, `button_pending` y `button_finish` rechazan la llamada directa de la interfaz web (botón, tableta o
  acción «Iniciar/Pausar» del menú Acción). Las llamadas internas de Odoo, como Producir (cierre de la orden), no se bloquean.
- **Quién fue:** el tiempo de la operación guarda el empleado que inició y el que pausó o terminó
  (`mrp.workcenter.productivity.qb_empleado_inicio_id` / `qb_empleado_fin_id`) y la orden lo anota en el chatter.
- Los administradores de Manufactura (y del sistema) no tienen control: ven los botones nativos y el asistente les deja el número vacío.
- **Tableta (Enterprise):** el bloqueo del servidor aplica también ahí, pero sus botones no se pueden cambiar sin ver su vista; con el
  control encendido la tableta mostrará el aviso de usar el asistente. Pendiente de definir con la vista de qbtesting.
- Pruebas: `tests/test_operaciones.py` (10).

## 3.35.1 (11-dic-2026)

- «Permisos de operaciones»: la pestaña «Usuarios de Odoo» es una lista con «Agregar una línea» (el widget de etiquetas no mostraba
  dónde agregar).

## 3.35.2 (11-dic-2026)

- Permisos de operaciones: el campo calculado `name` ya no repite la etiqueta «Acción» de `clave` (aviso del servidor al cargar el módulo).
