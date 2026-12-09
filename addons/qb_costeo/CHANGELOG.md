# Changelog — qb_costeo

Una sección por versión del manifest, la más nueva arriba. El PR que sube
`version` en `__manifest__.py` agrega aquí su entrada.

## 19.0.1.24.0 — 2026-12-09

**Merma** (Jose, 2026-12-08: «siento que está mal hecho o está ensuciando»;
análisis en `costeo/merma_en_el_costeo_dic2026.xlsx`)
- **La FE que se vende ya no es merma.** El rendimiento contaba toda la FE
  como pérdida («no tiene canal de venta»), pero de enero a noviembre de 2026
  salieron de la ubicación de FE 87,522 m vendidos a clientes, a los mismos
  precios de lista que la primera, y unos 92,000 m convertidos a artículos en
  kg que se venden. Ahora, por tela, la FE que en la ventana salió a un
  cliente o a una orden de conversión de unidades o cambio de artículo que no
  produce saldo cuenta como vendible: rendimiento = (primera + FE × su
  recuperación) ÷ clasificado. La recuperación es lo que salió ÷ lo
  clasificado a FE en la ventana, con tope de 1; una tela sin historia propia
  usa la de planta. La FE que se queda en la ubicación, o va a reproceso,
  inspección, cuarentena o ajuste, sigue siendo merma. Parámetros
  `calidad_locs_fe` (41) y `fe_tipos_conversion` (77,147); con el primero
  vacío todo queda como antes.
- **La tela en kg y los artículos reetiquetados pagan la merma de su tela.**
  La tela en kg («I» + código) iba con rendimiento 1 por semielaborado, pero
  se vende en kg convertida de metros de primera (19 % de la venta de
  noviembre de 2026), y X140NT165, que es XJ140Q21JNT165 reetiquetado, traía
  1.00 por una sola liberación de 11,488 m. Ahora usan el rendimiento de su
  tela (fuente «El de su tela», columna «Tela de la que hereda»): la tela en
  metros del mismo código, o el único componente de una receta de
  reetiquetado (`tipos_reetiquetado`) cuando el artículo no tiene otra ruta.
  Manda lo capturado en el artículo, y su propia historia si clasifica más
  unidades que la tela (un importado que se inspecciona ya con su código).
- **La capa de absorción no cambia para la tela en kg**: su existencia es
  tela por clasificar y se sigue valuando sin merma.
- En Costos → Rendimiento vendible: «Solo primera» (el rendimiento de antes),
  «FE clasificada», «FE que salió vendida o convertida» y «Recuperación de
  FE», para ver de dónde sale cada número.

**Al desplegar**: recalcular el rendimiento y los costos del período abierto.
Un período cerrado no cambia hasta que se reabre con motivo.

## 19.0.1.23.1 — 2026-12-09

**Corrección** (prueba en main del 9-dic-2026 con Acabado «Por horas estándar
de lo producido»)
- Un centro por horas estándar con un centro dependiente («Tarifa fija de»,
  las Abridoras con la de Acabado) repartía su gasto fijo solo entre sus
  horas y además cobraba esa tarifa a las horas del dependiente: en noviembre
  Acabado absorbía 1.99 M de un gasto de 0.92 M y todas las telas subían. La
  capacidad normal del centro suma ahora las horas del dependiente (lo
  trabajado, en la proporción normal/real del centro), como ya hacía con
  capacidad por calendario.

## 19.0.1.23.0 — 2026-12-09

**Nuevo** (Jose, 2026-12-09: «¿No crees que le estamos cargando demasiado a
las ligeras?»; eligió cambiarlo para el cierre de diciembre)
- **Energía por kilo producido.** En Clasificación de cuentas, una cuenta de
  energía admite «Reparto: Por kilos producidos», además de por metros: el
  factor es el gasto de la ventana ÷ los kilos que produjo el centro (los
  metros de sus órdenes por el peso de cada producto, `qb.producto.kg`), y
  cada producto carga factor × sus kg por unidad. Una tela de 60 g/m paga la
  mitad de gas y agua por metro que una de 120 g/m. La fuente queda en
  Costos → Energía por metro y por kilo, con la columna «Base». El cargo por
  kilo va directo al producto («Energía por kilo» en el desglose por
  centro), no al pool variable del centro.
- **Un producto sin peso no carga energía por kilo** y su costo baja a
  calidad «baja» con la nota «sin peso»: hay que capturarle el peso.
- **Los centros «Por horas estándar de lo producido» admiten energía por
  metros y por kilos** (antes solo los «Por unidad producida»). Con eso
  Acabado puede pasar a tiempo de rama: su gasto fijo se reparte por las
  horas de rama de cada artículo (velocidad de la ficha técnica) y no parejo
  por metro. La luz por metro del centro se reparte entonces también por
  tiempo de rama (entra a su tarifa variable por hora).

**Configuración** (no la hace el módulo; se aplica al desplegar, con el visto
bueno de Dirección): gas 504.01.0003 y agua 504.01.0004 de Acabado a «Por
kilos producidos»; Acabado a «Por horas estándar de lo producido» con las
ramas como centros de trabajo.

## 19.0.1.22.0 — 2026-12-09

**Nuevo** (Jose, 2026-12-08: «no puedes tomar 12 meses porque diciembre está
sucio»; la base es enero a noviembre de 2026 y se vuelve a 12 meses con
diciembre de 2026 cerrado)
- **Meses fuera de los promedios** (Configuración de costos). Un mes de esa
  lista, con su motivo, no entra al promedio del gasto fijo, de la
  producción normal (centros por unidad y por horas estándar), de la energía
  por metro ni de la operación; el promedio se divide entre los meses que
  quedan de la ventana, sin ir más atrás. El período guarda qué meses quedaron
  fuera y por qué («Meses fuera de los promedios» en su ficha).
- La migración deja fuera **diciembre de 2025** (ajustes de cierre de año:
  33 % más gasto fijo que el promedio de enero a noviembre de 2026 y 48 % de
  las horas de tejido). Con la ventana de 12 meses el período de noviembre de
  2026 promedia enero a noviembre; el de diciembre de 2026, el año completo.

## 19.0.1.21.0 — 2026-12-08

**Nuevo** (Jose: lista de trabajo para que Ingeniería ponga las operaciones a
todos los productos antes de enero)
- **Avance de operaciones** (Fabricación → Costos → Avance de operaciones).
  Una fila por producto con receta vigente: tipo de operación de la receta,
  cuántas operaciones tiene y en qué centros de trabajo, **qué falta**
  (operación sin tiempo, centro de trabajo que no pertenece a ningún centro
  de costo, centro por el que pasa según su código y no tiene operación),
  qué le carga hoy el costeo y con qué fuente, y lo producido y vendido en 12
  meses para ordenar el trabajo. Estados: receta sin operaciones,
  operaciones incompletas, completa, no lleva ruta (cambio de artículo,
  conversión, reproceso). Abre en los pendientes con producción; botón
  «Abrir receta». Se rehace cada noche y con «Revisar avance de operaciones
  ahora» en Configuración de costos. Solo lee: no cambia recetas ni costos.

## 19.0.1.20.0 — 2026-12-08

**Nuevo** (Jose: desde enero, hora máquina con horas estándar en casi todos
los centros de trabajo)
- **Variación de eficiencia por centro.** En los centros «Por horas estándar
  de lo producido», la tarifa del período guarda las horas capturadas en las
  órdenes de trabajo terminadas de sus máquinas, la eficiencia (horas
  estándar ÷ capturadas) y la variación de eficiencia ((capturadas −
  estándar) × tarifa). El producto sigue cargando el estándar: una mala
  semana de una máquina o un error de captura no cambian su costo, quedan a
  la vista por centro. El total va en el período.
- **Órdenes cerradas con el tiempo teórico.** Por centro, cuántas órdenes de
  trabajo del mes tienen la duración igual a la esperada (se cerraron sin
  tiempo medido). Mientras sean la mayoría, la eficiencia no dice nada.

Para pasar un centro a hora máquina no hace falta código: «Cómo absorbe el
gasto» = «Por horas estándar de lo producido», sus tipos de operación, las
horas por unidad de cada artículo y «Publicar tarifa a Odoo».

## 19.0.1.19.0 — 2026-12-08

**Cambiado** (Jose: «con las mejores prácticas», revisando la COT-2026-0049)
- **Tarifa a capacidad normal.** Gasto fijo de los últimos 12 meses completos
  ÷ producción de esos mismos 12 meses (costeo por absorción con capacidad
  normal, IAS 2 ¶13). Antes los parámetros de suavizado estaban en 1 mes
  desde el 18-nov-2026: la tarifa era el gasto del mes ÷ la capacidad normal,
  y diciembre con 8 días de gasto daba Tejido 44 $/h contra 170 en noviembre.
- **Un mes que no ha terminado no entra a su propia tarifa.** La ventana de
  todos los promedios (gasto fijo, producción normal, energía por metro y
  operación) termina en el último mes completo (`ventana_hasta`).
- **Un mes arriba del promedio ya no baja la tarifa** en los centros con
  capacidad normal por promedio de producción (Tintorería, Acabado,
  Entretelas, Inspección, Tejido por horas estándar): absorbe de más y queda
  como variación de volumen favorable. Con capacidad de calendario o
  capturada se sigue usando la real si la rebasa (la teórica está vieja).
- **Gasto de operación sobre el costo** (parámetro `operacion_base`,
  «costo» por omisión; «precio» deja el cálculo anterior). Tasa =
  administración y ventas de los últimos 12 meses completos ÷ costo
  vendible de lo vendido en esos meses (el de cada mes según su costeo);
  cada unidad paga ese % de su costo y el piso lleno es vendible × (1 + op).
  Con «% del precio» el mismo producto costaba más mientras más caro se
  vendía. `suavizado_operacion_anio` pasa a 0 (12 meses crucen o no el año;
  con 1, enero promediaba un solo mes).

**Agregado**
- Por centro y período: **gasto fijo real del mes**, **absorbido** (tarifa
  fija × producción real), **variación de volumen** (promedio − absorbido:
  ociosidad si es positiva) y **variación de gasto** (real − promedio).
  Volumen + gasto = gasto real − absorbido: el mes cuadra con el mayor.
  Totales en el período; columnas en «Tarifas por centro».
- En el período: base y % de operación, % de ventas de referencia, meses,
  gasto y costo de lo vendido de la ventana.
- Bloqueo de cierre si la operación va sobre el costo y no hay costo de lo
  vendido en la ventana.

**Migración**
- Parámetros de suavizado a 12 y `suavizado_operacion_anio` a 0; los
  períodos abiertos toman 12 meses y la base del parámetro; los cerrados se
  quedan con «% del precio», como se cerraron. Para cotizar con las tarifas
  nuevas hay que reabrir noviembre (con motivo), calcular tarifas y costos,
  y volver a cerrar: eso también republica la tarifa de Tejido a sus centros
  de trabajo.

## 19.0.1.18.0 — 2026-12-03

**Cambiado**
- **La energía se reparte por metro producido**, como la hoja «Resultados de
  Mantenimiento» (Jose, revisando la COT-2026-0050). Antes cada cuenta iba
  100 % a un centro: la luz (504.01.0002) a Tejido Circular por hora, el gas
  (504.01.0003) a Acabado y el agua (504.01.0004) a Tintorería por kg; a
  Entretelas no le tocaba energía. Nuevo «Reparto» en la clasificación de
  cuentas: «Por metros producidos» divide el gasto de la cuenta entre los
  metros de los centros de sus filas y cada centro carga el mismo $/m × sus
  metros del mes. El $/m usa los últimos `energia_metros_meses` (12) meses,
  porque el agua se factura bimestral y el gas a saltos.
- La migración deja (solo si la cuenta seguía como se importó): luz entre
  Acabado y Entretelas, gas solo Acabado y agua solo Acabado (la entretela es
  proceso seco; decisión de Jose, 2026-12-03).
  Enero–octubre 2026 en el mayor y las órdenes de Odoo: luz 1,305,905 ÷
  11,710,191 m = 0.112 $/m, gas 6,813,922 ÷ 9,382,465 m de Acabado = 0.726
  $/m, agua 1,641,968 ÷ 9,382,465 m = 0.175 $/m. La hoja de Mantenimiento da
  0.13, 0.65 y 0.16: usa sus recibos (luz 1.65 M, gas 6.54 M, agua 1.92 M) y
  sus metros (Acabado 10.24 M).

**Agregado**
- **Energía por metro** (Costos → Energía por metro y pestaña del período):
  por cuenta y centro, gasto y metros de la ventana, $/m, metros del mes y lo
  cargado, con botones a los apuntes contables y a las órdenes de
  fabricación de donde salen.
- El período no cierra si una cuenta por metros tiene gasto y sus centros no
  produjeron metros, o si un centro del reparto no absorbe por unidad.

## 19.0.1.17.1 — 2026-11-23

**Corregido**
- **El mínimo de 8 lotes cuenta todos los lotes, no solo los normales.**
  Con 1.17.0 en main, cinco telas con 7–12 lotes y varios accidentados
  quedaron con menos de 8 lotes normales y pasaron al valor de planta
  (0.84): WD038Q46JNG163 (mediana 0.58, rendimiento 0.56) y
  KP2032T11GO152TE (mediana 0.58) planeaban mucho menos merma que la real.
  Ahora una tela con 8 lotes o más planea con el percentil de sus lotes
  normales, y queda en «Revisar» si los accidentados pasan del 10 %.

## 19.0.1.17.0 — 2026-11-23

**Cambiado**
- **Primera para planear sin lotes accidentados.** Los lotes de una tela
  salen casi todos entre 85 y 98 % de primera y unos cuantos se caen a
  0–50 % (casi todo a FE). El percentil 10 caía en esos lotes y cada orden
  se inflaba como si fuera a salir mal: WC090Q11JNT168 daba 0.40 con mediana
  0.93 (13 de 54 lotes abajo de 70 %) y 600 m pedían 225 kg. Ahora un lote
  con menos de `rendimiento_plan_accidente` (0.75) × la mediana de su tela es
  accidentado: no entra al percentil 10 y se cuenta en «Lotes accidentados».
  Con los lotes del último año en main, por cada 1,000 m vendidos se fabrican
  1,196 m de WC090 (antes 2,499), 1,057 de XJ140Q21JGO165 (1,264), 1,130 de
  WN055Q66JNT162 (1,267), 1,129 de XJ140Q21JNT165 (1,188) y 1,258 de
  WD038Q46JNT163 (1,293). El costeo no cambia.
- **Captura aparte para planear.** «Primera para planear capturada» con su
  motivo y vigencia; el «Rendimiento capturado» queda solo para el costeo
  (antes fijar 0.80 en WC090 para planear también cambió su costo). La
  migración copia lo capturado a las dos capturas: nada cambia el día uno.

**Agregado**
- **«Revisar primera para planear»**: la tela con más de
  `rendimiento_plan_accidentes_max` (10 %) de lotes accidentados queda
  marcada (fila en amarillo y filtro) para que Ingeniería corrija el proceso
  o capture el valor. Hoy: WC090 (24 %) y NN040Q66JNT163 (25 %).

**Corregido**
- Una tela cuya primera para planear calculada daba 0 (NN040Q66JNT163: 3 de
  12 lotes 100 % FE) planeaba con 1.0, sin merma. Ahora usa el valor de
  planta.

## 19.0.1.16.0 — 2026-11-18

**Agregado**
- **Absorción por horas estándar de lo producido** (tercera opción de «Cómo
  absorbe el gasto»). Enero–octubre 2026, con el desglose de 1.15.0: lo
  vendido llevaba 127,079 h de Tejido contra 110,279 h trabajadas (+15.2 %,
  3.76 M de más), mientras Tintorería, Acabado, Inspección y Entretelas
  cerraban a ±0.5 %. Las horas por kg de las telas crudas (promedio por galga
  0.119, pesaje 0.153) están arriba de las 0.110 h/kg reales. Con esta opción
  el gasto del centro se reparte entre las horas que suman los artículos que
  produjo (cantidad × horas por unidad), y la capacidad normal es el promedio
  mensual de esas horas: las horas por unidad quedan como peso relativo y lo
  cargado cierra con el gasto real.

## 19.0.1.15.0 — 2026-11-18

**Agregado**
- **Por centro, lo cargado a lo vendido.** Cada línea «Por centro» del costo
  guarda las horas (o unidades) del centro que lleva lo vendido en el mes y
  el gasto que eso le carga, con la merma. Sirve para conciliar por centro:
  lo cargado a lo vendido contra el gasto del centro menos su ociosidad
  (enero–octubre 2026 cargaba 3.8 M de fabricación de más y no se podía ver
  en qué departamento).

## 19.0.1.14.1 — 2026-11-18

**Corregido**
- **Absorción por unidad: manda la receta vigente.** Con 1.14.0,
  WJ042Q22JNT160 cargaba 2 m de Acabado y 2 de Inspección por metro: su
  receta vigente es un cambio de artículo (1 m de WJ038, ya acabado e
  inspeccionado) y además tiene órdenes propias de Acabado. El artículo
  carga la unidad del centro solo si su receta vigente es de un tipo de
  operación del centro; si es de otro tipo, lo hereda de sus componentes.
  La fracción de producción de 1.14.0 queda para artículos sin receta.
- **La receta vigente no es el cambio de artículo.** Entre las listas del
  flujo viejo ganaba la de menor secuencia, y la de «Cambio de artículo» de
  WJ042Q22JNT160 (secuencia 0; 10 mil metros en 12 meses) le ganaba a la de
  Acabado (secuencia 6; 1.56 millones): la tela se costeaba, materia prima
  incluida, como WJ038 renombrado. Las listas de los tipos del parámetro
  `tipos_reetiquetado` (conversión de unidades, cambio de artículo,
  reprocesos) solo son la vigente si el artículo no tiene otra.

## 19.0.1.14.0 — 2026-11-18

**Corregido**
- **Absorción por unidad: la fracción de la producción que pasa por el
  centro.** Desde 1.12.0 bastaba una orden en un tipo de operación del centro
  para cargarle al artículo la unidad entera. En producción, WJ053Q22JNT160
  (1.37 millones de metros de Acabado en 12 meses) cargaba 1.61 $/m de
  Entretelas por 30 órdenes de Estiramiento que suman 1,596 m; enero de 2026
  salía con margen de −9 %. Ahora la carga es lo terminado en los tipos del
  centro ÷ lo terminado en el tipo principal del artículo (tope 1): 0.12 %.
  Un artículo sin producción en la ventana entra con 1 solo si no se fabricó
  en ningún otro tipo y tiene receta activa de un tipo del centro.

## 19.0.1.13.0 — 2026-11-17

**Agregado**
- **«Horas reales desde»** en los centros por horas (Dirección General,
  recosteo enero–octubre 2026). Las órdenes de trabajo de Tejido solo traen
  tiempo capturado desde mayo de 2026; antes se cerraban solas con el tiempo
  teórico (duración = esperada) y el módulo veía 1,863 h en enero y 17,998 h
  en marzo para ~110 t al mes. Los meses anteriores a la fecha no usan sus
  órdenes de trabajo: horas = lo producido en «Tipos de operación que
  produce» × las horas por unidad medidas desde la fecha (fuente «Producción
  × horas por unidad medidas después»).

**Cambiado**
- **% de operación con los meses del año del período** (parámetro
  `suavizado_operacion_anio`, 1 por defecto). El promedio de 12 meses metía
  el cierre del año anterior: 16–19 % de la venta en 2026 contra ~14 % real.
  Con 0, la ventana completa como antes.

## 19.0.1.12.0 — 2026-11-17

**Agregado**
- **Absorción por unidad producida** (Dirección General, recosteo de
  noviembre 2026). Los centros de trabajo solo se usan de verdad en Tejido;
  en Tintorería, Acabado, Entretelas e Inspección las horas son estándar o
  no existen, y el módulo dejaba fuera del producto 2.6 M de conversión en
  sep–oct 2026 (Entretelas e Inspección mandaban todo su gasto a ociosidad).
  Cada centro directo dice ahora «Cómo absorbe el gasto»:
  - *Por horas* (como siempre; Tejido).
  - *Por unidad producida*: el gasto del centro entre lo que produjeron las
    órdenes de fabricación de sus «Tipos de operación que produce». La tarifa
    queda en $ por kg o por m; cada producto hecho en esos tipos carga 1
    unidad (fuente «Unidad producida en el centro», calidad alta) y lo que se
    fabrica con él la hereda por receta.
- **Capacidad normal = promedio de producción.** En un centro por unidad, la
  capacidad normal es el promedio mensual de lo producido en los últimos
  meses (parámetro `absorcion_unidad_meses`, 12), no el calendario: la tarifa
  fija es gasto promedio ÷ producción promedio, y lo que un mes flojo no
  absorbe queda como ociosidad del mes.

**Cambiado**
- Con al menos un centro por unidad, el gasto sin centro y el de los centros
  indirectos con llave «horas» se reparten por **nómina directa**: las horas
  normales de unos centros y los kg o m de otros no son comparables.
- Un centro por unidad no publica tarifa a Odoo (es $ por unidad, no por
  hora), no entra a la conciliación de mano de obra y no presta su tarifa
  fija a centros dependientes (su gasto ya lo absorben sus unidades).

## 19.0.1.11.1 — 2026-11-11

**Corregido**
- **La capa de absorción se mide en neto por categoría y con merma.** Al
  correrla en producción (octubre 2026) sumaba solo los productos a los que
  les faltaba conversión (2.60M) e ignoraba los que Odoo ya valúa arriba del
  módulo: en conjunto Odoo valía 1.64M más que el módulo. Ahora, por
  categoría, la diferencia neta (costo completo − Odoo) se capitaliza
  acotada entre 0 y la conversión del módulo; el resumen queda en
  `qb.capa.absorcion.categoria` (menú Costos → Capa de absorción y pestaña
  del período) y el total del período sale de ahí.
- **Costo vendible en lugar de costo de producción.** El costo de Odoo de la
  unidad buena trae la merma; el del módulo de producción no. La capa compara
  contra producción ÷ rendimiento (en lo semielaborado el rendimiento es 1) y
  el tope de conversión también va ÷ rendimiento.
- **Sin fabricación del módulo = sin medir.** Los productos a los que el
  módulo no les calcula fabricación (hoy los no tejidos: sus horas no están)
  ya no se comparan solo con su materia prima (daba −2.2M de ruido); quedan
  como «Sin fabricación del módulo», fuera del neto, con su valor en Odoo en
  «Inventario sin medir».

## 19.0.1.11.0 — 2026-11-11

**Agregado**
- **Capa de absorción** (Dirección General, cierre de inventario de
  oct-2026). Solo los circulares de Tejido absorben conversión en Odoo;
  Tintorería, Rama, Acabado, Inspección y los demás centros están en $0, así
  que el inventario vale menos que su costo de producción. Por período, el
  botón «Calcular capa de absorción» toma cada producto en existencia al
  último día del mes (categorías de `capa_categorias`, menos las de
  `capa_excluir_categorias`) y compara su valor en Odoo contra existencia ×
  costo de producción del módulo. Lo que se capitaliza por producto es esa
  diferencia acotada entre 0 y la conversión del módulo (existencia ×
  fabricación): una diferencia de precio de la materia prima no se cuela
  como conversión, y si Odoo ya vale más no se capitaliza nada. El total es
  el saldo que debe tener la cuenta de conversión capitalizada al cierre; no
  crea asientos. Modelo `qb.capa.absorcion`, menú Costos → Capa de
  absorción, pestaña en el período.

## 19.0.1.10.1 — 2026-11-05

**Corregido**
- **La orden de saldos cuenta como merma de su tela.** Un baño sin primera
  ni FE sale en una orden de saldos (`quimibond_rollos_bitacora` 3.2.0) cuyo
  producto es el propio saldo; `_saldos_clasificacion` agrupaba por ese
  producto, que no tiene ficha, y descartaba la merma, así que el rendimiento
  de la tela salía alto (prueba en main: 1.0 en vez de ≈ 0.50 en un lote con
  un baño de saldos). Ahora la tela es la del acabado en kg que consume la
  orden («I» + tela → tela en metros).

## 19.0.1.10.0 — 2026-11-03

**Agregado**
- **Saldos de la clasificación como merma de la tela** (Dirección General
  2026-11-03; diseño `docs/superpowers/specs/2026-11-03-inspeccion-clasificacion-rollos-design.md`).
  Segundas y desperdicio se venden en kg: en el flujo nuevo la clasificación
  final los saca como subproducto de saldo (`SALDO DE TELA TEJIDO`,
  `SALDO TEJIDO D`; parámetro `saldos_clasificacion`). Lo que entra de esos
  productos a una ubicación de merma desde una orden de clasificación
  (`tipos_clasificacion`) cuenta como merma de la tela de la orden, en su
  unidad con la ficha de acabado (kg ÷ kg por metro), en el rendimiento y en
  la primera para planear (por lote). El saldo no forma rendimiento propio.
  Sin ficha no se convierte.
- **La clasificación sin operaciones no carga horas.** Inspección corta,
  pesa, clasifica y etiqueta en la orden en kg y la orden en metros se
  registra sola (una sola estación, Dirección General 2026-11-03): la tela en
  metros de la clasificación ya no espera inspección y empaque por su código
  (`DRIVERS_CLASIFICACION` vacío) ni toma horas de ficha, hermanos o promedios
  si su lista no tiene operaciones. Las horas de inspección siguen en la orden
  en kg, una sola vez.

## 19.0.1.9.0 — 2026-11-03

**Agregado**
- **Primera para planear por tela** (`qb.producto.rendimiento.rendimiento_plan`,
  `plan_fuente`, `plan_lotes`; Dirección General 2026-11-03). Planeación pide
  los metros que necesita la venta y deben llegar completos, sin promedios y
  sin esperar a terminar para mandar otra orden en kg. El valor es el % de
  primera que alcanzan **9 de cada 10 lotes** de la tela, de sus propios lotes
  de los últimos 12 meses (`medir_lotes`, mismos filtros que el rendimiento):
  - lote = lote de teñido en la ruta vieja («20361 J2») o la orden de cada
    rollo en el flujo en kg («<orden>-0001» sin su número de rollo);
  - lotes con menos de `rendimiento_plan_min_lote` unidades (500) no cuentan;
  - con menos de `rendimiento_plan_min_lotes` lotes (8), el valor de planta
    (la misma cobertura sobre todos los lotes); manual vigente manda;
  - cobertura en `rendimiento_plan_cobertura` (0.90; entre 0.5 y 1).
  Se recalcula con el rendimiento (cron y botón). `plan_para(product)` lo da a
  las fichas; sin fila devuelve 1.0 (sin dato no se infla la orden).
- La validación `conversion_clasificacion` espera en la lista de clasificación
  final 1 ÷ (rendimiento de la ficha × primera para planear).

**Sin cambio en el costo**: el costeo sigue con 1 ÷ rendimiento de la ficha y
el rendimiento del total de metros. El sobrante de primera entra a existencia
y la siguiente orden de la tela lo descuenta.

## 19.0.1.8.0 — 2026-11-03

**Agregado**
- **Centro con «Tarifa fija de» otro centro** (`qb.centro.tarifa_de_id`;
  Dirección General 2026-11-03). Las abridoras estaban en Acabado con la
  tarifa de rama: $340/h de fijo más $1,358/h de energía, que es el gas de
  las ramas repartido entre las horas de rama. Con las listas en kg del flujo
  nuevo (devanado → tintorería → abridora → rama → inspección), la abridora
  pagaba esa energía otra vez. Un centro dependiente:
  - no junta gasto propio: lo que traiga su clasificación va al otro centro;
    tampoco entra a los repartos de nómina, indirectos ni sin centro;
  - su tarifa fija es la del otro centro y su tarifa variable es 0;
  - sus horas no entran a la tarifa variable del otro (la energía se reparte
    entre las horas de rama) y sí absorben su tarifa fija: cuentan para la
    capacidad superada y no son ociosidad;
  - con calendario, la capacidad normal del otro suma la del dependiente (el
    fijo es de todas sus máquinas); la capturada se entiende como la del
    grupo;
  - la compuerta de cierre no le pide horas normales ni reales.
  Las horas por producto no cambian: salen igual de las órdenes de trabajo,
  la receta o la ficha de las máquinas del centro dependiente.
- Prueba `test_centro_con_tarifa_fija_de_otro`.

**Para activarlo en la base** (configuración, no código): crear el centro
directo «Abridoras» (driver *m_velocidad*) con ABRIDORA 1-4, *Tarifa fija de*
= Acabado, y quitar esas máquinas de Acabado; recalcular el período.

## 19.0.1.7.0 — 2026-10-30

El costeo cuadra con el **flujo de tela en dos niveles** (diseño técnico
v5.4; fichas 2.22.0, `quimibond_tintoreria_dosificacion` y
`quimibond_tintoreria_programacion`): pedido en metros → clasificación final
(lista «B», en m) → por MTO la orden en kg (lista «A», «I» + código: crudo
× factor, químicos dosificados, devanado → tintorería → abridora → rama →
inspección). Decisiones de Dirección del 2026-10-30: kg por metro = 1 ÷
rendimiento de la ficha de acabado; las devanadoras son de tintorería.

**Cambiado**
- **Receta vigente** (`_bom_vigente`): la del flujo nuevo (tipo de operación
  en `tipos_flujo_nuevo`, 409/410/411) y, entre las demás, la de menor
  secuencia, como la escoge Odoo. Antes era la de más cantidad producida en
  90 días, que seguía siendo la vieja en metros. La usan horas, MP, la
  validación y el cotizador. `receta_ventana_dias` queda sin uso.
- **Estándar de una operación como Odoo** (`_minutos_operacion`):
  (preparación + limpieza + tiempo del ciclo) ÷ unidades por ciclo
  (`mrp.workcenter.capacity` del producto; sin capacidad, la cantidad de la
  lista) ÷ eficiencia del centro de trabajo. **Tintorería por baño**: tiempo
  de ciclo de la ficha (h) > minutos de la fórmula de la lista en ese jet
  (`tintoreria.formula.tiempo`) > operación, entre los kg por baño
  (capacidad del centro de trabajo > kg por carga de la ficha del jet > kg
  por carga del centro de costo). Antes: 210 min por baño en una lista de
  1 kg = 210 min por kg. Ojo: ahora también divide entre la eficiencia; un
  centro de trabajo al 50 % duplica sus horas estándar.
- Driver `kg_ciclo` sin operación en la receta: baño por jet (ficha >
  fórmula) entre los kg por baño; horas/kg por carga del centro solo al final.
- **Etapas**: la tela en proceso en kg («I» + código, en kg) pasa por
  tintorería (con devanado), acabado e inspección; la tela en metros que
  sale de la clasificación final, solo por inspección y empaque. **La
  operación real de la lista manda**: con operaciones en la receta vigente,
  un centro sin ninguna no le carga horas propias al producto (ni medidas,
  ni de ficha, ni hermano), así la rama medida en la ruta vieja no se suma a
  la que hereda de la tela en kg. Un «I…» que no va en kg es importado.
- **Conversión una sola vez**: en la clasificación final la tela en kg se
  consume a 1 ÷ rendimiento de la ficha (`_qty_linea`, horas heredadas y MP),
  aunque la lista diga otra cosa; `qb.producto.kg` fuente «ficha» da ese mismo
  número, en la unidad del producto (antes no convertía yardas). La herencia
  de horas respeta la unidad de la línea.
- **Merma una sola vez**: la tela en proceso en kg no se divide entre el
  rendimiento (fuente «semielaborado»): su merma de proceso ya va en el
  factor del crudo de la lista A. El rendimiento vendible no cuenta lo que
  sale de la orden en kg (`tipos_kg`, 410) ni la tela en kg, aunque caiga en
  una ubicación de primera o de merma.
- **Horas reales del período** (`qb.centro.horas_reales`): por orden de
  fabricación, órdenes de trabajo si las tiene; si no, el estándar de su
  receta × producido y, sin operación en el centro, las horas propias del
  producto × producido. Fuentes nuevas «mixta» y «producto». Con el primer
  mes del flujo en kg (pocas órdenes de trabajo) la energía de tintorería y
  acabado entra a la tarifa. `horas_reales_completar = 0` vuelve a lo
  anterior.

**Nuevo**
- `qb.centro.banda`: banda de las horas medidas **por unidad del producto
  de la orden** (kg/h, m/h) o en **horas por orden** (tintorería: cada orden
  programada es un baño). Sin filas, la velocidad mínima y máxima del centro
  como antes. La usan `_medido`, los promedios y «Órdenes con tiempo fuera
  de rango» (columna «Banda en»). La banda se ve en la ficha del centro.
- Validación `conversion_clasificacion`: la lista de clasificación consume
  la tela en kg a un kg/m que se aleja más de `conversion_tolerancia_pct`
  (0.5 %) del de la ficha. Odoo capitaliza con la lista; el costeo, con la
  ficha.
- `qb.periodo.conciliacion_mano_de_obra()`: por centro, horas de órdenes de
  trabajo × costo por hora con que Odoo capitalizó contra horas × tarifa del
  período; cada orden de trabajo una vez.
- Parámetros `tipos_flujo_nuevo`, `tipos_clasificacion`, `tipos_kg`,
  `conversion_tolerancia_pct`, `horas_reales_completar`.

**Pruebas**: `tests/test_flujo_kg.py` (piloto WJ053Q22JNT160: lista vieja con
más historia no elegida, tintorería 210 min ÷ 600 kg, metros = 0.0848 kg/m ×
horas por kg, merma y conversión una vez, rendimiento solo desde la
clasificación, validación 0.0885 contra 0.0848, horas reales mixtas,
conciliación, banda por baño). Ajustadas a la eficiencia del centro de
trabajo: `test_horas`, `test_periodo`, `test_costo`.

## 19.0.1.6.4 — 2026-10-27

**Corregido**
- Las horas de acabado por ficha técnica (`_ficha_procesos`) también leen
  los procesos con el código en kg (`I` + código de la tela acabada, DAT
  P-D02-01): desde que la producción va en kg hasta la Clasificación final,
  los procesos de rama, abridora y devanadora pasan al «I…» y la tela
  acabada en metros seguía buscándolos por su propio código. Sin esto,
  perdía la velocidad del artículo y caía a la del centro.

## 19.0.1.6.3 — 2026-10-26

**Corregido**
- «Tarifas publicadas a Odoo» (`models/periodo.py`) salía en el chatter con
  las etiquetas `<br/>` a la vista: Odoo 19 escapa el `body` de
  `message_post` cuando es `str`. Ahora va como `Markup` y los renglones se
  escapan.

## 19.0.1.6.2 — 2026-10-22

Retiro de `qb_capacidad_costeo` (desinstalado en producción el 2026-10-22):

- Fuera los importadores del módulo anterior: `importar_clasificacion_legada`
  (y su mapa `_LEGADO`), `qb.producto.kg.importar_legados` y
  `qb.producto.rendimiento.importar_manuales_legados`, y sus llamadas en el
  `post_init_hook` y en las migraciones 1.0.1, 1.2.0 y 1.3.0 (ya corridas en
  producción; el resto de lo que hacen se queda). Leían tablas que ya no
  existen.
- Lo importado se queda: cuentas con nota «importada de qb_capacidad_costeo»,
  pesos con fuente «legado» y rendimientos manuales.
- Sin cambio de comportamiento.

## 19.0.1.6.1 — 2026-10-22

- **Los crons «calcular mes anterior y mes en curso» y «avisar cuentas sin
  clasificar» fallaban desde que se instaló el módulo** y Odoo los apagó solo
  el 2026-10-15. Recorrían todas las compañías: la primera sin centros
  tumbaba el cálculo («No hay centros directos configurados») antes de llegar
  a Quimibond, y el aviso de cuentas se caía con las cuentas compartidas que
  no tienen código en otra compañía. Ahora los dos recorren solo las
  compañías con algún centro directo (`qb.centro.companias_con_costeo`), y el
  aviso usa el nombre de la cuenta cuando no hay código.

## 19.0.1.6.0 — 2026-10-16

Lo que todavía hacía el módulo anterior (`qb_capacidad_costeo`), con el costo
de este módulo, para poder retirarlo (decisión de Dirección 2026-10-16):

- **Rentabilidad por cliente y por producto, 12 meses** (`qb.rentabilidad.cliente`,
  `qb.rentabilidad.producto`; Costos → Rentabilidad). Vistas SQL en vivo:
  facturado (mismas facturas que el costeo) contra contribución (costo
  variable), margen bruto (costo vendible, con la merma pagada) y margen
  neto (− op % del período). Cada mes usa el costo de su período o, si no se
  costeó, el del último período costeado del producto (`mismo_mes_pct`).
  Lo vendido sin costo no entra al margen: `cobertura_pct` lo mide y abajo de
  80 % el semáforo dice «sin costo» en vez de dar verde.
- **Órdenes con tiempo fuera de rango** (`qb.ot.excepcion`): las órdenes de
  trabajo de 90 días cuyas unidades por hora salen de la banda del centro
  (las mismas que `_medido` descarta), con las horas de más o de menos.
- La carga por centro ya estaba en las tarifas del período (horas normales
  contra reales); la señal «familia saturada» de la memoria la lee de ahí.

## 19.0.1.5.0 — 2026-10-16

- **Horas de acabado desde la ficha técnica** (fuente `ficha`, calidad
  alta): si `quimibond_ficha_tecnica_tela` está instalado, las horas de un
  centro salen de la velocidad del artículo en sus máquinas (procesos por
  artículo; las velocidades de las ramas 1, 2 y 3 que dio Producción el
  2026-10-14): 1 ÷ (m/min × 60 × (1 − merma %)) por metro, promedio de
  horas por metro si corre en varias ramas. Va después del estándar de la
  receta y antes de hermano/galga/promedio/configuración del centro, que
  antes daban esas horas (fuente `driver`, calidad baja, la velocidad
  promedio de la rama para todas las telas). Que el proceso exista también
  dice que el artículo pasa por la rama: las entretelas con velocidad en una
  rama empiezan a cargar horas de acabado. Un proceso sin velocidad no
  cuenta. Sin el módulo de fichas no cambia nada.
- **Corrige el peso por código de los productos en m²**: el código da el
  gramaje (g/m²) y el ancho; a un producto vendido en m² se le multiplicaba
  también el ancho (WJ045Q22JNT160M2 pesaba 0.072 kg/m² en vez de 0.045).
  Ahora en m² pesa solo el gramaje; en yardas, el peso por metro × 0.9144;
  en piezas, sin peso por código (antes recibía el de un metro).
- Para que se vea en el costo: recalcular horas, pesos y el período.

## 19.0.1.4.0 — 2026-10-08

- Fuente de horas `pesaje` (calidad alta) y gancho `_fuentes_externas` en
  `qb.producto.horas.recalcular`: un módulo que mida mejor que las órdenes
  de trabajo (el pesaje rollo por rollo de `qb_tejido_ritmo`) entrega horas
  por unidad que mandan sobre `medido` y por debajo de `manual`. Sin ese
  módulo no cambia nada.

## 19.0.1.3.1 — 2026-10-08

- **Corrige: ninguna orden de trabajo contaba como «medido».** En
  `_medido` (y en `_promedios_centro`) los campos del centro
  (`velocidad_min/max`) se leían **entre** `cr.execute()` y `fetchall()`;
  cuando el centro no está en caché (en producción llega de un `search`),
  ese acceso dispara un SELECT del ORM en el mismo cursor y se pierde el
  resultado de la consulta. Por eso tejido tenía 66,863 h de órdenes en 12
  meses y 0 productos medidos: todo salía «estándar» o «galga». Las pruebas
  no lo veían porque sus centros ya estaban en caché. Ahora los campos se
  leen antes de la consulta, y los demás `execute` del módulo recogen su
  resultado de inmediato. Tras la migración, los crudos con órdenes salen
  «medido» con su velocidad real.
- **Horas por configuración del centro** (fuente `driver`, calidad baja):
  cuando un centro directo no tiene órdenes de trabajo ni operación en la
  receta, las horas salen de lo que dice el centro: `m_velocidad` = 1 ÷
  velocidad de rama (productos en metros), `kg_ciclo` = horas por carga ÷
  kg por carga (productos en kg; campo nuevo `horas_por_carga`),
  `fijo_unidad` = horas fijas por unidad. Hasta ahora esos campos existían
  pero no se usaban, y tintorería, acabado, entretelas e inspección no
  cargaban nada al producto: septiembre salió con 39 % de margen neto
  porque ~$3.9 M/mes de esos centros no llegaban a ningún producto.
- **Calidad honesta**: un producto cuya receta pasa por un centro sin horas
  (por la etapa de su código y la de sus componentes: H tejido, I
  tintorería, J acabado; los importados no aportan etapa) sale con calidad
  **baja** y `calidad_detalle` dice «sin horas en Acabado, …», aunque el
  tejido esté medido. Antes decía «alta» con el costo incompleto. El
  detalle también distingue «heredadas» de «ninguna».
- `qb.producto.horas.diagnostico_medido(product_id, centro_id)` (MCP):
  ventana, máquinas, banda y lo que ve la consulta de órdenes para un
  producto. Para revisar por qué en producción ningún producto sale
  «medido» aunque tejido tenga 414 órdenes en 12 meses.
- Migración: recalcula horas y los costos de los períodos en borrador.

## 19.0.1.3.0 — 2026-10-06

- `qb.costo.unitario` + `qb.costo.unitario.centro`: la fórmula única del
  costeo v2 por producto y período: MP al corte + Σ horas × tarifa del
  centro (fija + variable), variable, producción, vendible (÷ rendimiento),
  operación (% de ventas), total, pisos con capacidad ociosa y lleno,
  semáforo, márgenes de contribución / bruto / neto, calidad (la peor de
  horas, MP, validaciones) y totales del mes (unitario × cantidad vendida).
  Ventas del mes desde las facturas (dedup del triplete, divisa dominante
  y TC efectivo), como el módulo anterior. Los nombres evitan los del
  módulo anterior (`qb.costo.producto`, `qb.producto.peso`): dos módulos
  no pueden definir el mismo modelo mientras convivan.
- `qb.producto.kg`: kg por unidad con precedencia pesaje > manual > ficha
  técnica de Consolti > legado > kg > nomenclatura (estimado). Importa los
  pesos medidos del módulo anterior.
- `qb.periodo`: botón «Calcular costos» (recalcula horas, MP, rendimiento
  y peso y luego el costo por producto), resumen (ventas, costo, margen
  neto, % de ventas con dato de calidad alta = CO-04) y pestaña con las
  filas; la compuerta de cierre exige el costo calculado. El cron diario
  también calcula los costos.
- Menú Manufactura → Costos → Costo por producto (lista, pivote, ficha).

## 19.0.1.2.0 — 2026-10-06

- `qb.producto.mp`: materia prima por unidad explotando la receta vigente
  hasta las hojas compradas; precio de hoja = última compra confirmada
  conocida al corte del período (moneda de la compañía, unidad del
  producto; sin compras antes del corte, la primera conocida; sin compras,
  el costo promedio acotado a 0). Marca `dudosa` cuando una hoja o receta
  de la explosión tiene una validación abierta. `mp_para(product, cutoff)`
  para el costeo de períodos y el cotizador.
- `qb.producto.rendimiento`: rendimiento vendible desde los movimientos de
  almacén (reglas del módulo anterior: líneas de movimiento, PQ ÷ PQ +
  merma, orígenes de producción, tipos excluidos, ventana de 12 meses,
  umbral de unidades → tasa de planta), con captura manual con motivo y
  vigencia. Importa los rendimientos capturados en `qb.producto.peso` del
  módulo anterior.
- Menús en Datos del producto; crons semanales; parámetros de ubicaciones
  de calidad y umbral.

## 19.0.1.1.0 — 2026-10-06

- `qb.producto.horas`: horas por unidad de cada producto fabricado en cada
  centro directo, con fuente y calidad: `manual` (con motivo y vigencia),
  `medido` (órdenes de trabajo de 12 meses dentro de la banda de velocidad
  del centro), `estandar` (operación de la receta vigente: minutos por la
  cantidad de la receta), `hermano` (misma raíz de 9 caracteres de la
  nomenclatura DAT P-D02-01), `galga` (máquinas con la etiqueta `GALGA nn`
  de la galga del código) y `estimado` (promedio del centro). Los
  semielaborados heredan hacia arriba por la receta vigente (la de más
  cantidad en 90 días). Menú Manufactura → Costos → Datos del producto →
  Horas por centro; cron semanal; recálculo manual. Parámetros
  `horas_historia_meses` y `receta_ventana_dias`.
- `qb.centro`: banda de velocidad creíble (`velocidad_min` / `velocidad_max`,
  unidades por hora) para descartar órdenes con horas mal capturadas.
- Migración: habilita el modelo en MCP y corre el primer recálculo.

## 19.0.1.0.1 — 2026-10-06

- La importación de la clasificación de `qb_capacidad_costeo` leía la vista
  `qb_costeo_cuenta_map`, que es un `_table_query` y no existe en la base:
  en producción importó 0 cuentas. Ahora lee las tablas base
  (`qb_cuenta_class_account_rel` + `qb_costeo_cuenta_class`) con la misma
  regla de precedencia del módulo anterior. Migración `post-migrate` que la
  corre; también se puede llamar por MCP (`importar_clasificacion_legada`).
- Al instalar o actualizar, habilita sus seis modelos en el servidor MCP del
  repo si está instalado (lectura, alta, cambio, métodos).
- Validador, tras la primera corrida en producción (972 hallazgos, casi todos
  ruido): la última compra se convierte bien a moneda de la compañía
  (`currency_rate` es compañía → divisa: se divide, no se multiplica) y a la
  unidad del producto; los componentes con receta propia (teñidos, crudos,
  preparaciones) no se validan por precio, su costo sale de su receta; la
  regla de colorantes mide la preparación de color por kg de tela (30 % por
  línea, 40 % en total, parámetros) y no se aplica a las preparaciones
  mismas ni a productos de categorías excluidas (`Maquila`, parámetro
  nuevo). La migración ajusta los umbrales y vuelve a correr el validador.

## 19.0.1.0.0 — 2026-10-06

Esqueleto del motor (spec `docs/superpowers/specs/2026-10-06-qb-costeo-v2-diseno.md`, Fase 1):

- `qb.centro`: centros directos e indirectos con driver de horas, centros de
  trabajo, departamentos de RH, capacidad normal (calendario × eficiencia o
  capturada con motivo) y bandera de publicación de tarifa.
- `qb.cuenta.clase`: cuenta → bucket (+ centro y %). Importa la
  clasificación de `qb_capacidad_costeo` al instalar si está en la base.
  Cron diario que avisa de cuentas sin clasificar.
- `qb.parametro`: diez parámetros sembrados con ayuda.
- `qb.periodo` + `qb.tarifa`: por centro directo, pool fijo suavizado (con su
  parte de nómina e indirectos), pool variable del mes, horas normales y
  reales (órdenes de trabajo; si no hay, estándar de la receta × producido),
  tarifa fija + variable, capacidad ociosa (IAS 2), % de operación.
  Compuerta de cierre (calculado, horas en todos los centros, sin gasto sin
  clasificar, sin validaciones abiertas en los productos principales).
  Al cerrar, publica la tarifa en `mrp.workcenter.costs_hour`.
- `qb.producto.validacion`: reglas `precio_cero`, `precio_fuera_banda`,
  `receta_implausible` (colorantes y auxiliares por línea y en total); se
  cierran solas al corregir y se aceptan con motivo. Cron semanal.
- Menú Manufactura → Costos. 12 pruebas.
