# qb_costeo — Costeo Quimibond (segunda generación)

Motor de costeo que sustituyó a `qb_capacidad_costeo` (desinstalado y retirado
del repo el 2026-10-22). Diseño completo en
`docs/superpowers/specs/2026-10-06-qb-costeo-v2-diseno.md`. Esta es la
**Fase 1**: tarifas por centro, períodos con compuerta y validación de datos.
El costo por producto, la conciliación y el cotizador llegan en las versiones
siguientes; mientras, corre en paralelo con el módulo anterior sobre la misma
base.

## La idea

> El módulo calcula la tarifa ($/h) de cada centro a partir del mayor y de la
> capacidad normal; Odoo la aplica en las órdenes; el módulo solo agrega lo
> que Odoo no ve.

Por cada centro directo y período:

```
pool_fijo     = fijo del centro en el mayor (suavizado N meses)
                + su parte de la nómina de fábrica (por sueldos de RH)
                + su parte de los centros indirectos (por horas, nómina o partes iguales)
pool_variable = energía y consumibles del centro (mes real)
tarifa_fija   = pool_fijo ÷ horas normales        (calendario × eficiencia, o capturada con motivo)
tarifa_var    = pool_variable ÷ horas reales      (por orden: sus órdenes de trabajo; sin ellas, estándar de la receta × producido)
tarifa        = tarifa_fija + tarifa_var
ociosidad     = pool_fijo − tarifa_fija × horas reales       → al resultado del mes (IAS 2)
op_pct        = administración y ventas ÷ costo vendible de lo vendido (12 meses; 1.19.0)
```

Al **cerrar** el período, la tarifa se escribe en «Costo por hora» de los
centros de trabajo marcados con *Publicar tarifa*. Odoo costea con ella las
órdenes del mes siguiente.

## Compuerta de cierre

Un período no cierra si:

- no se ha calculado;
- algún centro directo no tiene horas normales o no tuvo horas reales ni
  estándar en el mes;
- hay más de la tolerancia en cuentas de resultados sin clasificar;
- algún producto de los N principales del mes (por venta) tiene una
  validación abierta.

Las razones se ven en el formulario («Qué impide cerrar»). Reabrir exige
motivo y queda en el chatter.

## Validaciones

`qb.producto.validacion` corre semanalmente (y a mano en Configuración →
*Validar recetas y precios ahora*) sobre los productos con receta activa:

| Regla | Dispara cuando |
|---|---|
| `precio_cero` | un componente con unidad de peso cuesta 0 (el agua se excluye) |
| `precio_fuera_banda` | el costo promedio se aleja más del % de banda de la última compra |
| `receta_implausible` | una línea de colorante/auxiliar pasa del % máximo del peso, o todas juntas pasan del total |

Una fila se cierra sola cuando deja de disparar, se acepta con motivo, y se
reabre si el valor cambia más de 10 %.

## Horas y peso por producto

`qb.producto.horas` dice cuántas horas de cada centro consume una unidad y
de dónde sale el número (orden de preferencia en `models/horas.py`): manual,
pesaje, órdenes de trabajo, estándar de la receta, **ficha técnica**,
hermano, galga, promedio del centro y configuración del centro. La fuente
«ficha técnica» (1.5.0) lee los procesos por artículo de
`quimibond_ficha_tecnica_tela` si está instalado: la velocidad de cada tela
en cada máquina del centro (m/min × 60, con merma), promedio de horas por
metro si corre en varias; cuenta como calidad alta y también dice que el
artículo pasa por ese centro. Un proceso sin velocidad no cuenta.

`qb.producto.kg` convierte metros en kilos: pesaje, manual, ficha de
acabado, legado, «se vende en kg» y, al final, el código (gramaje × ancho
por metro lineal, convertido a yardas si el producto va en yardas; solo el
gramaje si va en m²; sin peso si va en piezas).

## Flujo de tela en dos niveles (1.7.0)

Desde el diseño técnico v5.4 la tela se fabrica en dos órdenes:

```
pedido en m ─► CLASIFICACIÓN FINAL (lista «B», m; tipo 409 o 411)
                 consume IWJ053Q22JNT160 a 1 ÷ rendimiento de la ficha (0.0848 kg/m)
                 operación CLASIFICACION en EMPAQUE
               └─► por MTO: ORDEN EN KG (lista «A», «I» + código, kg; tipo 410)
                     crudo × 1.113 (merma de proceso), engomado, químicos dosificados
                     DEVANADORA → TINTORERÍA (por baño) → ABRIDORA → RAMA → INSPECCIÓN
```

**Qué receta usa el costeo.** La del flujo nuevo (tipo de operación en
`tipos_flujo_nuevo`) y, entre las demás, la de menor secuencia, como Odoo.
La lista vieja en metros con años de historia ya no se escoge por tener más
órdenes: la historia sirve para las horas medidas.

**Horas.** Cada operación se calcula como Odoo: (preparación + limpieza +
tiempo) ÷ unidades por ciclo ÷ eficiencia. Devanado, abridora, rama e
inspección van en min/kg con capacidad 1. La tintorería va **por baño**:
tiempo de ciclo de la ficha > minutos de la fórmula en ese jet > operación de
la lista, entre los kg por baño del jet para ese producto
(`mrp.workcenter.capacity`, p. ej. 600 kg en TINTORERIA 1): 210 min ÷ 600 kg
= 0.00583 h/kg. Es el costo estándar a baño lleno; un baño a medio llenar
cuesta más en las órdenes reales (lo dice la conciliación). La tela en kg
carga tintorería (con devanado), acabado e inspección; la de metros solo su
clasificación, y hereda lo demás × 0.0848 kg/m. Con operaciones en la receta
vigente, un centro sin ninguna no le carga horas propias al producto: así la
rama medida en la ruta vieja no se suma a la que hereda de la tela en kg.

**Qué pérdida va en cada lugar (una sola vez):**

| Pérdida | Dónde va | Quién la captura |
|---|---|---|
| Merma de proceso (crudo → tela en kg: devanado, teñido, rama, orillas) | Factor del crudo en la lista A (1.113 kg de crudo por kg) | Ingeniería en la lista |
| Conversión kg → m de la tela acabada | 1 ÷ rendimiento de la ficha de acabado (1000 ÷ g/m² ÷ ancho m); el costeo usa la ficha aunque la lista B diga otra cosa, y la validación `conversion_clasificacion` avisa si se aleja más de 0.5 % | Ficha técnica de acabado |
| Segundas, FE y desperdicio de la clasificación | `rendimiento` de la tela en metros: (primera + FE que se recupera) ÷ lo que sale a primera + merma (`vendible = producción ÷ rendimiento`). Desde 1.10.0, segundas y desperdicio que salen como saldo en kg cuentan en metros con la ficha | Movimientos de la clasificación |
| FE que se vende (1.24.0) | No es merma: la parte de la FE que en la ventana salió de su ubicación (`calidad_locs_fe`) a un cliente o a una orden de conversión o cambio de artículo que no produce saldo (`fe_tipos_conversion`) cuenta como vendible. Por tela con historia propia; si no, la de planta. Tope de 1 | Movimientos de salida de la ubicación de FE |
| Tela en kg («I» + código) y artículos reetiquetados (1.24.0) | El rendimiento de su tela (fuente «El de su tela»): la tela en kg se vende en kg convertida de metros de primera, y un artículo cuya única receta es de reetiquetado con un solo componente (X140NT165 ← XJ140Q21JNT165) no se clasifica. Manda lo capturado en el artículo, y su propia historia si clasifica más que la tela. Sin tela medida, la tela en kg queda en 1 («semielaborado»). La capa valúa la existencia en kg sin merma | Rendimiento de la tela |

Lo que sale de la orden en kg (`tipos_kg`) no cuenta para el rendimiento
vendible aunque caiga en una ubicación de primera.

**Primera para planear (1.9.0).** El costo usa lo esperado (rendimiento del
total de metros); para que la venta llegue completa, la lista B pide los kg
con la primera que alcanzan 9 de cada 10 lotes de la tela
(`rendimiento_plan`): kg por metro = 1 ÷ (rendimiento de la ficha × primera
para planear). La validación `conversion_clasificacion` espera ese valor; el
costo no cambia. El sobrante de primera entra a existencia y la siguiente
orden de la tela lo descuenta. Parámetros: `rendimiento_plan_cobertura`
(0.90), `rendimiento_plan_min_lotes` (8), `rendimiento_plan_min_lote` (500).

**Lotes accidentados (1.17.0).** Un lote con menos de
`rendimiento_plan_accidente` (0.75) × la mediana de su tela es accidentado
(casi todo a FE, Segunda o Desperdicio): no entra al percentil, porque
inflaría todas las órdenes por unos cuantos lotes caídos, y se cubre con la
primera en existencia o con un baño complementario. Si más de
`rendimiento_plan_accidentes_max` (10 %) de los lotes de la tela son
accidentados, la fila queda en «Revisar primera para planear» para
Ingeniería. La primera para planear tiene su propia captura (motivo y
vigencia); el «Rendimiento capturado» es solo del costeo.

**Horas reales del período.** Por orden de fabricación: sus órdenes de
trabajo en el centro; una orden sin ellas aporta el estándar de su receta ×
producido (o, si su receta no pasa por el centro, las horas del producto ×
producido). Así la energía de tintorería y acabado entra a la tarifa aunque
el primer mes casi no haya órdenes de trabajo (`horas_reales_completar`).

**Bandas.** `qb.centro.banda`: una por unidad del producto de la orden
(kg/h para la tela en kg, m/h para la ruta vieja) o en horas por orden (en
tintorería cada orden programada es un baño). Sin filas, la velocidad mínima
y máxima del centro.

**Lo que Odoo capitaliza.** Odoo carga a cada orden la duración real de sus
órdenes de trabajo × el costo por hora del centro de trabajo, que es la
tarifa que el período publica al cerrar (*Publicar tarifa* en los cinco
directos). La orden en kg y la de clasificación tienen órdenes de trabajo
distintas, así que la mano de obra no se suma dos veces: la de metros recibe
la de kg dentro del costo del componente. `qb.periodo.conciliacion_mano_de_obra()`
compara, por centro, lo capitalizado contra horas × tarifa del período.

## Rentabilidad y órdenes fuera de rango (1.6.0)

Costos → Rentabilidad: **por cliente** y **por producto** (12 meses de
facturas contra el costo de cada mes; cobertura, costo del mismo mes y
calidad del costo a la vista) y **órdenes con tiempo fuera de rango** (la
banda de velocidad del centro, por unidad desde 1.7.0). Sustituyen a los reportes del módulo
anterior; las señales `cliente_pierde`, `producto_pierde`,
`tiempos_excepcion`, `familia_saturada` y `cotizacion_bajo_costo` de
`quimibond_intelligence` los leen.

## Capa de absorción (1.11.0, en neto desde 1.11.1)

Mientras solo Tejido tenga costo por hora en sus centros de trabajo, el costo
unitario de Odoo no trae la conversión de Tintorería, Rama, Acabado,
Inspección y los demás centros. La capa mide, al cierre del mes, cuánta
conversión le falta al inventario:

```
por producto:   valor_completo = existencia × costo vendible del módulo (producción ÷ rendimiento)
                faltante       = valor_completo − valor en Odoo
                tope           = existencia × fabricación del módulo ÷ rendimiento
por categoría:  capitalizable  = Σ faltante acotado entre 0 y Σ tope
```

- **En neto por categoría** (1.11.1): lo que les falta a unos productos se
  compensa con lo que otros ya traen de más en Odoo. Sumar solo los
  faltantes infla la capa.
- **Con merma** (1.11.1): el costo de Odoo de la unidad buena trae la merma;
  por eso se compara contra el costo vendible y no contra el de producción.
- El tope en la conversión evita capitalizar como conversión una diferencia
  de precio de la materia prima.
- **Sin medir**: lo que no tiene costo del módulo, o al que el módulo no le
  calcula fabricación (hoy los no tejidos), queda fuera del neto y se reporta
  con su valor en Odoo en «Inventario sin medir».
- Entra el inventario de `capa_categorias` (Producto Terminado y Producto en
  Proceso) menos lo que contiene una palabra de `capa_excluir_categorias`
  (Importado, Importación, Subproducto).
- **El total es el saldo que debe tener la cuenta de conversión
  capitalizada** al cierre del mes. El módulo no crea el asiento: cada mes
  Contabilidad registra la diferencia contra el saldo anterior. Sustituye a la
  CAPA calculada sobre lo vendido.
- Botón «Calcular capa de absorción» en el período (costos ya calculados);
  Costos → Capa de absorción (por categoría) y … por producto. Se puede
  recalcular con el período cerrado.

Cuando Tintorería, Rama, Acabado e Inspección tengan tarifa publicada en sus
centros de trabajo, Odoo absorbe la conversión en cada orden y la capa tiende
a cero.

## Horas reales desde y operación del año (1.13.0)

- **Horas reales desde** (ficha del centro, solo centros por horas): las
  órdenes de trabajo de Tejido traen tiempo capturado desde mayo de 2026; antes
  se cerraban con el tiempo teórico. Con la fecha puesta y los «Tipos de
  operación que produce», las horas de un mes anterior son lo producido × las
  horas por unidad medidas desde la fecha.
- **% de operación del año**: `suavizado_operacion_anio` = 1 promedia
  administración y ventas ÷ ventas desde enero del año del período.

## Absorción por unidad producida (1.12.0)

Los centros de trabajo solo se usan de verdad en Tejido. En los demás
departamentos, repartir por horas estándar deja gasto fuera del producto, y
donde no hay horas (Entretelas, Inspección) lo manda todo a ociosidad. Cada
centro directo escoge «Cómo absorbe el gasto»:

```
por horas    tarifa = pool ÷ horas            (Tejido: horas reales)
por unidad   tarifa = pool ÷ kg o m producidos (Tintorería, Acabado, Entretelas, Inspección)
```

- **Producción del centro**: lo terminado en las órdenes de fabricación de sus
  «Tipos de operación que produce» (todos en la misma unidad). Inspección no
  tiene órdenes propias: usa los tipos de Acabado.
- **Capacidad normal**: promedio mensual de producción de los últimos
  `absorcion_unidad_meses` (12). Tarifa fija = gasto promedio ÷ producción
  promedio; un mes flojo deja ociosidad, uno bueno absorbe todo.
- **Por producto**: el que sale de esos tipos carga 1 unidad; lo demás la
  hereda por receta (los kg teñidos que lleva un metro de tela, los metros
  acabados que lleva una entretela).
- **Reparto del gasto común**: con centros por unidad, lo que no trae centro y
  los indirectos con llave «horas» se reparten por nómina directa.
- La tarifa por unidad no se publica como costo por hora.

## Energía por metro producido (1.18.0)

La energía no va a un centro por porcentaje: se reparte por metro, como la
hoja «Resultados de Mantenimiento». En Configuración → Clasificación de
cuentas, una cuenta de energía con «Reparto: Por metros producidos» lleva una
fila por centro que la paga (todos deben absorber por unidad producida):

| Cuenta | Centros | $/m |
|---|---|---|
| 504.01.0002 Energéticos (luz) | Acabado y Entretelas | luz ÷ metros de los dos |
| 504.01.0003 Gas | Acabado | gas ÷ metros de Acabado |
| 504.01.0004 Agua | Acabado | agua ÷ metros de Acabado (la entretela es seca) |

El $/m sale del mayor y de las órdenes de fabricación hechas de los tipos de
operación de cada centro, en los últimos `energia_metros_meses` meses; cada
centro carga $/m × sus metros del mes en su pool variable. La fuente queda en
Costos → Energía por metro (y en la pestaña del período), con botones a los
apuntes y a las órdenes. Tejido y Tintorería ya no cargan energía: va dentro
del metro acabado. Cambiar quién paga una cuenta es editar sus filas, sin
código.

## Energía por kilo y Acabado por tiempo de rama (1.23.0)

El metro parejo le carga de más a la tela ligera: seca menos agua y corre más
rápido en la rama que una pesada, y pagaba lo mismo por metro. Dos palancas,
las dos de configuración:

- **Reparto: Por kilos producidos** en una cuenta de energía. Factor = gasto
  de la ventana ÷ kilos producidos por el centro (metros de sus órdenes × peso
  de cada producto). El producto carga factor × sus kg por unidad, directo
  (columna «Energía por kilo» del desglose), sin pasar por el pool variable.
  Sin peso no carga y el costo queda en calidad baja.
- **Acabado «Por horas estándar de lo producido»**: el gasto fijo se reparte
  por horas de rama. Las horas de cada artículo salen de su operación en la
  receta o, si no la tiene, de la velocidad de la ficha técnica en las ramas
  del centro; sin ninguna, de un hermano o de la velocidad del centro. La luz
  por metro del centro entra a la tarifa variable por hora.

| Cuenta | Centro | Reparto |
|---|---|---|
| 504.01.0002 Luz | Acabado y Entretelas | por metros |
| 504.01.0003 Gas | Acabado | por kilos |
| 504.01.0004 Agua | Acabado | por kilos |

## Meses fuera de los promedios (1.22.0)

La capacidad normal promedia 12 meses. Un mes que no es normal (cierre de año
con ajustes, planta parada) sube o baja la tarifa de todo el año. Dirección lo
saca en Configuración de costos → **Meses fuera de los promedios**, con su
motivo. Ese mes no entra al gasto fijo, a la producción normal, a la energía
por metro ni a la operación de ningún período; el promedio se hace con los
meses que quedan de la ventana. Cada período muestra qué meses dejó fuera.
Después de cambiar la lista hay que recalcular los períodos abiertos (uno
cerrado se reabre con motivo). Diciembre de 2025 queda fuera desde la
migración (decisión de Jose del 2026-12-08).

## Avance de operaciones por producto (1.21.0)

Fabricación → Costos → **Avance de operaciones** es la lista de trabajo de
Ingeniería para poner las operaciones a todas las recetas. Una fila por
producto con receta vigente (la misma que usa el costeo):

- **Estado**: receta sin operaciones, operaciones incompletas, completa, o no
  lleva ruta (recetas de cambio de artículo, conversión de unidades y
  reproceso: parámetro `tipos_reetiquetado`).
- **Qué falta**: operación sin tiempo (calculado como lo calcula el costeo:
  en Tintorería, minutos por baño entre kg por baño), centro de trabajo que
  no pertenece a ningún centro de costo, o centro por el que el producto pasa
  según su código y que no tiene operación.
- **Qué le carga hoy el costeo** y la **peor fuente** de sus horas. La meta es
  «Estándar de la receta».
- **Producido, órdenes y venta de 12 meses**, para empezar por lo que más
  pesa. La lista abre en los pendientes con producción, de mayor a menor.

Se rehace cada noche (cron «Costeo: avance de operaciones por producto») y a
mano en Configuración de costos → «Revisar avance de operaciones ahora». Solo
lee recetas y horas: no cambia nada. Vista de tabla dinámica por tipo de
operación y estado para ver el avance por departamento.

## Hora máquina con horas estándar y variación de eficiencia (1.20.0)

Decisión de Jose (2026-12-08) para enero de 2027, cuando casi todos los
centros de trabajo estén en uso: cada proceso con máquina cobra por hora
máquina, y el producto absorbe las **horas estándar** de su ficha, no el
tiempo de reloj. Un centro se pasa así, sin código:

1. «Cómo absorbe el gasto» = «Por horas estándar de lo producido».
2. «Tipos de operación que produce» = los de sus órdenes de fabricación.
3. Horas por unidad de cada artículo en el centro (Costeo → Horas por
   producto; salen de la operación de la receta o de la ficha).
4. «Publicar tarifa a Odoo»: al cerrar el período, la tarifa $/h queda en
   «Costo por hora» de sus centros de trabajo.

El tiempo capturado en las órdenes de trabajo se compara contra el estándar
en la tarifa del período: **horas capturadas**, **eficiencia %** (estándar ÷
capturadas) y **variación de eficiencia** ((capturadas − estándar) × tarifa).
«Cerradas con tiempo teórico» cuenta las órdenes con duración igual a la
esperada: no traen tiempo medido.

## Capacidad normal y variaciones del mes (1.19.0)

Costeo por absorción a **capacidad normal** (IAS 2 ¶13): el producto lleva
la tarifa de un año normal y lo que el mes se aparta de lo normal va al
resultado del mes como variación, no al producto.

```
ventana        = los 12 meses completos que terminan en el período
                 (o en el mes anterior, si el período no ha terminado)
tarifa_fija    = gasto fijo de la ventana ÷ producción de la ventana
absorbido      = tarifa_fija × producción real del mes
var. volumen   = gasto fijo promedio − absorbido   (+ ociosidad, − produjo de más)
var. gasto     = gasto fijo real del mes − promedio (+ gastó más que su promedio)
volumen + gasto = gasto real del mes − absorbido    → el mes cuadra con el mayor
```

- Un mes recién abierto no promedia sus primeros días como si fueran el
  mes entero (`ventana_hasta` en el período).
- Un mes arriba del promedio no baja la tarifa: absorbe de más (variación de
  volumen negativa). Solo los centros con capacidad de calendario o
  capturada siguen usando la real cuando la rebasan.
- **Gasto de operación** (`operacion_base`): «costo» (por omisión) cobra a
  cada unidad administración y ventas ÷ costo vendible de lo vendido, en
  los mismos 12 meses, sobre su costo (piso lleno = vendible × (1 + op)).
  «precio» lo cobra como % del precio, como antes de 1.19.0.
- El cotizador solo usa períodos cerrados (qb_cotizador 1.9.0).

## Configuración mínima

1. **Centros** (Manufactura → Costos → Configuración): código, naturaleza,
   driver, centros de trabajo de Odoo, departamentos de RH, *Publicar tarifa*.
   *Tarifa fija de* (1.8.0): para máquinas que comparten el gasto fijo de otro
   centro pero no su energía. Caso de uso: las abridoras en un centro
   «Abridoras» con la tarifa fija de Acabado. El gasto del centro dependiente
   va al otro; su tarifa fija es la del otro y su tarifa variable es 0; sus
   horas no bajan la tarifa variable del otro y sí absorben su fijo (no son
   ociosidad). Con calendario, la capacidad normal del otro suma la suya; la
   capturada se entiende como la del grupo.
2. **Clasificación de cuentas**: cada cuenta de resultados a su bucket; las
   de fábrica con centro y %. *Cuentas sin clasificar* lista lo que falta.
3. **Parámetros**: todos traen ayuda; los defaults sirven.
4. **Períodos**: crear el mes, *Calcular*, revisar tarifas, *Cerrar*.

## Pruebas

```
docker run … odoo -i qb_costeo --test-enable --test-tags /qb_costeo
```

`tests/test_periodo.py` (reparto, capacidad, estándar sin órdenes, compuerta,
publicación, reapertura, refs excluidas, para_cotizar),
`tests/test_validacion.py` (colorante, autocierre, aceptar, precio cero y
banda) y `tests/test_flujo_kg.py` (flujo en dos niveles con el piloto
WJ053Q22JNT160).
