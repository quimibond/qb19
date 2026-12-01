# Changelog — quimibond_ficha_tecnica_tela

Una sección por versión del manifest, la más nueva arriba. Hasta 2.22.0 la historia vivía en el README (una sección
por versión); en 2.23.0 se movió aquí tal cual y el README quedó como manual de lo vigente.

**Regla (Dirección General, 2026-11-03):** main va **una sola versión arriba de producción** (rama `quimibond`). El
primer PR después de un despliegue sube la versión y abre su sección; los siguientes, mientras no se despliegue,
agregan a esa misma sección sin volver a subirla.


## 19.0.2.33.1 — 2026-12-01

- La lista en metros ya no lleva el subproducto `SALDO TEJIDO D` (desperdicio): solo el saldo de Segunda. Empaque ya no pesa
  desperdicio (junta del piloto, 26-nov-2026; de José Sacramento, fichas 2.32.2 en qbtesting); el desperdicio de tramos se registra como `DESPERDICIO TEJIDO` en
  `quimibond_rollos_bitacora` y no es subproducto de la lista en metros. Las listas ya armadas no se tocan.

## 19.0.2.33.0 — 2026-11-24

**La ficha técnica manda y la lista de materiales sale de ella, en orden (Jose, 2026-11-24: «estoy confundido de qué
se hace primero y qué después»).** Antes la ficha de acabado no tenía estado propio: la barra del producto («Lista para
activar», «Activa con pendientes») era el estado de sus listas, «Generar listas» se podía apretar con la ficha a
medias y la lista se activaba desde la lista. Ahora la ficha tiene su **estado** (`estado`, guardado), con barra de
etapas y en la cabecera solo el paso que toca:

1. **Borrador**: Ingeniería captura. Un aviso dice lo que falta para enviarla (tela, acabado en kg, crudo, peso,
   ancho, rendimiento, ruta de la familia, consumo de crudo).
2. **En revisión** («Enviar a revisión», solo con la ficha completa): genera la lista en kg y la de metros
   archivadas y la revisa. «Generar listas» solo en este estado (también el de la familia, que salta las demás).
3. **Activa** («Activar», solo sin pendientes): copia la ficha a las listas («Corregir con la ficha»), revisa y activa
   las dos. **Una lista del flujo ya no se activa a mano desde la lista** si su ficha no está activa.
4. **Obsoleta** («Marcar obsoleta»): archiva la ficha y sus listas. «Volver a borrador» la recupera.

Para cambiar una ficha activa, «Modificar» la regresa a En revisión: la lista sigue fabricando y al volver a activar
se pone al día con la ficha. En Activa y Obsoleta los datos que arman las listas (tejido, productos, peso, ancho,
rendimiento, ruta propia, consumo de crudo) quedan de solo lectura.

**Todo lo de la tela en la ficha** (Jose: «que en la ficha técnica puedas ver todo lo relacionado al producto
incluyendo las listas de materiales»): pestaña **Listas de materiales** con las dos listas dentro de la ficha
(componentes, operaciones con su tiempo contra el de la ficha y subproductos, y si están en uso o en borrador), pestaña
**Pendientes** y botones inteligentes Pendientes, Crudo y Órdenes. Las listas se ven, no se editan ahí.

**En el producto, la ficha técnica es un botón, no una pestaña** (Jose, 2026-11-24). Se quita la pestaña «Ficha
técnica» del producto (y la cabecera de la tela con su barra de etapas): queda el botón inteligente **Ficha técnica**
con el estado de la ficha, que abre la ficha de acabado, y Pendientes si los hay. En un crudo siguen «Agregar circular»,
Fichas de tejido y Telas; un producto con código de tela, acabado en kg o crudo y sin ficha muestra «Crear ficha
técnica». Los campos calculados del producto (`ft_*`) se quedan: los leen el concentrado, el SGI y las pruebas.

**Fichas por estado**: Artículos → **Fichas de acabado** (primera del menú) abre un kanban agrupado por estado, con
lista y filtros por estado. El concentrado Acabado trae el
estado de la ficha y el de las listas («Listas»).

La migración da a cada ficha el estado que ya tenía de hecho: Activa si su lista en kg del flujo está activa y con
operaciones, En revisión si la ficha está activa, Borrador si está archivada (siguen archivadas: activarlas cambiaría
la programación de Tintorería de sus productos). Pruebas: `test_ficha_estado`.

Se retira `test_tolerancias.test_03_migracion_conserva_rango`, que corría la migración de 2.29.0 (producción
ya pasó por ella: está en 2.32.1); limpieza de pruebas del build de Odoo.sh, 2026-11-24.

**Ya fabrica con otra lista** (Jose, 2026-11-30, por las 62 listas A-/B- que José Sacramento arma a mano en
qbtesting): si la tela tiene activa una lista con operaciones que no es del flujo, la ficha muestra «Fabrica con:
<lista>» con enlace y oculta «Activar» (y `action_ft_activar` lo rechaza). Así no se enciende una segunda lista ni se
le pasan los datos de la ficha encima a la A-. Al archivar esa lista vuelve el botón. Las listas viejas de un renglón
sin operaciones no cuentan (la del flujo se pone primero al activarla, como antes). Prueba: `test_07`.

## 19.0.2.32.1 — 2026-11-24

- Solo sube la versión para que main vuelva a cargar el módulo. La 2.32.0 entró a main dos veces con la misma
  versión; la segunda quitó `ft_estado_titulo` del código pero main no recargó la vista vieja, y la ficha del
  producto reventaba al actualizar cualquier módulo que la hereda (build de main del 23-nov, 23:48 UTC, al cargar
  `quimibond_ventas_presupuesto` 3.33.0). Sin cambios de código.

## 19.0.2.32.0 — 2026-11-22 (José Sacramento; en qbtesting como 2.29.1)

**Pestaña «Ficha técnica» del producto con la forma de las pantallas de Odoo (Jose, 2026-11-23: «muchos botones y no
se entiende la lógica de navegación»; una primera versión con franja de estado y renglón «Ir a:» dentro de la pestaña
no le gustó en main).** Antes eran siete botones iguales en una fila dentro de la pestaña. Ahora, como en una orden de
fabricación: **cabecera** (el formulario de producto de Odoo 19 no trae; se agrega solo para telas y crudos) con
«Corregir con la ficha» (antes «Usar los datos de la ficha»; solo si hay pendientes de tiempos, capacidad de jets o
conversión, `ft_puede_corregir`), «Revisar» y, en un crudo, «Agregar circular»; **barra de etapas** con el estado
(Sin revisar → Con pendientes → Lista para activar → Activa; «Activa con pendientes» aparece cuando lo está);
**botones inteligentes** Pendientes (con número), Ficha de acabado, Crudo y Procesos, y en un crudo Fichas de tejido y
Telas (con número); las listas, con el botón «Lista de materiales» de Odoo. **«Información general» vuelve a ser la
primera pestaña**; «Ficha técnica» va después y trae solo datos: la tela y el crudo, y sub-pestañas Pendientes (con
«Resolver», y «Usar el medido» / «Dejar el de la ficha» en el del rendimiento), Ruta y Especificación. Sin textos
grises ni avisos de colores. «Generar listas desde la ruta» queda solo en la ficha de acabado. En la ficha de acabado:
«Marcar revisado» pasa a «Dejar el de la ficha», se quita el botón «Lista de la ruta» (es una de las listas en
metros) y se agrega **«Producto»** para regresar a la tela. Mismo nombre nuevo del botón en la revisión de listas y
en la acción de la lista de materiales. Sin campos guardados nuevos ni datos que migrar. Pruebas:
`test_ficha_producto.test_10b`, `test_10c` y `test_rendimiento_real.test_08b`.

**Rama pesa dos desperdicios: Tejido y Orillas (Dirección, 2026-11-22).** Las listas en kg que genera la ficha traen
los dos subproductos en la operación de Rama, con cantidad 0: «DESPERDICIO TEJIDO» (los lienzos o tela que se elimina
durante el proceso) y «DESPERDICIO ORILLAS» (la orilla de la tela que se retira en la Rama). Antes solo traían el
primero. Si falta alguno de los dos artículos, «Generar listas» avisa cuál; la revisión de listas marca la lista en
kg que no trae alguno de los dos («Lista en kg sin desperdicio de Rama»). Pruebas `test_10` y `test_12`
actualizadas. Las listas ya cargadas se completan con «Generar listas» o a mano en la pestaña Subproductos.

## 19.0.2.31.1 — 2026-11-19

**Lo mismo para fichas de acabado y procesos archivados.** Al aplicar 2.31.0 en producción (19-nov-2026) el filtro
«Tiempo distinto de la ficha» marcó 10 operaciones de Rama con el rendimiento de una ficha de **acabado** archivada
(con el contexto normal decían «Falta la ficha de acabado»); «Usar los datos de la ficha» lo habría escrito. Ahora
los dos usan `active_test=False` solo para alcanzar las operaciones de listas archivadas y calculan con el contexto
normal, y la ficha de acabado del proceso y el proceso de la operación salen siempre de los activos. Prueba:
`test_tiempo_ficha.test_09`.

## 19.0.2.31.0 — 2026-11-19

**«Usar los datos de la ficha» y el filtro «Tiempo distinto de la ficha» ya no leen fichas de tejido archivadas**
(Jose, 19-nov-2026: «corrige el error de los datos de la ficha»). Los dos corren con `active_test=False` para alcanzar
las listas archivadas (las listas en kg nacen archivadas), y ese contexto llegaba a `_ft_de_producto`, que entonces
también tomaba las fichas de tejido archivadas del crudo. En main, para WN048Q66HNT098 ganaba la rev. 1 de la CIRCULAR 8
(archivada, sin salida de tela: 20.4 m/kg) sobre las activas (tubular: 10.2 m/kg), y el botón escribía devanado y
abridora al doble en IWN055Q66JNT162; el filtro, por lo mismo, no marcaba lo que sí estaba mal. Ahora la ficha de
referencia del crudo sale siempre de las activas; si no hay ninguna activa no hay rendimiento (no se usa la archivada
de respaldo). Lo mismo en «Es crudo» / «Tiene ficha» del producto y en la ficha de tejido que muestra su plantilla. Sin migración: los
tiempos que el botón escribió mal se corrigen volviendo a usarlo. Prueba: `test_tiempo_ficha.test_08`.

## 19.0.2.30.0 — 2026-11-18

**Tolerancias como rango de mínimo a máximo** (Jose, 18-nov-2026: «no me deja meter intervalos de tolerancias» en
espesor, ancho y elongaciones). Debajo de cada medida con tolerancia + / − (peso, ancho, espesor, encogimientos y
elongaciones en acabado; peso, ancho, espesor y elongaciones en tejido) hay un renglón «Rango (mín. a máx.)». Es el
mismo dato: se guardan nominal y tolerancias, como antes, y el rango se calcula de ellos; al escribir el rango se
recalculan (el nominal se queda si cae dentro; vacío o fuera, pasa al centro). Un rango al revés no se guarda. En
**Características**, el límite nuevo «Rango (mín. a máx.)» deja escribir «Mín. cliente» y «Máx. cliente» e imprime
«50 a 70 %»; por dentro es nominal ± tolerancia en unidades, así que lecturas, certificado y SGI lo comparan igual. Un
renglón en % que pasa a «Rango» convierte su tolerancia a unidades sin mover el rango. Sin migración (los campos de
rango no se guardan). SGI 57.201.0 abre las mismas columnas en el proyecto de desarrollo. Pruebas: `test_rangos`.

## 19.0.2.29.0 — 2026-11-10

**Revisión 2026-11-11: la lista del flujo que se activa queda primera.** Al activar una lista «Flujo en kg» o
«Clasificación final», queda antes que las demás listas activas de su producto (secuencia menor). La lista anterior no
se archiva al activar, y Odoo toma la primera por secuencia e id: en main, el 11 de noviembre, una orden nueva de
WJ045Q22JNT160 del tipo «Fabricación Tela en m» tomó la lista anterior, sin operación de Empaque y con destino a la 10.
En main se corrigió a mano en las 25 telas activas; con este cambio la activación lo hace sola (en producción todavía
no hay listas activas del flujo). Una lista que ya va primero no se toca. Prueba
`test_14_la_lista_activada_va_primero`.

**Tolerancia hacia arriba y hacia abajo en todas las medidas de tela.** Ancho, espesor, encogimientos y elongaciones
de la ficha de acabado, y ancho, espesor y elongaciones bajo carga de la de tejido, tienen ahora «+» y «−» como ya lo
tenía el peso; antes solo admitían «± un número» y no se podía escribir, por ejemplo, un ancho +0 / −5. Cada lado
vale lo que dice: el «−» en 0 ya no significa «igual que el +» (así cabe +5 / −0); para ± el mismo valor se escribe
el mismo número en los dos. La migración copia el «+» al «−» donde estaba en 0 (peso) o donde la columna es nueva,
así que ninguna ficha cambia de rango. La importación desde Excel acepta «+12 / -6» en todas esas columnas y un solo
número vale para los dos lados. Las tolerancias de datos de máquina (tensión, puntos, estiraje…) y las de columnas y
mallas siguen siendo ± un número. Pruebas: `test_tolerancias`.

## 19.0.2.28.0 — 2026-11-06

**Revisión 2026-11-10: el rendimiento aprobado pasa a la lista en metros.** «Usar el medido» y el rendimiento que
Ingeniería escribe a mano en la ficha ponen al día, en ese momento, la conversión kg → m de las listas en metros de la
tela (archivadas o activas; en una activa solo cambia las órdenes nuevas) y dejan nota en la lista. Antes el botón
decía que pasaba a la lista y no la tocaba: había que oprimir después «Usar los datos de la ficha», y en main 40 de
las 45 listas del flujo estaban desfasadas cinco días después de regenerarlas (de −33 % a +13.5 % de kg). No cambia:
el recálculo nocturno sigue proponiendo sin escribir, la importación desde Excel no toca listas, y cuando cambia la
primera para planear del costeo la lista queda como pendiente de Ingeniería en la revisión. Los tiempos de rama e
inspección de la lista en kg se siguen poniendo al día con «Usar los datos de la ficha». Prueba
`test_20_el_rendimiento_aprobado_pasa_a_la_lista_en_metros`.

**Revisión 2026-11-10: el rendimiento teórico usa el ancho bajando de rama.** Ingeniería (revisión de las 31 telas,
6-nov): «el cálculo del rendimiento para el acabado sale del peso de la tela y el ancho rollo de la rama; el código
solo es la venta». El teórico (1000 ÷ peso × ancho) y el peso real de la ficha de acabado usaban el ancho de venta y
salían 2 a 6 % arriba de lo medido; ahora usan el ancho bajando de rama del proceso del artículo en las ramas
(promedio de las que lo tienen capturado) y el de venta solo si falta. Con rama, 7 de las 10 telas con dato quedan a
±1.1 % de lo medido (WJ045Q22JNT160: 13.31 teórico contra 13.19 medido; con el de venta, 13.89). La ficha muestra el
ancho usado y de dónde sale («Ancho del teórico»). El tope de 25 % contra el teórico usa el mismo número. Prueba
`test_21_el_teorico_usa_el_ancho_bajando_de_rama`.

**Clasificación final en Empaque (A3.4, Dirección General: el diseño de la Clasificación final en Empaque sustituye al
de la Inspección única de 2.24.0).** La lista en metros vuelve a llevar una operación, CLASIFICACION, en el centro
EMPAQUE; Inspección sigue pesando y clasificando de forma preliminar en la orden en kg y Empaque confirma o cambia la
clasificación de cada rollo en la orden en metros (`quimibond_rollos_bitacora` 3.12.0 y siguientes, con el interruptor
`clasificacion_empaque`).

**Agregado**
- El paso «Clasificación final» vuelve a las rutas por familia, siempre en EMPAQUE (el centro se crea con ese nombre
  si no existe y se reactiva si está archivado). «Armar rutas desde listas» lo agrega a las rutas que no lo tienen y
  el resumen de la ruta lo muestra.
- «Generar listas» pone la operación CLASIFICACION en la lista en metros archivada y da de alta la capacidad de la
  tela en metros en EMPAQUE. **Provisional (Dirección, 2026-11-07): 400 m por hora** = capacidad de 400 m por ciclo
  con ciclo de 60 min (así divide Odoo y así lo lee el costeo). Calidad aún no mide cuánto tarda en dictaminar. Una
  capacidad ya capturada no se pisa.
- Al activar una lista en metros del flujo (visto bueno de Ingeniería) se completa sola la operación si faltaba.
- Botón «Clasificación en Empaque» en la lista de materiales: pone la operación y la capacidad en una lista en
  metros **ya activa** (decisión explícita de Ingeniería; sin paso en la ruta avisa y no quita nada).

**Clasificación final: tiempos y capacidad de lo que ya existía.** Los pasos y las operaciones CLASIFICACION que traían
«0.05 min por metro» (menos de 1) pasan a 60 min por ciclo de 400 m, y toda tela en metros con la operación, tenga o no
ficha de acabado, queda con su capacidad de 400 m en EMPAQUE (sin capacidad, Odoo toma 1 m por ciclo y 60 min por metro).
La función `_ft_poner_clasificacion_rutas` devuelve también `tiempos` (prueba 06h).

**Migración 2.28.0** (`post-migrate-clasificacion-empaque.py`, una vez al pasar de una versión anterior; en una base que ya está en 2.28.0 se corre a mano: `env['ficha.tecnica.ruta']._ft_poner_clasificacion_rutas()`): el paso en las rutas que no lo tienen, la operación en las listas en metros
**archivadas** del flujo y la capacidad en EMPAQUE de cada tela en metros con ficha. Las listas activas no se tocan.

**Cambiado**
- «Tiempo fijo» del paso pasa a minutos **por ciclo** (antes decía por unidad; la operación siempre lo tomó por ciclo).

**Cambia (Dirección)**
- **El recálculo nocturno propone el rendimiento; ya no lo escribe en la ficha.** Lo medido (rollos de Inspección,
  conversiones a kg o estimado) queda en campos aparte: «Rendimiento medido», su fuente, sus muestras y su estado
  («Igual al de la ficha», «Por aprobar» o «Fuera del teórico»). El rendimiento de la ficha, que usan la lista en metros,
  los tiempos de rama e inspección y el costeo (`qb_costeo`), cambia solo cuando Ingeniería da **«Usar el medido»**;
  **«Marcar revisado»** se queda con el de la ficha. Motivo: la revisión del 2026-11-06 encontró que el estimado
  escribía números imposibles en la ficha (WD038Q46JNG166 a 32.1 m/kg, WC090Q11JNT162 a 36.7) que el costeo habría
  tomado sin que nadie los viera.
- **Tope contra el teórico.** Lo medido que se aleja más de 25 % (parámetro `tope_teorico_pct`) del rendimiento teórico
  de la ficha, 1000 ÷ (peso en g/m² × ancho de venta en m), es un dato malo: no se propone, «Usar el medido» no lo
  aplica y la revisión deja el pendiente «Lo fabricado da un rendimiento fuera del teórico».
- El «Rendimiento forzado» ya no hace falta para protegerlo: queda como marca de que Ingeniería lo escribió a mano.
- Pruebas 8, 9, 14 y 19.

**Corregido**
- **Avisos y cargas por jet en kg de crudo.** Tintorería confirmó (2026-11-06) que la capacidad del jet y la relación de
  baño de las fichas son por **kg de crudo cargado**. Programación 1.7.0 y dosificación 1.4.0 ya contaban así, pero el
  aviso de la orden de trabajo, la pestaña «Cargas por jet» de la orden y el aviso de la orden comparaban la capacidad
  contra los kg de la orden (tela terminada): con 1.15 kg de crudo por kg de tela, una orden de 100 kg decía «1 carga» en
  un jet de 105 kg cuando lleva 115 kg de crudo y son 2. Ahora usan `mrp.production._ft_kg_carga_jet()`, gancho que aquí
  devuelve los kg de la orden y que `quimibond_tintoreria_dosificacion` 1.4.1 sobreescribe con el crudo de la lista de
  materiales (ficha no depende de dosificación). El texto dice «kg de crudo» y la pestaña indica sobre cuántos kg se
  calcula. Sin dosificación instalada o sin tejido en la lista, como antes.
- Pendiente (no incluido): las líneas de capacidad por producto (`mrp.workcenter.capacity`) y la conversión de
  `capacidad_conversion.py` siguen expresadas por kg de la lista (tela terminada); alinearlas al crudo cambia los ciclos
  que Odoo cuenta en las listas y el costeo, y se decide aparte.

## 19.0.2.27.1 — 2026-11-05

**Corregido**
- **El estimado contaba mal los kilos (revisión independiente, 2026-11-06).** En main, WD038Q46JNG166 quedó en 32.10
  m/kg (antes 15.17; lo esperado ≈ 16) y WC090Q11JNT162 en 36.71, y 51 de 111 fichas usaban el estimado. Dos errores:
  los kg de reproceso (códigos con punto al final, `WD038Q46ING163.`) no contaban como tela, y los kg de la tela acabada
  en kg (el «I…» que consume la orden en metros del flujo nuevo) se multiplicaban por el consumo de crudo como si fueran
  crudo. Ahora el estimado es metros ÷ (kg de tela acabada en kg + kg de crudo o teñido ÷ consumo de crudo − saldos);
  con crudo o teñido y sin consumo capturado no se estima (pruebas 1, 7 y 17).
- **Las conversiones de metros a metros no cuentan en el estimado.** Una orden que fabrica la tela consumiendo otra
  tela ya en metros (conversión de artículo TL/CONV-ART) suma metros sin kilos: WC090Q11JNT162 seguía en 36.7 m/kg
  después de la corrección anterior (1,471 m contra 45.9 kg en 12 meses). Ahora solo cuentan las órdenes que
  consumieron tela en kg (prueba 18).
- **Pocas muestras ya no pisan la ficha.** Con 1 o 2 rollos o conversiones y sin estimado, el rendimiento se queda el de
  la ficha (antes las escribía: NK100Q46JNT155 y WJ038Q22JCO160 con una sola conversión, XJ140Q21JNT162 con dos).
- **Conversiones raras y pocas muestras.** Al correr 2.27.0 en main, las telas con muchas conversiones quedaron igual que
  las listas de empaque (WJ038 15.73 contra 15.79; WD038Q46JNT163 15.51 contra 15.52), pero una sola conversión movía
  todo: XJ140Q21JNT165 tenía cinco entre 4.35 y 4.48 m/kg y dos de 0.81 y 2.07 (juntaban kg de otra fuente) y quedó en
  3.74; WJ060Q21JNT165 tomó una sola conversión (12.05 contra 9.77 real). Ahora una conversión o rollo a más de 15 % de la
  mediana de su tela no cuenta, y lo medido se usa con al menos 3 muestras buenas; con menos, el estimado, y si tampoco
  hay, el de la ficha (corregido el 2026-11-06; antes esas pocas muestras).
- **Los rollos de Inspección le ganan a las conversiones.** Con 3 o más rollos finales registrados (primera y FE) el
  rendimiento sale solo de ellos (kg neto pesado en la estación); las conversiones a kg (kg neto de la lista de empaque,
  sin tara; confirmado por Almacén el 2026-11-05) quedan como puente mientras la tela no tiene rollos. Antes se sumaban
  juntas.
- **Los rollos de prueba no cuentan.** Parámetro `quimibond_ficha_tecnica_tela.rendimiento_rollos_desde` (AAAA-MM-DD,
  vacío = 12 meses): los rollos de Inspección cuentan desde el arranque del flujo en esa base. En main, los 95 rollos
  finales de las pruebas de punta a punta del 5-nov (baños 99001 y 99002, kg sacados del factor) habían dado el
  rendimiento a WJ038Q22JNT160, WJ053Q22JNT160 y WJ070Q66JBL205; con el parámetro en 2026-11-06 vuelven a
  conversiones o estimado.

**Nuevo**
- **«Rendimiento forzado» en la ficha de acabado** (campo `rendimiento_manual`, como en la ficha de tejido). Si
  Ingeniería escribe el rendimiento a mano queda forzado: el recálculo nocturno no lo pisa con conversiones ni con el
  estimado (que sale 3 a 12 % arriba con el consumo de crudo actual), solo con 3 o más rollos de Inspección, y entonces
  avisa si se movió más que la alerta. Escribirlo cuenta como revisado (quita el aviso). Desmarcarlo lo recalcula en
  ese momento. La importación desde Excel no lo fuerza.

## 19.0.2.27.0 — 2026-11-05

Excepción a la regla de una versión arriba: 2.26.0 sigue sin desplegarse a producción y esta versión la incluye. Se
sube porque trae un campo nuevo y main tiene que actualizarse antes del piloto del 6-nov.

**Corregido**
- **El rendimiento de la ficha es por kg de tela terminada** (Dirección General, 2026-11-05). El recálculo nocturno de
  2.24.0 dividía los metros fabricados entre los kilos de tela que **entran** a la orden (crudo o teñido), que pesan más
  que la tela acabada: el rendimiento salía ≈10 % abajo. WJ038Q22JNT160: 14.19 m/kg contra 15.79 de las listas de empaque
  de 2026 (1,800 rollos pesados). Todos los que lo usan lo necesitan por kg de tela acabada (el producto «I»): la
  conversión kg → m de la lista en metros y del costeo, los tiempos de rama e inspección y la alerta de metros de
  Inspección (`quimibond_rollos_bitacora`), que con el número viejo saltaba en casi todos los rollos.
- Ahora, en orden: **tela terminada** (metros ÷ kg de las conversiones de metros a kg de los últimos 12 meses, cuyo kg es
  el pesado de la lista de empaque, más los rollos finales registrados de Inspección del flujo nuevo, primera y FE);
  **estimado** si no hay (metros por kg que entró × el consumo de crudo de la ficha); y si tampoco, se queda el de la
  ficha. Campo nuevo `rendimiento_fuente` en la ficha («De dónde sale el rendimiento»).
- El primer recálculo mueve el rendimiento de casi todas las telas ≈10 %: quedan con el aviso «El rendimiento cambió con
  lo fabricado» (2.26.0) para que Ingeniería lo revise. Las listas no cambian solas: los tiempos nuevos de rama e
  inspección pasan a la lista con «Usar el tiempo de la ficha».

## 19.0.2.26.0 — 2026-11-05

**Agregado**
- **Aviso cuando el rendimiento nocturno cambia mucho** (propuesta de Consolti, 2026-11-05: que las telas del piloto no
  cambien sin aviso). El recálculo de cada noche (2.24.0) sigue escribiendo el rendimiento con lo fabricado, pero si se
  mueve más que la alerta (parámetro `quimibond_ficha_tecnica_tela.alerta_rendimiento_pct`, 5 % si no está) la ficha
  guarda el rendimiento anterior y la fecha, muestra el aviso en la pestaña del rendimiento con el botón «Marcar
  revisado», y la revisión de listas le pone a la tela el pendiente de Ingeniería «El rendimiento cambió con lo
  fabricado» hasta que alguien lo marca revisado. El número no se detiene: cambia la conversión kg → m, la lista J y los
  tiempos de rama e inspección, por eso se avisa.

## 19.0.2.25.0 — 2026-11-04

### Saldos en la lista en metros

Segundas y desperdicio se venden en kg (Dirección General, 2026-11-03; diseño
`docs/superpowers/specs/2026-11-03-inspeccion-clasificacion-rollos-design.md`). La lista en metros que crea o pone al
día «Generar listas desde la ruta» lleva de subproductos `SALDO DE TELA TEJIDO` (segundas) y `SALDO TEJIDO D`
(desperdicio), en kg, con cantidad 0 y sin costo: la cantidad real es el peso de cada rollo al clasificar. Las
referencias están en los parámetros `quimibond_ficha_tecnica_tela.saldo_segunda` y `.saldo_desperdicio`; si una no
existe, avisa y no la inventa. A qué ubicación va cada saldo (16 y 17) lo decide la clasificación, no la lista.

El **rendimiento de lo fabricado** resta de los kilos los saldos en kg que salen de las órdenes de la tela: son
tela que no se volvió metros y ya cuentan como merma en la primera para planear del costeo. Sin restarlos, la lista
en metros pediría de más (la misma merma descontada dos veces). Con las órdenes de hoy (sin saldos) no cambia nada.

### La lista en metros sin operación

Una sola estación (Dirección General, 2026-11-03): Inspección, en la orden de acabado en kg, corta, pesa, clasifica y
etiqueta cada rollo, y la orden en metros se registra sola al cerrar el baño. La lista en metros ya no lleva la
operación de Empaque: «Armar rutas desde listas» no crea el paso «Clasificación final» y la migración quita los que
existen (42 en producción, todos en EMPAQUE, que no tiene ninguna orden de trabajo en el último año); al volver a
generar, la lista en metros archivada queda sin operación.

### Desperdicio de Rama en la lista en kg

El pesaje de desperdicio de Rama de José Sacramento (`quimibond_rollos_bitacora`, botón «PESAR DESPERDICIO») pide que
la orden en kg tenga un subproducto; ninguna lista `I…` lo traía y el botón se bloqueaba. Ahora:

- «Generar listas desde la ruta» deja en la lista en kg el subproducto **«DESPERDICIO TEJIDO»** (Desperdicio tejido y
  orilla, por lote) en la operación de **Rama**, con **cantidad 0**: no es estándar, Rama pesa el real de cada orden
  (`mrp.bom._ft_poner_desperdicio`). Al volver a generar no se duplica y se vuelve a ligar a la Rama si las
  operaciones se rehicieron. Sin el artículo o sin Rama, lo dice en los avisos.
- La migración lo pone en las listas en kg del flujo que ya están generadas y archivadas (las 31 de producción). Las
  activas no se tocan.
- Prueba: `test_ruta_familia.test_10_desperdicio_de_rama_en_la_lista_en_kg`.

### Tipo de operación en las listas del flujo

En el piloto de José en pruebas (2026-11-04) la orden en metros nació como «Re-proceso Tintorería»: su lista no tenía
tipo de operación y Odoo tomó el predeterminado del almacén. En producción 117 de las 118 listas de cada clase ya lo
tenían (se pusieron a mano); las dos que creó «Generar listas» el 3-nov no.

- «Generar listas desde la ruta» pone **Fabricación Tela en kg** (`OP-KG`, de 2 PRODUCCIÓN a 10 INSPECCIÓN) en la
  lista en kg y **Fabricación Tela en m** (`OP-M`, de 10 INSPECCIÓN a 14 PT PQ) en la de metros, si no tienen uno.
  Nunca cambia un tipo ya puesto (`mrp.bom._ft_poner_tipo_operacion`).
- La revisión avisa a Ingeniería «Lista sin tipo de operación» en una lista del flujo (con operaciones) que no lo
  tenga, también activa; «Resolver» abre la lista.
- La migración de 2.25.0 lo pone en las listas archivadas del flujo que no lo tienen.
- Prueba: `test_ruta_familia.test_11_tipo_de_operacion_del_flujo`; los datos de prueba (`TiempoFichaCase`) traen los
  dos tipos.

### Lo que encontró el piloto en el build de main (2026-11-04)

Se corrió el flujo completo sobre `WJ053Q22JNT160` (2,000 m → 169.6 kg: Tintorería, 4 rollos en Rama, desperdicio,
Inspección, Clasificación y cierre de las dos órdenes). En fichas:

- **Consumo flexible.** Las listas del flujo nacían en «advertencia» y Odoo pedía confirmar el consumo en cada cierre
  de la orden en kg (se cierra con los kg pesados y el crudo se consume completo). «Generar listas» las crea en
  «flexible» y la migración lo pone en las archivadas.
- **Al activar una lista del flujo** (visto bueno de Ingeniería, `mrp.bom.write`): tipo de operación, consumo
  flexible y, en la lista en kg, el desperdicio de Rama y la **ruta MTO del «I…»**, la que tiene la regla de
  fabricación con el tipo OP-KG («Fabricar Tela kg → Inspección (MTO)»). En producción la ruta existe y no la tiene
  ningún «I…»: sin ella la orden en metros no pide la orden en kg.
- **Revisión:** «Lista en kg sin desperdicio de Rama» y «Producto sin la ruta del flujo» (lista activa) en las
  listas «Flujo en kg»; «Resolver» abre la lista o el producto.
- **La migración rehace la revisión** al desplegar. En el build de main la foto del 3-nov daba por bueno el tiempo de
  Rama anterior a 2.24.0 (0.3178 contra 0.3685 min/kg); al revisar de nuevo sale el pendiente.
- Prueba: `test_ruta_familia.test_12_consumo_flexible_activacion_y_revision`.

### Rutas del flujo y plan maestro al activar (2026-11-04, tarde)

En producción el plan maestro (MPS) tiene los «I…» con la ruta «Convertir Unidades» y las telas con «Producir Acabado»
o MTO: el flujo anterior. No se cambia a mano (producción sigue en el flujo anterior hasta que se activa cada tela):

- Al activar la **lista en metros** del flujo, la tela recibe la ruta que fabrica con el tipo OP-M («Fabricar Tela
  m»); al activar la **lista en kg**, el «I…» recibe la de OP-KG («Fabricar Tela kg → Inspección (MTO)»). Si el
  producto está en el plan maestro, esa ruta pasa a ser su ruta preferida (`mrp.bom._ft_poner_ruta_flujo`).
- La revisión avisa también la lista en metros activa sin su ruta («Producto sin la ruta del flujo»).
- Prueba: `test_ruta_familia.test_13_ruta_de_la_lista_en_metros_al_activar`.

## 19.0.2.24.0 — 2026-11-03

### Primera para planear en la lista en metros

Planeación pide los metros que necesita la venta y deben llegar completos, sin promedios y sin esperar a terminar
para mandar otra orden en kg (Dirección General, 2026-11-03). La lista en metros de la tela acabada (Clasificación
final) pide ahora por metro **1 ÷ (rendimiento de tela acabada × primera para planear)** kg del acabado en proceso:

- la primera para planear es la fracción de primera que alcanzan 9 de cada 10 lotes de esa tela en sus lotes de los
  últimos 12 meses (`qb_costeo` 1.9.0, `qb.producto.rendimiento.plan_para`; con pocos lotes, el valor de planta);
- sin `qb_costeo` o sin dato de la tela, 1 (no se infla); la conversión de la lista muestra el factor y su fuente;
- aplica a «Usar los datos de la ficha», al aviso «Conversión kg → m distinta de la ficha» y a las listas en metros
  que crea «Generar listas desde la ruta»;
- el costeo no cambia (1 ÷ rendimiento y rendimiento del total de metros); el sobrante de primera entra a existencia
  y la siguiente orden de la tela lo descuenta.

### Menús, formularios nativos y pestaña del producto de solo lectura

Comentarios de Jessica revisados con Dirección General (2026-11-03):

- **Menús:** «Tela» pasa a **Artículos** y el concentrado «Telas» a **Acabado** (mismos xmlid).
- **Formularios nativos:** las tablas HTML de «Ajustes de tejido» y «Tela acondicionada» (ficha de tejido) y de
  «Tela acabada» (ficha de acabado) pasan a grupos de Odoo: cada dato en un renglón con valor ± tolerancia y unidad.
  Mismos campos; no cambia ningún dato.
- **Producto → «Ficha técnica» de solo lectura:** peso, ancho y rendimiento ya no se editan desde el producto (se quita
  el inverso hacia la ficha de acabado); se editan en el módulo. Cada bloque liga la ficha de la que sale («Sale de la
  ficha de acabado», «Sale de la ficha de tejido») y la ayuda de cada campo dice la pestaña y el campo de origen. En la
  ruta, las columnas Lista y Cálculo se ven sin abrir el menú de columnas.
- **Nombres de los anchos:** «Ancho» de la ficha de acabado → **Ancho de venta (especificación)**; «Ancho» de la tela
  acondicionada → **Ancho de crudo relajado**; «Ancho de rollo» de la ficha de tejido → **Ancho de rollo de crudo**.
  Solo etiquetas.
- **Un solo rendimiento, de lo fabricado:** el rendimiento de tela acabada de la ficha = metros producidos ÷ kilos de
  tela consumidos (sin químicos) en las órdenes terminadas de la tela de los últimos 12 meses; sin órdenes se queda el
  capturado. Se recalcula cada noche antes de la revisión (`models/rendimiento_real.py`). No cambia ninguna lista: la
  revisión marca las que ya no cuadran.
- **Tiempo de rama** = rendimiento ÷ velocidad, en todas las ramas (tipo «Acabado»). Ya no usa peso × ancho bajando de
  rama ni merma: el rendimiento de lo fabricado ya la trae.
- **Pestaña «Tela acabada»:** Especificación (medidas, encogimiento y elongación) y Real (rendimiento, de cuántas
  órdenes, y peso real al ancho de venta). El rendimiento sale del encabezado de la ficha.
- README: tabla «Los anchos» y «El rendimiento de tela acabada».

### Dónde se captura cada dato

Dirección General (2026-11-03): que se entienda desde dónde se llena cada dato, sin reordenar menús.

- **«Resolver» en cada pendiente** (Pendientes por área, revisión y pestaña del producto): abre donde se corrige. Sin
  proceso → crea y abre los datos de la tela en esa máquina; dato que falta → esos datos; tiempo → la operación;
  capacidad del jet → el jet; crudo o conversión → la lista; lo demás → la ficha de acabado (o la de tejido).
- **«Agregar circular»** en la ficha de tejido y en el crudo: ficha nueva del mismo crudo con los hilos, ajustes,
  tela acondicionada y características de la actual, sin máquina; al elegir la circular, los datos de máquina salen de
  su configuración. No toca centros de trabajo ni listas.
- **«Dato de: …»** en la operación (tiempo y parámetros), en la máquina («Telas que corren aquí» y capacidades) y en el
  aviso de conversión de la lista.
- README: «Dónde se captura cada dato».

## 19.0.2.23.0 — 2026-11-03

Una sola versión para todo lo que va de producción (2.22.0) a este despliegue: en main se había numerado por pasos
(2.23.0 a 2.28.2). Del más antiguo al más nuevo:

### Tiempos, capacidad de jets y conversión a metros desde la ficha

El tiempo de la ficha (2.22.0) se extiende a las demás operaciones de la lista en kg, con las mismas cuentas con que
se cargaron los tiempos en producción el 30-oct:

| Operación | Cuenta | Datos |
|---|---|---|
| Rama | 1000 ÷ (peso × ancho bajando de rama) × (1 − merma) ÷ velocidad | ficha de acabado + proceso en la rama |
| Inspección | rendimiento de tela acabada (m/kg) × 60 ÷ velocidad (m/h) | ficha de acabado + `velocidad_inspeccion` (rollos con 1 empalme) |
| Devanado | kg de crudo por kg de la lista × rendimiento de tejido ÷ velocidad (m/min) | línea del crudo (la que tiene ficha de tejido) + `velocidad` |
| Abridora | igual que devanado | `velocidad_tubular` o `velocidad_abierta` según la salida de la tela del tejido; si no, `velocidad` |
| Tintorería | **minutos por baño** | `tiempo_ciclo` del artículo en el jet (h); si no, los minutos de la fórmula de la lista en ese jet |

Rama, inspección, devanado y abridora se multiplican por la capacidad del ciclo (1 kg si no está capturada).
Tintorería no: un ciclo de Odoo es un baño, así que solo hay tiempo de la ficha si el jet tiene capturada la capacidad
para el producto (si no, lo dice). El orden de tintorería (tiempo de ciclo del artículo, luego fórmula) es el de la
Programación de Tintorería.

**Capacidad de los jets.** Cada renglón de capacidad con producto en un jet (Centro de trabajo → Capacidades) muestra
la **Capacidad de la ficha** y su origen, en rojo si la capturada es otra. La regla es la de la Programación: «kg por
carga» del artículo en el jet; si no, la banda de su rendimiento de tejido (A 3–7, B 7–11, C 11–16 m/kg) topada a la
capacidad general; un jet sin bandas usa la general. Banda N/A o rendimiento fuera de las bandas: no hay capacidad. Se
corrige en el renglón, con **Usar las capacidades de la ficha (jets)** sobre uno o varios centros de trabajo, o desde
las listas.

**Conversión kg → m.** La lista en metros de una tela acabada con ficha consume su acabado en proceso: metros ÷
rendimiento de tela acabada. Si la cantidad difiere más de 0.5 %, la lista lo avisa arriba con el cálculo y un botón;
el filtro **Conversión kg → m distinta de la ficha** las encuentra todas (también archivadas).

**Usar los datos de la ficha** (Acción sobre una o varias listas, también archivadas; antes «Usar el tiempo de rama
de la ficha») hace las tres cosas: capacidad del jet de la operación de tintorería (y de sus alternativas con proceso
del artículo, creando el renglón si falta), tiempos de todas las operaciones y conversión. Nada se escribe solo.

**Una sola regla de capacidad en fichas** (`mrp.workcenter._ft_regla_capacidad`). En fichas había dos copias: la de
los avisos y el costeo (`_ft_capacidad_carga`, que no topaba la banda a la general) y la de la capacidad por producto.
Ahora las dos llaman a la misma regla, que es la de la Programación de Tintorería; cambia solo cuánto toleran: los
avisos y el costeo, que estiman, usan la capacidad general cuando la tela no tiene rendimiento o cae fuera de las
bandas. La Programación (`_capacidad_jet`) conserva por ahora su propia copia de la misma regla: pasarla a
`_ft_regla_capacidad` queda para cuando José Sacramento revise su módulo (Dirección General, 2026-11-03).

**Filtro en Operaciones:** «Tiempo distinto de la ficha» (Fabricación → Configuración → Operaciones) junta todas las
operaciones cuyo tiempo no es el de la ficha, también las de listas archivadas, sin abrir lista por lista.

Pruebas: `tests/test_tiempo_ficha.py`.

### Revisión de listas en kg y pendientes por área

Lo que revisó a mano la auditoría de las listas en kg de octubre, dentro de Odoo, para que cada área vea sus pendientes
y se sepa qué telas pueden entrar en cada ola (Fichas técnicas → Tela):

- **Revisión de listas en kg**: una fila por ficha de acabado, en verde si está lista y en rojo con el número de
  pendientes y las áreas. Filtros por área, «Con pendientes», «Listas» y «Lista en kg activa». En la tela: «Usar los
  datos de la ficha» (capacidad de jets, tiempos y conversión, 2.23.0) y «Volver a revisar».
- **Pendientes por área**: una fila por pendiente, agrupada por área y tipo, con el detalle, la máquina y la lista.

| Pendiente | Área |
|---|---|
| Ficha sin acabado en proceso (kg), falta la lista en kg o en metros, crudo distinto de la ficha, conversión kg → m | Ingeniería (Innovación) |
| Máquina sin proceso del artículo, tiempo en cero, falta un dato para el tiempo, tiempo distinto de la ficha | La del tipo de máquina: Tintorería, Acabado (ramas), Inspección, Manufactura (devanado y abridora) |
| Falta la capacidad del jet para el producto o es distinta de la ficha | Tintorería |

Es una foto: se rehace cada noche (acción planificada «Fichas técnicas - Revisión de listas en kg») y con
**Actualizar**; no cambia nada en las listas. Las listas archivadas cuentan (las listas en kg nacen archivadas hasta que
Ingeniería las revisa).

Pruebas: `tests/test_revision_listas.py` (con los datos de `tests/test_tiempo_ficha.py`).

### La ficha en las pantallas nativas de Odoo

Decisión: la gente ve la ficha donde Odoo ya pone las cosas, en lugar de fichas aparte. La app «Fichas técnicas» queda
como **concentrado**.

- **Producto** (tela acabada, su producto en kg o el crudo): pestaña **Ficha técnica**, la primera cuando el producto
  tiene ficha.
  - Tela: peso, ancho y rendimiento, editables ahí mismo (se guardan en su ficha de acabado); su producto en kg y su
    tela en metros; su crudo con su peso, ancho y rendimiento, y cuántas telas lo comparten (sus datos se editan en el
    crudo); la ruta, que son las operaciones de sus listas en kg y en metros, con la duración de la lista contra la de
    sus parámetros; la especificación; los pendientes de la revisión (2.23.0). Botones «Usar los datos de la ficha»,
    «Volver a revisar», «Lista en kg» y «Lista en metros».
  - Crudo: las circulares donde se teje y las telas que lo usan.
- **Operación** de la lista de materiales: «Parámetros del proceso», los de la tela en la máquina de la operación y en
  sus alternativas, cada uno con su lápiz para editarlo.
- **Centro de trabajo**: pestaña «Telas que corren aquí».
- **App Fichas técnicas → Tela**: **Telas** (una fila por tela acabada con peso, ancho, rendimiento, crudo y
  pendientes, en verde o rojo) y **Crudos**, que abren el producto; Revisión y Pendientes por área; las fichas de tejido
  y de acabado siguen al final como datos de origen.

Fase 1: los datos siguen guardados donde estaban (fichas de tejido y de acabado, procesos por máquina) porque los leen el
SGI, el costeo y la Programación de Tintorería. Pasarlos a campos del producto y de la operación es la fase 2.

Pruebas: `tests/test_ficha_producto.py`.

### Qué lista se toma y el botón «Actualizar»

En la transición, 44 de las 111 telas tienen activa la lista en kg vieja (un
renglón con el teñido, sin operaciones) y archivada la nueva «Flujo en kg (borrador)». La pestaña del producto y la
revisión toman la lista con operaciones aunque esté archivada; entre iguales, la activa; las que dicen «no usar» en la
referencia (la piloto de IWJ053Q22JNT160) van al final. Prueba: `test_revision_listas.test_05`. También se corrige el
botón «Actualizar» de la Revisión de listas en kg, que daba «takes 1 positional argument but 2 were given» (build de
`main`, 3-nov); prueba `test_06`, que lo llama como la pantalla.

### Auditoría del módulo: duplicados fuera, la ruta de la ficha de acabado al día, documentación en orden

Retirado:
- Producto: los botones «Ficha de tejido», «Ficha de acabado» y «Procesos por máquina» (los abre ahora la pestaña
  «Ficha técnica», con botones «Ficha de acabado», «Procesos de la tela» y, en un crudo, «Fichas de tejido», que abre
  todas las del crudo y no solo la primera).
- Centro de trabajo: el botón «Artículos», que duplicaba la pestaña «Telas que corren aquí» (en la pestaña ahora se
  pueden agregar telas).
- Código sin uso: `mrp.bom.action_ft_tiempos_rama` (alias de 2.22.0; la acción usa «Usar los datos de la ficha»),
  `ficha.tecnica.material.action_ft_uso` y los campos de la máquina `ft_diametro`, `ft_no_agujas`,
  `ft_no_alimentadores`, `ft_velocidad_max` (calculados, sin vista ni lector).

Corregido:
- Ficha de acabado: su ruta (botón «Lista de la ruta», antes «Lista vigente»; crudo, avisos, pestañas «Ruta y
  máquinas» y «Tintorería») tomaba la lista activa, que en 43 telas es la vieja; ahora la del flujo en kg, con la misma
  regla que la revisión y la pestaña del producto (2.23.0), y con sus operaciones aunque estén archivadas (al archivar
  una lista Odoo archiva sus operaciones). Afecta también «Lleva tintorería» del SGI, que lee esa pestaña.
- Las operaciones de la ruta (ficha de acabado, su pestaña Tintorería y la pestaña «Ficha técnica» del producto)
  llevan `active_test=False` en el campo: el cálculo ya traía las archivadas, pero al leer el campo Odoo las
  descartaba y la ruta salía vacía en las telas con la lista del flujo archivada.

Agregado:
- Operación: «Agregar los datos de la tela en esta máquina» cuando la máquina no tiene proceso de la tela.
- Los parámetros que usan los cálculos (velocidad, merma y ancho bajando de rama; velocidades de inspección, abridora y
  devanadora; capacidad y bandas de los jets) se aseguran al instalar o actualizar: solo se crean los que falten en su
  tipo, por clave. Antes solo existían en la base de producción.

Cambiado:
- `models/tiempo_rama.py` → `models/tiempo_ficha.py` y su vista (calcula los tiempos de todas las operaciones, no solo
  rama); los parámetros del proceso de la operación quedan en la misma herencia del formulario.
- README como manual de lo vigente; la historia por versión pasa a este archivo. Descripción del manifest corta.

Sin cambio, a propósito: las fichas de tejido y de acabado siguen (el SGI valida sobre ellas y lee sus campos), igual
que «Procesos por artículo», «Comparativo» y «Artículos en los jets» (edición en masa por área) y Materias primas.
La tabla huérfana `ficha_tecnica_tela` (modelo retirado en 2.1.1) sigue en la base: borrarla es decisión aparte.

### La ruta de la tela de punta a punta: crear la ficha desde el producto, el estado en el concentrado, validaciones

Agregado:
- Producto con código de tela (J en la posición 9), de acabado en kg («I» al frente) o de crudo (H) y **sin ficha**:
  pestaña «Ficha técnica» con «Crear la ficha de la tela» (abre la ficha de acabado nueva con el artículo, el producto
  y su acabado en kg por código; falta escoger la ficha de tejido base), «Crear la ficha de tejido» o, en un acabado en
  kg, «Abrir la tela en metros». Antes la ruta solo empezaba en el SGI o en los menús de datos de origen.
- Concentrado **Telas**: columna «Estado de la ficha» (sin revisar, con pendientes, lista para activar, activa con
  pendientes, activa) y «Áreas con pendientes»; filtros por estado y por área; búsqueda por crudo; botón «Actualizar la
  revisión». El estado lee la lista en kg en vivo: activarla cuenta sin esperar a la revisión de la noche.
- Pestaña «Ficha técnica»: aviso «Lista para activar» (las listas cuadran y la lista en kg sigue archivada) y aviso de
  lista en kg activa con pendientes.
- Revisión: pendientes de Ingeniería «Ficha de acabado sin peso o rendimiento» y «Ficha de tejido sin rendimiento»
  (antes solo salían como «falta un dato» en cada operación, a nombre del área de la máquina). En producción, 9 fichas
  de tejido sin rendimiento, usadas por 7 telas.

Retirado:
- Menú «Revisión de listas en kg»: el concentrado Telas trae lo mismo (estado, áreas, filtros, actualizar). «Pendientes
  por área» se queda.

### «Activa» solo con la lista del flujo

Corregido (visto en el build de main): una tela cuya única lista en kg es la anterior (un renglón, sin operaciones: la
«Conversión de unidades») salía como «Activa con pendientes». Ahora sale «Con pendientes» con el pendiente de
Ingeniería «Falta la lista en kg» («solo tiene la lista anterior»), en lugar de «Crudo distinto de la ficha».

### El pendiente de la lista en kg sin operaciones dice lo que pasa

Con datos de producción en el build de main: 8 de las 14 listas «Flujo en kg (borrador)» activas (artículos dados de
alta el 30-oct) no tienen operaciones. El pendiente decía «solo tiene la lista anterior»; ahora dice que la lista no
tiene operaciones, sea la anterior o una del flujo sin ruta.

### Rutas por familia y listas generadas desde la ficha (tabla de Innovación)

Dirección General (2026-11-03): Ingeniería mantiene una ruta por familia (las telas del mismo crudo) y la ficha de cada
tela; Odoo arma la lista en kg y la de metros. Reglas de la tabla «rutas de proceso rev4» de Innovación (2026-07-15,
105 artículos).

Agregado:
- **Tela → Rutas por familia** (`ficha.tecnica.ruta` y `.paso`): un crudo, sus pasos (devanado, tintorería, abridora
  volteado, abridora, rama, inspección y la Clasificación final de la lista en metros) con máquina, cuándo aplica
  (siempre, solo si se tiñe, solo si se lava) y, si no sale de la ficha, un tiempo fijo. «Armar rutas desde las listas»
  crea la ruta de cada crudo sin ruta con la máquina más usada por paso en las listas del flujo de sus telas; lo que una
  tela hace en otra rama u otro jet queda en su ficha, y su consumo de crudo se toma del renglón del crudo.
- Ficha de acabado, pestaña «Ruta y máquinas»: ruta de la familia, tintorería de lavado o de teñido (por el color del
  código: NT, NN, OW se lavan; el resto, blanco óptico incluido, se tiñe; se puede cambiar o marcar «sin tintorería»),
  rama y jet propios de la tela, consumo de crudo por kg y la ruta que se va a generar.
- «Generar listas desde la ruta» (ficha de acabado, pestaña del producto y ruta de la familia): arma o pone al día la
  lista en kg y la de metros. Nunca toca una lista activa; lo nuevo nace archivado («Flujo en kg (borrador)»,
  «Clasificación final (borrador)»). Si la ruta no cambió, no rehace las operaciones; si cambió, los componentes que iban
  en una operación pasan a la del mismo paso. Los componentes que no son el crudo (fórmula, engomado) se conservan.
  Después usa los datos de la ficha (tiempos, capacidad de los jets, conversión a metros) y vuelve a revisar la tela.
  Sin consumo de crudo no crea la lista en kg, y sin rendimiento no crea la de metros: lo avisa.

### Rutas y revisión por MCP; el armado completa los pasos de la tabla de Innovación

Agregado: las rutas por familia, sus pasos y la revisión de listas quedan habilitadas por MCP al instalar o actualizar el
módulo, si el servidor MCP del repo está instalado (los modelos ya configurados no se tocan). En el build de main no se
podían usar por MCP: los otros módulos lo hacen solo al instalarse.

Corregido (visto en el build de main con las 42 rutas armadas):
- «Armar rutas desde las listas» agrega los pasos que la tabla de Innovación pone en todas las telas (devanado,
  tintorería, abridora, rama, inspección) aunque falten en las listas de la familia: devanado, abridora e inspección
  con la máquina más usada en la planta; tintorería y rama sin máquina si la familia no la tiene (lo define
  Ingeniería; «Generar listas» lo avisa). Lo deja anotado en la ruta. También **completa las rutas que ya existen**
  sin cambiar sus pasos.
- La Clasificación final se toma solo de operaciones en máquinas sin tipo de ficha (Empaque): una lista en metros
  vieja traía una circular.

### La lista anterior activa no impide crear la del flujo

Corregido (visto al generar las 42 familias en el build de main): si la única li

Corregido (visto al generar las 42 familias en el build de main): si la única lista activa de una tela es la anterior
(sin operaciones, como NK100Q46JNT155 o XJ140Q21JNT162), «Generar listas» crea la del flujo archivada junto a ella en
lugar de avisar que hay una lista activa. La anterior no se toca; Ingeniería decide cuándo cambiarla. Lo mismo con la
lista en metros.


## 19.0.2.22.0 — 2026-10-30

**Tiempo de rama desde la ficha**

Fórmula de Innovación (28-oct-2026) con merma (Innovación, 29-oct: «Con merma»):

    min/kg = 1000 ÷ (peso g/m² × ancho bajando de rama m) × (1 − merma %) ÷ velocidad m/min

El peso sale de la ficha de acabado; el ancho bajando de rama (`ancho_rama`, tabla de Manufactura F-IT-P-P01-10-06),
la merma (`merma`) y la velocidad (`velocidad`) del proceso del artículo en la rama. Aplica a operaciones de listas en
kg cuya máquina es de un tipo con el parámetro `ancho_rama` (hoy las tres ramas). Si falta un dato no hay tiempo y se
dice cuál falta. La operación muestra **Tiempo de la ficha** y su cálculo (también en la ficha de acabado → Ruta y
máquinas), en rojo si el de la lista es otro; **Usar el tiempo de la ficha** (en la operación) o **Usar el tiempo de
rama de la ficha** (Acción sobre una o varias listas, también archivadas) lo pasa a la lista como tiempo fijo. Un
ciclo es la capacidad de la máquina para el producto (1 kg si no está capturada).

El tiempo no se escribe solo: la planta decide cuándo pasarlo a la lista. (Inspección, devanado, abridora y
tintorería entran en 2.23.0.)

Prueba: `tests/test_tiempo_rama.py`.

**Pruebas sobre una copia de producción** (revisión de Consolti, 2026-10-30): cuatro pruebas suponían una base vacía y
fallaban en staging. Ahora usan códigos que no existen en producción (`test_avisos_maquina`, peso 998/999), un tipo de
máquina propio para la abridora (`test_acabado_ruta`; la Abridora de producción ya tiene parámetros del artículo) y
cuentan solo lo que siembra el módulo (`test_caracteristicas`). El duplicado a propósito de `test_procesos.test_03`
ya no deja un ERROR de la base en el log (`mute_logger`).


## 19.0.2.21.0 — 2026-10-28

**Máquina fijada a mano**

La Programación de Tintorería asigna el jet a mano. Con el filtro de 2.20.0, si ese jet estaba en montaje o el artículo
no tenía proceso ahí (HTJ5, con aviso), el planificador lo saltaba y movía la operación a otro jet. Ahora una máquina
fijada a mano no se mueve: `mrp.workorder._ft_maquina_fija()` dice cuándo, y entonces al planear solo cuenta la máquina
de la orden de trabajo, opere o no y tenga o no proceso del artículo. Queda solo el aviso de la orden de trabajo.

- Aquí: la clave de contexto `ft_maquina_fija` (p. ej. `production.with_context(ft_maquina_fija=True).button_plan()`;
  vale para todas las órdenes de trabajo que se planean en esa llamada).
- `quimibond_tintoreria_programacion` 1.6.0: la orden de trabajo de Tintorería de una orden ya programada
  (`tintoreria_programada`).

Prueba: `tests/test_alternativas.py::test_07_maquina_fija_no_se_mueve`.


## 19.0.2.20.0 — 2026-10-27

**Máquinas alternativas de Odoo y procesos de la ficha, juntos**

Dirección General pidió que las alternativas nativas de Odoo y los procesos de la ficha estén sincronizados y que se
use lo nativo lo mejor posible. Antes no se hablaban: Odoo prueba al planear la máquina de la operación y sus
alternativas (iguales para cualquier artículo), y la ficha sabe en qué máquinas corre cada artículo. En las 80 listas
en kg, de 54 operaciones de rama solo en una coincidían; en tintorería, en dos de 78.

Cada lado responde una pregunta (`models/alternativas.py`):

- **Estado de la máquina** (`ft_estado`, pestaña «Ficha de la máquina» del centro de trabajo): operando, en montaje,
  en pruebas o fuera de servicio. Solo una máquina operando se usa al planear.
- **Alternativas entre sí** (tipo de máquina): las alternativas nativas de cada máquina del tipo son las demás de su
  tipo que estén operando. Se recalculan solas al cambiar estado o tipo, al crear o archivar una máquina; el campo
  nativo «Centros de trabajo alternativos» queda de solo lectura en esas máquinas. Un tipo sin la marca deja las
  alternativas como estén (las circulares, por ejemplo: corren galgas distintas).
- **Procesos del artículo**: en cuáles de esas máquinas corre el artículo.

**Al planear** (`mrp.workorder._plan_workorder`), de la máquina de la operación y sus alternativas solo cuentan las
que operan y, si el tipo pide datos del artículo (rama, jet, inspección, abridora, devanadora), tienen proceso del
artículo. A las demás el módulo les contesta «sin hueco» (`mrp.workcenter._get_first_available_slot`) y Odoo las
salta; el planificador de Odoo no se reescribe. Si ninguna cumple se planea como siempre: faltar un dato no impide
planear.

**Avisos**: la orden de trabajo avisa si su máquina no está operando o no tiene proceso del artículo (también al
cambiarla a mano, y en el filtro «Con aviso de máquina», que ahora cubre todas las máquinas con tipo).

**Ficha de acabado → Ruta y máquinas** (y pestaña Tintorería): columna **Máquinas posibles** por operación, como las
ve el planificador: ✓ el artículo corre ahí, ✗ Odoo la usaría pero no hay proceso del artículo, ⚠ la máquina no está
operando, ○ el artículo corre en otra máquina del tipo que no es alternativa.

**Después de instalar** (datos, no código): marcar el estado de las máquinas en montaje o pruebas (hoy Tintorería 5 y
Devanadora 3 en montaje, Abridora 4 en pruebas, según la hoja CENTROS DE TRABAJO de Producción) y prender
«Alternativas entre sí» en Tintorería, Acabado, Inspección, Abridora y Devanadora.

Lo que no hace todavía: el tiempo de la operación en una alternativa sigue siendo el de Odoo (el de la operación
ajustado por capacidad y eficiencia), no la velocidad del proceso en esa máquina.

Prueba: `tests/test_alternativas.py`.


## 19.0.2.19.0 — 2026-10-27

**Formularios ordenados por la ruta**

Dirección General pidió que, además del árbol, cada formulario muestre la información en el orden en que se usa.
Ningún dato se mueve ni se pierde: cada campo que estaba en un formulario sigue en él (lo revisa el diff de los campos).

- **Ficha de acabado**: arriba dos bloques, «Ficha» (revisión, fecha, rendimiento) y «Ruta del artículo» numerada:
  1. ficha de tejido, 2. crudo, 3. acabado en proceso (kg), 4. tela acabada (m). Botones a la lista vigente, a las
  **listas en kg** y a las **listas en metros** del artículo, contando las archivadas (las listas en kg nacen
  archivadas hasta que Ingeniería las revisa). Pestañas: Tela acabada (se llamaba «Tela Acondicionada», que es la del
  tejido), **Ruta y máquinas** (junta «Operaciones» y «Procesos por máquina»; las operaciones con aviso se marcan),
  Tintorería, Características, Notas (antes debajo de las pestañas). Archivada lleva listón.
- **Ficha de tejido**: «Ficha» (revisión, fecha y quién la elaboró) y «Crudo» (producto, lista de materiales,
  rendimiento y salida de la tela). «Máquina e Hilos» se separa en **Máquina** y **Hilos**; «Especificaciones» se
  llama **Ajustes de tejido** (poleas, tensión, puntos, bastidor, rollo). Archivada lleva listón.
- **Proceso del artículo en la máquina** (Procesos por artículo y Tintorería → Artículos en los jets): «Artículo y
  máquina» con la **unidad del producto** (kg o m) y «Origen del dato» (fecha, fuente). Botón a la **ficha de
  acabado** del artículo, se busque por el «I…» o por la tela en metros. La lista trae la columna Unidad.
- **Configuración de máquina**: la máquina como título, listón **Vigente** y bloque «Vigencia».
- Fórmulas (`quimibond_tintoreria_dosificacion` 1.3.0): el nombre como título, la regla de dosificación a la vista y
  los colorantes marcados en la lista. `quimibond_tintoreria_programacion` 1.4.0 agrega la pestaña **Tiempos por
  jet** a la fórmula.

**Listas** (mismo PR):

- Fichas de tejido: artículo, máquina, crudo con su peso, ancho y rendimiento; avisos de hilos en amarillo y las
  archivadas en gris; orden por artículo y revisión (la más nueva primero).
- Fichas de acabado: tejido → acabado en proceso (kg) → tela acabada (m), peso, ancho y rendimiento; en rojo si el
  encogimiento está fuera de norma. La norma ya no se cambia con un clic en la lista (era un interruptor editable).
- Procesos por artículo y Artículos en los jets: unidad y tipo de máquina a la vista; en gris los que no tienen
  ningún dato capturado.
- Configuraciones de máquina: por máquina y la más reciente primero. Fichas de materia prima: la referencia.

Campos nuevos (calculados, sin columna): `ficha.tecnica.acabado.bom_proceso_count` / `bom_acabado_count`,
`ficha.tecnica.proceso.product_uom_id` / `ficha_acabado_id`. Prueba: `tests/test_procesos.py::test_08_ficha_y_unidad_del_proceso`.


## 19.0.2.18.0 — 2026-10-27

**Procesos con el código en kg**

Desde que la producción va en kg hasta la Clasificación final, el proceso de cada artículo en cada máquina (jets,
devanadoras, abridoras, ramas, inspección) va con el código en kg: el de la tela acabada con la «I» al frente
(`IWJ053Q22JNT160`, DAT P-D02-01). Los datos de producción se pasaron del código en metros al «I…» el 27-oct (los
que no tienen «I…» se quedaron como estaban o, en los jets, se archivaron con sus datos).

- `ficha.tecnica.proceso._ft_codigos(code)`: el código y su par en kg o en metros, con la misma regla que
  `codigo_proceso` (14 o 16 posiciones con J en la 9). Fuera de la regla (entretelas, teñidos) no hay par.
- `_ft_buscar` busca primero el código exacto y, si no hay, el par: una orden o una lista de materiales de la tela
  acabada en metros encuentra el proceso del «I…» (relación de baño, kg por carga, avisos de operación), y al revés.
- El botón «Procesos por máquina» del producto en metros muestra también los procesos de su «I…».
- `qb_costeo` 1.6.4 lee la velocidad de rama de los procesos en «I…» para la tela acabada en metros.

Prueba: `tests/test_procesos.py::test_07_par_kg_metros`.


## 19.0.2.17.0 — 2026-10-27

**Árbol nuevo del menú**

Dirección General aprobó el árbol propuesto el 26-oct. Solo cambian menús y nombres; ningún modelo, campo ni vista de
ficha cambia, y los xmlid se conservan.

```
Fichas técnicas
├─ Tela: Tejido · Acabado
├─ Tintorería: Fórmulas · Tiempos por fórmula y jet · Artículos en los jets
├─ Máquinas: Máquinas · Configuraciones por fecha · Procesos por artículo · Comparativo
├─ Materias primas: Fichas · Propiedades · Hilos por tela y máquina
└─ Configuración (jefes de Fabricación): Tipos de máquina · Tipos de materia prima · Fibras · Unidades ·
   Características · Claves de codificación de artículos · Herramientas (importar tejido, acabado y
   procesos desde Excel, acabados en proceso faltantes, ligado de hilos)
```

- **Herramientas**: las cargas de una sola vez dejan el menú principal. «Importar» (`menu_ft_importar`) es ahora
  Herramientas dentro de Configuración, que ya era solo para `mrp.group_mrp_manager`; ahí pasan también «Acabados en
  proceso faltantes» (antes en Tela) y «Ligado de hilos» (antes en Materias primas).
- **Tintorería**: «Artículos en los jets» (`action_ficha_tecnica_proceso_jet`) es la lista de procesos por artículo
  filtrada al tipo Tintorería y agrupada por jet: relación de baño, kg por carga, tiempo de ciclo y los parámetros de
  la F-P-D01-33. Fórmulas (`quimibond_tintoreria_dosificacion` 1.2.0) y Tiempos por fórmula y jet
  (`quimibond_tintoreria_programacion` 1.3.0) cuelgan de este menú desde sus módulos; antes estaban en Fabricación →
  Configuración, solo para jefes. Ahora los ven los usuarios de Fabricación en solo lectura (los permisos no cambian:
  editar sigue siendo de jefes). Programar Tintorería y Programaciones de Tintorería siguen en Fabricación.
- **Procesos por artículo**: filtros por área (Tintorería, Devanadoras, Abridoras, Ramas, Inspección). «Tabla por
  artículo y máquina» se llama «Comparativo» (acción: «Comparativo por artículo y máquina»).
- **Materias primas**: «Fichas de materia prima» y «Propiedades por material» se acortan a «Fichas» y «Propiedades».
- La dosificación avisa dónde se captura la relación de baño que falta (antes decía «Tintorería > Rendimiento», un
  menú del módulo `quimibond_tintoreria_rendimiento`, que está desinstalado en producción).


## 19.0.2.16.2 — 2026-10-27

**Espesor con 3 decimales**

El espesor de la ficha de tejido (`espesor_acondicionado`, `espesor_acondicionado_tol`) y el de la ficha de acabado
(`espesor_acabado`, `espesor_acabado_tol`) llevan `digits=(16, 3)`, igual que la longitud de malla en 2.16.1:
XJ145Q21HNT098 guarda 0.022 ± 0.002 in y se veía 0.02 ± 0.00. Sin migración. Prueba
`tests/test_longitud_malla.py::test_espesor_tres_decimales`.


## 19.0.2.16.1 — 2026-10-26

**Longitud de malla con 3 decimales**

`longitud_malla_polea1`, `longitud_malla_polea2` y `longitud_malla_tol` llevan `digits=(16, 3)`. El valor ya se
guardaba completo, pero la ficha lo mostraba con 2 decimales: NN053Q66HNT098 se veía 0.21 / 0.35 / +/- 0.00 en
lugar de 0.205 / 0.353 ± 0.002 cm. Sin migración (solo cambia cómo se muestra). Control del desarrollo
(`sgi.dev.process.reading`) ya daba el texto con `%g` y no cambia. Prueba `tests/test_longitud_malla.py`.


## 19.0.2.16.0 — 2026-10-26

**Tintorería en la ficha de acabado**

Dirección General: la tintorería es una **operación de la lista de materiales del acabado** (la orden en kg
lleva devanado, tintorería, abridora, rama e Inspección), no una ficha aparte ni un artículo teñido. La Ficha
técnica de tintorería F-P-D01-33 queda así:

- **Datos del artículo en el jet** (Máquinas → Procesos por artículo, tipo Tintorería): a tiempo de ciclo, kg por
  carga y relación de baño se agregan temperatura, gradiente de subida y de bajada, brazo del plegador (%),
  velocidad y presión de la bomba y acumulador inicial y cargado (%). Sin unidad las que el formato no da:
  las pone Tintorería en Configuración → Tipos de máquina.
- **Volumen de baño** del artículo en el jet: kg por carga × relación de baño (la del artículo o la de la
  máquina). Se calcula.
- **Pestaña «Tintorería»** de la ficha de acabado: el jet de la lista de materiales, el artículo en cada jet y
  la fórmula y auxiliares, que son los componentes asignados a la operación de tintorería. Mientras el teñido
  siga como artículo aparte (posición 9 = I), la fórmula sale de su lista (sin la tela). Avisa si la lista no
  tiene ni jet ni fórmula, si el jet no tiene componentes o si el artículo no tiene datos en ningún jet.


## 19.0.2.15.0 — 2026-10-26

**Medición del ancho fijada en la ficha**

Revisado contra las órdenes de trabajo del último año: un mismo artículo se teje en circulares tubulares y abiertas,
y su ancho sigue la especificación del artículo, no la máquina. WJ044Q22HNT235 (2.30 m de tela abierta según el
listado de Calidad) se tejió ~1,970 veces en abiertas (28, 31–35) y 74 en tubulares (17, 18, 19, 25, 26);
WC090Q11HNT092 (92 cm, rinde como tubo: ~5.9 m/kg acabado) 341 veces en la 23, marcada abierta; WJ047Q21HNT112
(112 cm de tubo) también en la 32, 33 y 35.

- **«Fijar medición del ancho»** (`salida_tela_ficha`, Tubo aplanado / Tela abierta) en la ficha de tejido: si
  se llena, manda; si está vacío, la ficha sigue a la «Salida de la tela» de su máquina.
- **«Ancho medido como»** (`salida_tela`, calculado y guardado) es el que usa el rendimiento: lo fijado en la
  ficha o el dato de la máquina. Se separan en dos campos para que el formulario no fije nada por su cuenta al
  cambiar la máquina.
- Sin migración: las fichas existentes siguen a su máquina hasta que se fije algo.
- Pruebas: `tests/test_rendimiento.py` (`test_04_medicion_del_ancho_fijada_en_la_ficha`).


## 19.0.2.14.0 — 2026-10-26

**Salida de la tela de la circular: tubular o abierta**

Dirección General vio que WD040Q46HNT098 marcaba **25.51 m/kg**. La fórmula
estaba bien (1000 / (40 g/m² × 0.98 m)), pero los 98 cm de las circulares de
30" son el **tubo aplanado** (dos capas), no la tela abierta. Contra la
producción real (metros acabados ÷ kg teñidos que consumió la orden):

| Artículo | Ficha (antes) | Con ancho abierto | Real ya acabado |
|---|---:|---:|---:|
| WD040Q46HNT098 (40 g/m², 98 cm, 30") | 25.51 | 12.76 | ~13.9 (WD040Q46JNT159) |
| WN048Q66HNT098 (50 g/m², 98 cm, 30") | 20.41 | 10.20 | ~10.3 (WN055Q66JNT162) |

Tubular o abierta depende de cómo enrolla la máquina, no del artículo
(decisión de Jose, 2026-10-26):

- Parámetro nuevo de la circular **«Salida de la tela»** (`salida_tela`,
  texto con opciones «Tubular, Abierta»), en la configuración por fecha como la
  galga y el diámetro: si cambia el enrollador, se registra una configuración
  nueva con su fecha.
- La ficha de tejido lo toma de la configuración con que se elaboró
  (`salida_tela`, calculado y guardado). Con «Tubular» el rendimiento usa el
  **doble** del ancho. Sin dato en la máquina, el ancho se toma como abierto y
  la ficha lo avisa.
- Ni el peso ni el ancho capturados cambian; los rendimientos forzados a mano
  no se tocan. Capturar el dato en la máquina recalcula sus fichas.
- Datos (por MCP, al desplegar): «Tubular» en las circulares de 30" con
  fichas (1–4, 7–9, 14–16, 19–23, 25–27, 30) y en la 17 y la 18 (32",
  confirmado por Jose); «Abierta» en las demás de 32" (28, 31–37). Las que no
  tienen fichas (5, 6, 24, 29, 38, 39, 40) quedan vacías hasta que la planta lo
  diga.
- Con la 17 y la 18 tubulares, **WJ047Q21HNT112** (102 cm) cuadra: 8.75 m/kg
  contra ~9.3 real ya acabado. En cambio las fichas de **WJ044Q22HNT235** en
  esas dos máquinas (218 cm) quedan en 4.23 m/kg y la producción real da ~11
  ya acabado: su ancho es de tela abierta. El rendimiento del producto no
  cambia (la ficha de referencia es la de la circular 37, abierta), pero esas
  dos fichas las revisa la planta.
- Efecto en tintorería: el grupo de cargas del jet sale bien (WD040 pasa de
  «fuera de los grupos: capacidad general» al grupo C).
- Pruebas: `tests/test_rendimiento.py` (`test_03_salida_de_la_tela_de_la_maquina`).


## 19.0.2.13.2 — 2026-10-21

**Inspección dentro de la orden en kg**

Revisión de José Sacramento (v5 de su diseño): Inspección es una operación de
la orden en kg (Devanado → Tintorería → Abridora → Rama → Inspección) y la
orden en metros es la Clasificación final (empaque). Sin cambios de
comportamiento: el README («Modelo de producción vigente», con las reglas de
relación de baño, tiempo de ciclo, bandas, duración de rama, merma y alertas
acordadas), la ayuda del acabado en proceso y los avisos de la ficha de
acabado dicen «Clasificación final» donde decían «Inspección».


## 19.0.2.13.1 — 2026-10-20

**Documentación del modelo**

Sin cambios de comportamiento. Resumen «Modelo de producción vigente» al
principio de este README (las secciones 2.6.0 y 2.9.0 quedan como historia), y
la ayuda del campo «Orden con teñido» ya no dice «producto único de acabado».


## 19.0.2.13.0 — 2026-10-19

**Artículo en kg según la DAT y alta de los que faltan**

Decisiones de Dirección (2026-10-19):

- **Código:** el artículo en kg sigue la regla oficial, la **DAT P-D02-01
  rev. 05** (documento controlado del SGI): posición 1 = unidad, **«I» =
  kilogramos**, sin letra = metros. El de `WJ045Q22JNT160` (m) es
  `IWJ045Q22JNT160` (kg). No se crean letras nuevas (se descartó una K en la
  operación, que no está en la DAT). La «I» del frente no es la operación
  «teñido» (esa va en la posición 9 del código sin prefijo).
- **Sin inspeccionar contra listo:** es el mismo producto; se distingue por
  **ubicación** («Por inspeccionar» contra Producto terminado), no por código.
  Los 96 «I…» que ya existen se venden en kg (435 líneas y $5.1 millones en el
  último año) y siguen igual: la venta en kg sale de Producto terminado. Las
  rutas para que Ventas no tome de «Por inspeccionar» son configuración de
  inventario.
- **Inspección por orden** (una por orden de acabado): para la venta en
  metros, consume el «I…» en kg y produce la tela acabada en metros medidos,
  con el mismo lote; para la venta en kg, un traslado con revisión de calidad a
  Producto terminado.
- **Alta desde C1** (SGI 57.160.0) para los artículos nuevos.

En el módulo:

- La ficha de acabado **liga sola** el «I…» al crearse si existe; si no, el
  aviso dice el código que falta.
- **Tela → Acabados en proceso faltantes**: lista las telas acabadas en metros
  de la compañía cuyo «I…» no existe; «Crear los seleccionados» los crea en kg
  con el mismo nombre, la categoría, el seguimiento y las rutas de la tela
  acabada, sin venta ni compra (Ventas lo habilita si se vende en kg), y los
  liga a sus fichas de acabado.
- Pruebas: `tests/test_acabado_proceso.py`.


## 19.0.2.12.0 — 2026-10-19

**Producción en kg hasta Inspección: acabado en proceso**

Decisión de Dirección (2026-10-19): **toda la producción va en kg hasta
Inspección**. Corrige la idea de 2.9.0 de un solo producto de acabado en kg: la
tela acabada se vende en metros (476 productos J en metros y $13.9 millones de
venta en el último año, contra 20 en kg), así que ventas, precios y CFDI no
cambian. Cada artículo tiene dos productos, ligados en la ficha y no por la
posición 9 del código:

| Paso | Produce | Unidad |
|---|---|---|
| Tejido | Crudo (H) | kg |
| Tintorería | Teñido (I) | kg |
| Rama, termofijado, estiramiento | **Acabado en proceso** | kg |
| Inspección | Tela acabada (J), la que se vende | m medidos en el rollo |

- **`product_proceso_id`** («Producto — Acabado en proceso (kg)») en la ficha
  de acabado, junto a la tela acabada. Se sugiere por código y se liga con
  «Usar el sugerido»; el importador de acabado lo liga solo si la ficha no
  tiene uno. (2.13.0 explica la regla del código: es la de la DAT P-D02-01.)
- **Aviso** en la ficha si falta, si no está en kg, si es el mismo producto que
  la tela acabada, si otra ficha ya lo usa o si la lista de materiales de la
  tela acabada (la de Inspección) no lo consume. Filtro «Sin acabado en proceso
  (kg)».
- El crudo y las operaciones se encuentran bajando por el acabado en proceso;
  el rendimiento (`_ft_rendimiento`), los procesos por máquina y el botón de
  ficha del producto reconocen también el acabado en proceso.
- Pendiente de Dirección: Inspección como operación propia (hoy Acabado entrega
  directo en metros) y quién da de alta productos y listas de materiales.
- Pruebas: `tests/test_acabado_proceso.py`.


## 19.0.2.11.0 — 2026-10-19

**Rendimiento de tela tejida guardado y ficha de referencia**

Acordado con José Sacramento (implementación de acabado y tintorería):

- **`rendimiento_tela_tejida`** (m/kg) en la ficha de tejido es un campo
  **calculado y guardado**: 1000 / (peso g/m² × ancho en m) de la tela
  acondicionada, con el ancho convertido por su unidad del catálogo (0 si falta
  un dato o el ancho cae fuera de 0.3 a 4 m). Se puede escribir a mano: queda
  fijo («Rendimiento forzado») hasta que se desmarque. Lleva el mismo nombre
  que el campo capturado de la rama `consolti`, para que su código lo lea sin
  cambios. `_ft_rendimiento()` (tintorería, cargas por jet, SGI) lo devuelve.
  Al actualizar, Odoo lo calcula para todas las fichas existentes.
- **Ficha de referencia** de un producto (`_ft_de_producto`, que usan el
  rendimiento, la galga del artículo y la ficha de acabado): con varias
  máquinas, la de **revisión más alta**; entre máquinas de la misma revisión,
  la de elaboración más reciente. En producción el peso y el ancho de cada
  artículo y revisión son iguales en todas sus máquinas, así que el
  rendimiento no depende de cuál se tome.
- Pruebas: `tests/test_rendimiento.py`.


## 19.0.2.10.0 — 2026-10-19

**Unidades del catálogo, no texto**

Las unidades de las fichas eran texto: «2.18 cm» que eran metros dejaba sin
rendimiento a tintorería (WJ044Q22HNT235). Desde 2.10.0 son un catálogo
(`ficha.tecnica.unidad`, Fichas técnicas → Configuración → Unidades).

- **Por qué no en Inventario**: las unidades de Inventario (`uom.uom`) son las
  que se ofrecen al elegir la unidad de un producto; crear ahí rpm, Ne, cN/dtex
  o PTO las pondría al alcance de cualquier producto. El catálogo propio liga
  cada unidad a su **unidad de Inventario cuando existe** (cm, mm, m, in, kg,
  g, L, h, min) para convertir; las técnicas (g/m², %, PTO, cN, N/5 cm,
  /10 cm, /in, °, m/kg, dtex, den, Ne, cN/dtex, cN/tex, vueltas/m, nudos/m,
  /km, αe, rpm, m/min, L/kg) viven solo aquí.
- **Dónde**: las 18 unidades de tolerancia de la ficha de tejido, las 7 de la
  de acabado, la unidad de los parámetros (máquina, artículo y materia prima)
  y la del catálogo de características. Cada una es un campo `…_id` junto a su
  texto anterior.
- **El texto se conserva sincronizado** (lo leen el SGI, Consolti y los
  importadores): elegir la unidad escribe su símbolo; un texto que llega del
  Excel o de otro módulo se liga solo por símbolo o por «También se escribe»
  (los alias que ya hay en producción: gr, g/m2, PTO, /plg…). En columnas y
  mallas «in» es **por pulgada** (/in). Un texto que no está en el catálogo se
  queda como está y la ficha lo avisa («Aviso de unidades»); se resuelve dando
  de alta la unidad o el alias.
- Los renglones de característica (`ficha.tecnica.spec` y los del SGI) siguen
  copiando la unidad de su característica del catálogo como texto: no se
  agregó campo al mixin compartido con el SGI, porque sus tablas solo se
  actualizan al actualizar el SGI.
- **Rendimiento**: el ancho se convierte a metros con la unidad del catálogo;
  sin ella, con el texto, como antes. Corregir la unidad de WJ044Q22HNT235 a
  «m» le da su rendimiento a tintorería.
- **Migración** (`19.0.2.10.0/post-migrate.py`): liga a su unidad los textos
  que ya existen escribiendo solo la columna nueva; **el texto de origen no se
  toca** («gr» sigue siendo «gr»). Los textos sin unidad se reportan en el log
  (nivel info, para no pintar el build). En producción todos los textos
  vistos (cm, g, gr, cN, PTO, kg, g/m2, in, m, mm, % y los del catálogo de
  características) tienen unidad.
- Pruebas: `tests/test_unidades.py`.
- **2.10.1** (2026-10-19): el minuto ya no se liga a `uom.product_uom_minute`.
  Esa unidad no existe en la base de producción (viene de versiones de Odoo
  anteriores) y el build de `main` en Odoo.sh se cayó al cargar el catálogo
  («External ID not found»). El resto de las unidades de Inventario que usa el
  catálogo (cm, mm, m, in, kg, g, L, h) se verificó por MCP en producción.
- **2.10.2** (2026-10-19): las fichas de tejido y de acabado no abrían en
  producción («Can not parse python expression: ({\\'no_create\\': True})»):
  el cambio de 2.10.0 dejó diagonales sobrantes en el `options` de los 25
  campos de unidad. Ni el build ni las pruebas lo ven porque la expresión la
  evalúa el navegador. `tools/check_odoo_views.py` ahora revisa que cada
  `options`, `context`, `domain`, `invisible`, `readonly`… de las vistas sea
  una expresión de Python válida.


## 19.0.2.9.0 — 2026-10-19

**La cadena completa: materias primas, hilos ligados y acabado con su ruta**

Dirección: «Hoy no puedo ligar un hilo a sus propiedades, que están dentro de
un producto, que está dentro de una máquina.» Desde 2.9.0 la cadena se
recorre en los dos sentidos: **máquina → configuración vigente → procesos →
ficha de tejido / acabado → hilos → propiedades**, y desde un hilo, qué telas
lo usan, en qué máquinas y con qué parámetros.

- **Ficha de materia prima** (`ficha.tecnica.material`, Fichas técnicas →
  Materias primas): una por producto (hilo, químico, colorante), con el
  **mismo motor de parámetros que las máquinas**. El tipo
  (`ficha.tecnica.maquina.tipo`) ahora tiene **clase** (máquina / materia
  prima) y sus parámetros son de ámbito «De la materia prima»; un material
  nuevo no necesita código (Configuración → Tipos de materia prima). Un
  parámetro de texto puede llevar **opciones** (S, Z, Sin torsión): el valor
  se guarda como la opción y uno fuera de la lista es un error.
- **Tipos que trae el módulo** (Jose: «usa las mejores prácticas»), con su
  norma en «Cómo se mide»:
  - *Hilo de filamento* (75/36): título (den), filamentos, cabos, textura
    (SET / stretch / semistretch / rígido FDY / aire ATY), sentido y vueltas
    de torsión, entrelazado, lustre, color, tenacidad (cN/dtex), elongación,
    contracción de rizo y encogimiento en agua hirviendo.
  - *Hilo hilado* (22/1): título (Ne), cabos, sistema de hilatura, sentido,
    vueltas y coeficiente de torsión, color, tenacidad (cN/tex), elongación,
    CVm, imperfecciones (IPI) y pilosidad.
  - *Químico* y *Colorante*: sin propiedades; las da de alta la planta.
  - La **composición** va en renglones de fibra (siglas ISO 2076: PES, CO,
    PA, EL, CV, PP; Configuración → Fibras) con % y «reciclado»; la ficha
    avisa si no suma 100.
- **Proponer desde el nombre**: el botón de la ficha (y la acción «Crear
  ficha de materia prima» de la lista de productos) llena solo lo que dice el
  nombre: «HILO POLIÉSTER 75/36 STRETCH TORSIÓN Z» → 75 den, 36 filamentos,
  texturizado stretch, torsión Z, 100 % PES. Una mezcla sin proporción en el
  nombre («PES/CO 22/1») queda sin composición. Lo que ya tiene dato no se
  toca; lo demás queda vacío.
- **Hilos de la ficha de tejido**: cada renglón es el **producto** del hilo,
  con su %, polea, alimentadores, secuencia de alimentación, consumo (cm/vta),
  longitud de malla, proveedor (solo entre los proveedores del producto) y
  lote de inventario. Tipo, título, torsión y lote en texto quedan como dato
  anterior, de solo lectura una vez ligado. Las columnas fijas (polea 1 y 2,
  etc.) no cambian: el SGI y Consolti las leen.
- **Cotejo con la lista de materiales del crudo**: la ficha elige su lista
  (el crudo puede tener varias, alternativas por hilo o proveedor; vacía = la
  principal) y avisa si un hilo no tiene producto, falta o sobra, si su %
  difiere más de 1 punto del de la lista o si los % no suman 100. Filtro «Con
  aviso de hilos».
- **Ligado de hilos** (Materias primas → Ligado de hilos, o el botón «Ligar
  hilos» de la ficha): reporte de solo lectura con el candidato de cada
  renglón según la lista de materiales (título, torsión, textura, color y,
  si hay varios, el %). «Ligar los de candidato único» escribe solo el
  producto (y el lote si existe en inventario); los que tienen varios
  candidatos, solo están en otra lista del crudo o fuera de sus listas se
  deciden en la ficha. Simulado con producción (124 hilos de fichas activas):
  122 con candidato único; los 2 de WC090Q11HNT092 piden elegir en la ficha
  la lista «150/48 stretch» (la principal es 100 % 75/36). El importador de
  tejido liga solo los de candidato único y, al reimportar, actualiza el
  renglón del mismo número en vez de borrarlo.
- **Configuración de la máquina**: «Ligar a la configuración vigente» (botón
  y acción de la lista) liga las fichas sin configuración a la vigente a su
  fecha de elaboración (hoy si no tiene) cuando sus datos de máquina no la
  contradicen; un dato vacío de la configuración ya **no borra** el de la
  ficha. En producción: 70 de 79 se ligan; 8 tienen un dato distinto (agujas
  1748 contra 1740 en las circulares 19, 21, 22, 25 y 26 de la primera
  carga; alimentadores 120 contra 90 en la 21 y 22; 96 contra 128 en la 28)
  y una no tiene máquina. Filtro «Sin configuración de máquina».
- **Navegación**: hilo (producto) → «Ficha de materia prima» y «Telas que lo
  usan»; ficha de materia prima → telas, máquinas y pestaña «Dónde se usa»;
  ficha de tejido → máquina, lista de materiales y fichas de sus hilos;
  máquina → «Hilos». Tablas dinámicas: Propiedades por material (material ×
  propiedad) e Hilos por tela y máquina (hilo × máquina).
- **Personas**: jefe de manufactura y auxiliar de procesos son empleados
  (`hr.employee`; el módulo depende de `hr`); el texto anterior queda de
  solo lectura (vacío en producción).
- **Ficha de acabado lista para el producto único en kg**: muestra su
  **crudo** (bajando por la lista de materiales hasta el primer componente
  con ficha de tejido; avisa si la ficha se basa en otro tejido) y la pestaña
  **Operaciones**: las de su lista de materiales y sus intermedios, con
  máquina, tipo y el proceso del artículo en esa máquina; avisa las que caen
  en una máquina cuyo tipo pide datos del artículo y no tienen proceso.
- **Jets**: datos del artículo en el jet (proceso): tiempo de ciclo (h), kg
  por carga y relación de baño del artículo (L/kg). Los kg por carga del
  artículo ganan sobre la capacidad por grupo de rendimiento en el aviso de
  carga y en «Cargas por jet»; la relación de baño del artículo gana sobre la
  de la máquina (`mrp.workcenter._ft_relacion_bano(producto)`, que también
  lee «1:10» de la configuración). `quimibond_tintoreria_rendimiento` sigue
  igual; su tabla repite capacidades y RB de la configuración del jet y
  conviene retirarla cuando el cálculo de split lea la ficha.
- **Limpieza**: etiquetas duplicadas que pintaban de naranja el build
  («No. de máquinas», «Resumen de parámetros», «No. de fichas de tejido»).
  Procesos: filtros «Sin producto en Odoo» y «Sin velocidad» (en producción,
  12 sin producto y 5 sin velocidad).
- Sin migración: todo son columnas y modelos nuevos; los datos de origen no
  se tocan. Pruebas: `tests/test_materia_prima.py`,
  `tests/test_hilos_ligados.py`, `tests/test_acabado_ruta.py`.
- **Pendiente**: parámetros de abridora y devanadora (los da la planta);
  marca y modelo de la máquina desde el equipo de mantenimiento. Unidades:
  2.10.0.
- **Para `qb_costeo`**: `centros_esperados` decide la ruta por la letra de
  etapa del código (H, I, J); con el producto único (J con el crudo H) deja
  fuera la tintorería: debe leer las operaciones de la ruta, como ya hace
  `_centro_aplica`. `_ficha` y el driver `m_velocidad` solo dan horas de rama
  a productos en metros: para kg, convertir con el rendimiento de la ficha
  (`product._ft_rendimiento()`). `kg_ciclo` debería tomar `tiempo_ciclo` y
  `kg_carga` del proceso del artículo en el jet antes que los del centro.
- **Para el SGI**: la corrida de muestra (57.154.0) pasa de crudo → teñido →
  acabado a crudo → acabado; el checklist puede usar el aviso de hilos
  (`ficha.tecnica.tejido._ft_bom_avisos()`). Lo demás no cambia (las
  columnas fijas se conservan).


## 19.0.2.8.0 — 2026-10-14

**Proceso del artículo en la máquina**

La configuración por fecha guarda lo que es **de la máquina**. Hay datos que
son **del artículo en esa máquina**: Producción mide la rama en metros por
minuto del artículo programado («XJ140Q21JNT165 pasa en rama Unitech a 18
m/min: 1,080 m en una hora; un baño de 4,800 m en 4:44 h», Guadalupe Ramos,
2026-10-14). Lo mismo vendrá de tintorería (tiempo de ciclo por jet),
inspección y las demás áreas. Por eso el modelo es genérico:

- **Ámbito del parámetro** (`ficha.tecnica.maquina.parametro.ambito`): «De
  la máquina» (default; va en la configuración por fecha, como siempre) o
  «Del artículo en la máquina». Se da de alta en Configuración → Tipos de
  máquina. Un parámetro con valores capturados no cambia de ámbito.
- **Proceso** (`ficha.tecnica.proceso`): un artículo (código; se liga al
  producto si la referencia existe una sola vez) en una máquina, único por
  artículo y máquina, con un valor por parámetro del artículo del tipo de la
  máquina (`ficha.tecnica.proceso.valor`), fecha del dato, fuente y notas.
  Que exista dice que el artículo **corre en esa máquina**; un valor vacío es
  un dato que no se ha dado, no un cero. Los dos modelos de valores comparten
  `ficha.tecnica.valor.mixin`.
- **Cálculos**: un parámetro `velocidad` en m/min da m/hora (× 60) y, con
  `merma` (%), m/hora netos. La máquina muestra el **promedio** de cada
  parámetro numérico entre sus artículos (calculado, no capturado) y un botón
  «Artículos».
- **Dónde se ve**: Máquinas → Procesos por artículo; Máquinas → Tabla por
  artículo y máquina (tabla dinámica artículo × máquina de un parámetro, como
  las hojas de la planta); pestaña «Procesos por máquina» en la ficha de
  acabado; botón en el producto.
- **Importar** (Importar → Procesos desde Excel): una fila por artículo y
  máquina; columnas «Artículo» y «Máquina» (código o nombre del centro de
  trabajo) y una por parámetro, por clave o nombre («Velocidad (m/min)»);
  opcionales «Fecha», «Fuente», «Notas». Una celda vacía no borra.
- **Para el código que siga** (capacidad, duración esperada de la orden de
  trabajo): `ficha.tecnica.proceso._ft_buscar(articulo_o_producto, maquina)`
  y `proceso._ft_value('velocidad')`.
- Sin migración: la columna `ambito` nace con «De la máquina» en todos los
  parámetros existentes.
- **2.8.1** (2026-10-16): el botón «Procesos por máquina» también funciona en
  la ficha de la variante. `product.product` hereda los campos de la
  plantilla pero no sus métodos, y Odoo marcaba la vista de variante como
  inválida al actualizar («action_ft_procesos no es una acción válida en
  product.product»).


## 19.0.2.7.0 — 2026-10-13

**Una ficha por máquina y menús**

- **Una ficha de tejido por artículo, revisión y máquina.** Los formatos de
  la planta llevan una hoja por máquina: F-IT-P-P01-08-05 (2017-2018, «Ficha
  técnica de control de proceso») y F-IT-P-P01-08-04 (julio 2025, «Ficha
  técnica de proceso tejido circular»). El mismo artículo en la circular 15 y
  en la 26 lleva otros ajustes (poleas, punto de cilindro, tensión, RPM). La
  restricción pasa de `unique(articulo, revision)` a
  `unique(articulo, revision, maquina_tejido)` con el mismo nombre, así que
  el update la reemplaza. El nombre de la ficha muestra la máquina
  («WJ044Q22HNT235 · CIRCULAR 31»).
- El importador de tejido empata por artículo, revisión y máquina; la
  máquina del Excel se liga por nombre o código (un `31.0` de celda numérica
  cuenta como `31`; si el código se repite en otro tipo de máquina, gana la
  circular). El de acabado toma la ficha de tejido más reciente del artículo.
- **Menús**: todos en `views/ficha_tecnica_menus.xml`, al final del
  manifest. App «Fichas técnicas» con ícono: Tela, Máquinas (lista de
  centros de trabajo con tipo, agrupada por tipo), Importar y Configuración.
  Antes los importadores iban al primer nivel y las configuraciones de
  máquina estaban dentro de Configuración (solo gerentes).
- Sin migración.


## 19.0.2.6.0 — 2026-10-13

**Listo para el producto único de acabado en kg**

> Afinado en 2.13.x: kg hasta la Clasificación final y la tela acabada en metros (ver «Modelo de producción vigente» arriba).

Decisión de Jose: los productos de tintorería se van a dejar de usar; habrá
**un producto de acabado en kg** con todas las operaciones en su ruta, desde
que se recibe de tejido hasta que sale de inspección. Sin cambiar lo que hoy
funciona con las órdenes TL/OP-TIN:

- **Aviso de carga en la orden de trabajo del jet**: si una orden de trabajo
  cae en un jet (tipo de máquina «Tintorería») y la orden de fabricación trae
  más kg de los que caben en una carga (según el grupo de rendimiento o la
  capacidad general), la orden de trabajo lo avisa como el de galga: banner,
  renglón amarillo, ventana al cambiar la máquina y el filtro «Con aviso de
  máquina» (antes «Galga distinta a la máquina»).
- **Pestaña «Cargas por jet»** también en una orden con orden de trabajo en un
  jet; el jet resaltado es el de la orden de trabajo y el campo «Jet» manual
  se oculta.
- **Rendimiento por la ficha de acabado**: si el producto no tiene ficha de
  tejido propia (caso del producto de acabado), se toma la de tejido en que
  se basa su ficha de acabado. El rendimiento de tintorería sigue siendo el
  de tejido (regla de los dos rendimientos).
- Pendiente para cuando exista el producto único: la corrida de muestra del
  SGI (57.154.0) arma crudo → teñido → acabado y tendrá que pasar a crudo →
  acabado con la ruta completa.
- Para el SGI (C1, 57.158.0) el centro de trabajo expone dos métodos:
  `_ft_circulares_con_galga(galga, day)` (circulares cuya configuración
  vigente corre esa galga) y `_ft_aviso_para(producto, kg, day)` (el texto
  del aviso de galga o de carga para un producto en esa máquina, sin orden de
  trabajo). La orden de trabajo usa el mismo método, así que el aviso del
  checklist, la corrida de muestra y la producción dicen lo mismo.


## 19.0.2.5.0 — 2026-10-13

**Avisos de máquina en producción**

Primeros usos de la ficha de la máquina en la planta. Son **avisos**, no
bloqueos: la decisión sigue siendo de la planta.

- **Galga al programar tejido** (`mrp.workorder.ft_aviso_maquina`): si la
  orden de trabajo va a una circular cuya configuración vigente (a la fecha
  de inicio) corre otra galga que la del artículo, la orden lo avisa en la
  ficha, en la lista de órdenes de trabajo (renglón amarillo y columna
  «Aviso de máquina»), al cambiar la máquina (ventana de aviso) y con el
  filtro «Galga distinta a la máquina». La orden de fabricación repite el
  aviso. La galga del artículo sale de su ficha de tejido («Galga del
  artículo», o la galga con la que se elaboró) y, si no hay ficha, de las
  posiciones 7 y 8 del código con el catálogo de claves de galga
  (DAT P-D02-01: 21 a 30 = galga 18, 46 a 55 = galga 24, 66 a 75 = galga 28…).
- **Cargas por jet en tintorería** (`mrp.production`): las órdenes de
  tintorería no llevan órdenes de trabajo, así que la orden de fabricación
  trae la pestaña «Cargas por jet»: por cada jet, la capacidad por carga que
  aplica y cuántas cargas son. La capacidad sale de la configuración vigente
  del jet: la del grupo de rendimiento de la tela (A de 3 a menos de 7, B de
  7 a menos de 11, C de 11 a 15 m/kg; hoja «CAP DE CARGAS») y, sin
  rendimiento, la capacidad general. El rendimiento sale de la ficha de
  tejido: 1000 / (peso g/m² × ancho m); un ancho fuera de 0.3 a 4 m no se
  usa. Si se elige el **Jet** de la orden, avisa cuando la orden no cabe en
  una carga o el jet no tiene capacidad para ese grupo.
- Qué órdenes son de tintorería lo dice el tipo de operación («Calcular
  cargas por jet»). La migración `19.0.2.5.0/post-migrate.py` lo prende en
  los tipos de fabricación cuyo nombre dice «Tintorería».


## 19.0.2.4.0 — 2026-10-13

**Ficha de la máquina para cualquier tipo de máquina**

Decisión de Jose: la ficha de la máquina no es solo de tejido; cambia con el
tipo de máquina (tejido, tintorería, acabado, inspección, abridora,
devanadora…).

- **Tipos de máquina** (Configuración → Tipos de máquina,
  `ficha.tecnica.maquina.tipo`): cada tipo tiene su lista de **parámetros**
  (`ficha.tecnica.maquina.parametro`: clave, nombre, unidad, numérico o
  texto, cómo se mide). El módulo trae seis tipos (tejido circular,
  tintorería, acabado, inspección, abridora, devanadora) y **solo los
  parámetros de tejido circular** (diámetro, galga, agujas, alimentadores,
  velocidad máxima). Los de los demás tipos los da de alta la planta: no se
  inventan. Se pueden agregar tipos (carda, fusionadora, rama…).
- **Centro de trabajo**: campo «Tipo de máquina» en la pestaña «Ficha de la
  máquina», junto a marca y modelo. Si una máquina sin tipo recibe su
  primera configuración, toma el tipo de esa configuración.
- **Configuración con fecha**: un renglón por parámetro activo de su tipo
  (`ficha.tecnica.maquina.valor`), con valor numérico o texto. Al cambiar el
  tipo se rehacen los renglones. Un parámetro nuevo aparece en las
  configuraciones que se creen después; uno con valores capturados no se
  borra (se archiva).
- **Tejido**: galga, diámetro, agujas, alimentadores y velocidad máxima
  siguen como columnas de la configuración, calculadas desde los valores con
  las claves `galga`, `diametro`, `no_agujas`, `no_alimentadores` y
  `velocidad_max` (y se pueden escribir directo: crean o ajustan el valor).
  La ficha de tejido y la búsqueda de máquinas por galga no cambian.
- La migración `19.0.2.4.0/post-migrate.py` expone al MCP los cuatro
  modelos (lectura, alta y edición). No asigna tipos ni crea configuraciones.


## 19.0.2.3.0 — 2026-10-13

**Ficha de la máquina: configuraciones por fecha**

Decisión de Jose: los datos de una circular son de la máquina, no del
artículo, y cambian con el cilindro.

- **En el centro de trabajo** (pestaña «Ficha de la máquina»): marca y
  modelo, y las **configuraciones con fecha** (`ficha.tecnica.maquina.config`):
  diámetro (in), galga, agujas, alimentadores y velocidad máxima, «vigente
  desde» y el motivo (alta, cambio de cilindro). La vigente es la de fecha más
  reciente que ya empezó. También en Ficha técnica → Configuración →
  Configuraciones de máquina.
- **La ficha de tejido** guarda la configuración con la que se elaboró: al
  poner la máquina y la fecha de elaboración se elige sola la vigente a esa
  fecha, y de ella salen galga, diámetro, agujas, alimentadores y marca (en
  solo lectura). Un cambio de cilindro posterior no altera las fichas
  anteriores. La velocidad sigue siendo de la ficha (es del proceso); si
  supera la máxima de la configuración, la ficha lo avisa.
- **Galga del artículo**: si se captura, la lista de máquinas solo ofrece las
  que hoy corren esa galga.
- Una configuración que ya usa alguna ficha no se borra: se registra otra con
  su fecha.
- `diametro` de la ficha de tejido pasa de texto a número
  (`migrations/19.0.2.3.0/pre-migrate.py`).


## 19.0.2.2.0 — 2026-10-13

**Máquina y tolerancias numéricas**

Decisión de Jose: una sola ficha por proceso, la de este módulo. El SGI
(`quimibond_sgi` 57.155.0) le agrega la capa de control del desarrollo
(proyecto, orden, quién propuso, validó y midió, y el valor real de cada
parámetro) y deja de usar su ficha de proceso por máquina.

- **Máquina** (`maquina_tejido`) es el centro de trabajo de Odoo
  (`mrp.workcenter`). Lo que se capturó como texto antes de 2.2.0 queda en
  `maquina_tejido_texto` (solo lectura, dato histórico). Al importar del
  Excel, la columna `Máquina` se liga al centro de trabajo con ese nombre o
  código; si no hay uno solo, se guarda el texto y la importación lo avisa.
- **Tolerancias**: las que eran texto ahora son número. La de peso (tela
  acondicionada y acabada) tiene dos: arriba (`*_tol`) y abajo
  (`*_tol_minus`); con la de abajo en 0 la tolerancia es ± la de arriba. En
  el Excel se sigue aceptando «+12 / -6».
- La migración `19.0.2.2.0/pre-migrate.py` conserva los textos que no se
  puedan leer como número en una columna `<campo>_texto_2_1` y los reporta
  en el log.


## 19.0.2.1.0

**Características con dos juegos de límites**

Desde 2.1.0 el módulo es dueño del **catálogo de características** y de las
**claves de codificación de artículos**, y cada ficha de tejido y de acabado
lleva una pestaña «Características» con un renglón por característica:

| Columna | Qué guarda |
|---|---|
| Característica | Del catálogo (`ficha.tecnica.caracteristica`: clave estable, nombre en español e inglés, tipo de dato numérico / cualitativo / sí-no, unidad, método o norma); un renglón sin catálogo se escribe libre |
| Dirección y posición | Largo / ancho; izquierda / centro / derecha |
| Especificación del cliente | Nominal y límite: nominal ± tolerancia (en unidades o en %), máximo o mínimo. Texto solo en las cualitativas |
| Control interno | Margen más cerrado sobre el mismo nominal. **Nunca se imprime al cliente**; el certificado y las Especificaciones del producto salen de la especificación del cliente |
| En especificación del cliente / En certificado | Qué renglones van a cada documento |

Los límites viven en el mixin `ficha.tecnica.caracteristica.mixin`
(`_result_for(valor)` devuelve `cumple`, `desviacion` o `no_conforme`;
`_limit_vals()` copia un renglón de un documento a otro). El SGI de
`quimibond_sgi` (tabla de características del proyecto de desarrollo, C1)
usa el mismo catálogo y el mismo mixin, de modo que al liberar un artículo
los renglones del proyecto pasan a su ficha sin recaptura.

Las claves de codificación (`ficha.tecnica.clave.codigo`) transcriben el DAT
P-D02-01 rev. 05: composición, dibujo, tipo de hilo, galga por rango
(`gauge_code(18)` → `'21'`, `gauge_from_code('22')` → `18`), operación, color
y acabado. Catálogo y claves se siembran con `noupdate` y se editan en
**Fichas técnicas → Configuración** (gerentes de Fabricación).
Pruebas: `tests/test_caracteristicas.py` (corren en el CI).
