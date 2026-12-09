# quimibond_tintoreria_programacion

Programación de Tintorería (Odoo SH 19) — diseño técnico v5.3, §17.

## Qué hace
1. Las MOs del Producto A (kg; **código de la tela acabada con «I» al frente**, DAT P-D02-01 rev. 05) llegan por MPS/MTO por el total; **sin** calcular tamaño de baño.
2. **Manufactura → Programar Tintorería** (o el botón en la MO / acción de lista): Tintorería asigna el HTJ de cada orden.
3. Al confirmar:
   - **Rendimiento:** el de **tejido** del producto, `product._ft_rendimiento()` (módulo de fichas). Con él se obtiene la banda A/B/C usando `GRUPOS` de las fichas (A 3–<7, B 7–<11, C 11–16; el límite inferior pertenece a la banda).
   - **Capacidad por baño** (fuente única: configuración vigente del jet en las fichas técnicas):
     1. si el artículo tiene «kg por carga» en ese jet, ese valor manda;
     2. jet con bandas capturadas: capacidad de la banda (no mayor que la capacidad general); se **bloquea** si la banda es N/A o el rendimiento cae fuera de las bandas;
     3. jet sin bandas capturadas (p. ej. HTJ5): capacidad general, con aviso en el chatter.
   - `n = ceil(kg / capacidad)`; el reparto es **por rollos completos** (ver 1.9.0); sin componente de crudo de tejido se conserva el reparto simétrico `kg / n`, todos en el mismo HTJ.
   - Si `n > 1` se usa la división nativa `mrp.production._split_productions` (conserva los enlaces MTO hacia la MO en metros).
   - **Duración de Tintorería (por baño; cada orden es un baño):** se fija en la workorder de Tintorería de cada MO con el primer dato disponible: (1) *Tiempo de ciclo* del artículo en ese jet (proceso del artículo en la ficha técnica; la ficha lo guarda en **horas**, se convierte a minutos); (2) minutos de la fórmula de la BoM en ese HTJ (`tintoreria.formula.tiempo`, menú Fichas técnicas → Tintorería → Tiempos por fórmula y jet); (3) la operación de Tintorería de la BoM, con aviso en el chatter de cada orden: su tiempo es el de Odoo (manual o calculado por historial, 1.6.0), por unidad de la BoM (en las listas en kg, minutos por kg), y se multiplica por los kg del baño (1.5.0). Si no existe ninguno, la programación se bloquea. El asistente muestra los minutos y su origen antes de confirmar.
   - Se asigna el HTJ a la workorder de Tintorería de cada MO → `quimibond_tintoreria_dosificacion` recalcula g/L y % con la RB del HTJ.
   - Se crea un registro `tintoreria.programacion` con el detalle.
4. **Validación:** sin programar, `mrp.workorder.button_start`, `mrp.production.action_start` y `button_mark_done` bloquean la orden.

## Campos nuevos en `mrp.production`
- `requiere_programacion_tintoreria` (calculado y guardado): el producto es el «Acabado en proceso» (`product_proceso_id`) de alguna **ficha técnica de acabado** y la BoM tiene operación de Tintorería (`bom._operacion_tintoreria()`).
- `tintoreria_pendiente`, `tintoreria_programada`, `tintoreria_programacion_id`.

## Requisitos de datos
- El producto en kg debe estar ligado a una **ficha de acabado** (`product_proceso_id`) y esa ficha a una **ficha de tejido** con peso y ancho (de ahí sale el rendimiento). Sin ficha de acabado la orden **no** requiere programación y el asistente responde «Selecciona órdenes pendientes de programar Tintorería».
- El campo se calcula al **crear** la orden: si la ficha se liga después, las órdenes ya creadas no se recalculan solas.
- El jet debe tener configuración vigente en las fichas de máquina (capacidad general y/o por banda).
- El asistente ofrece los jets (tipo de máquina «Tintorería») que están **operando**; uno en montaje, en pruebas o fuera de servicio no se ofrece y, si ya estaba escogido, no se confirma (1.7.1).

## Cambios 19.0.1.10.6 (2026-12-02): el rollo también se completa al validar la requisición

- **Corrección:** el tipo «Requisición MP» reserva en manual y Almacén agrega los rollos a mano en «Operaciones detalladas».
  Odoo propone para el último rollo solo lo que falta de la demanda (en la prueba, 427.2 kg: el rollo 12 quedaba con 31.56 de
  36.22 kg) y la 1.10.5 solo actuaba al reservar con «Comprobar disponibilidad».
- Ahora, al **validar** la requisición del crudo, cada rollo con lote que quedó a medias se completa con lo libre de ese
  lote (mismas reglas que en 1.10.5: nota en el traspaso y aviso si otra orden tiene reservada parte del rollo).
- Prueba: `test_requisicion_manual_completa_el_rollo_al_validar`.

## Cambios 19.0.1.10.5 (2026-12-02): la requisición del crudo surte rollos completos

- **Corrección (Dirección: los rollos no se cortan):** Odoo reserva exactamente la demanda de la requisición, así que el último
  rollo quedaba a medias (J00022: H14089-0012 con 31.56 de 36.22 kg y 4.66 kg de saldo en la Ubic. 5).
- Ahora, al reservar la requisición del crudo (traspaso interno con un tipo de operación de código `REQ-MP`, producto de
  categoría de tejido y por lote), cada rollo reservado a medias se completa con lo que quede libre de ese lote en su
  ubicación. La requisición surte un poco más que la demanda y la programación ajusta la orden a lo surtido (rollos
  completos). El traspaso deja nota «Rollos completados al reservar el crudo: …».
- Si parte del rollo la reservó otra orden, solo se toma lo libre y el traspaso avisa «Atención: estos rollos quedaron
  incompletos …».
- No toca consumos de órdenes ni traspasos de otros tipos. Los códigos de tipo de operación se cambian con el parámetro
  `quimibond_tintoreria_programacion.tipos_requisicion_crudo` (separados por coma; por defecto `REQ-MP`).
- Pruebas: `test_requisicion_de_crudo_completa_el_rollo_cortado`, `test_requisicion_de_crudo_con_rollos_completos_no_cambia`,
  `test_completar_rollo_no_aplica_a_otros_productos_ni_tipos`, `test_completar_rollo_avisa_si_parte_esta_reservada_por_otra_orden`.
- Los rollos que ya se surtieron cortados antes de esta versión no se corrigen solos: se regresan o se completan con un
  traspaso que lleve la orden en «Documento origen».

## Cambios 19.0.1.10.4 (2026-12-02): los rollos surtidos se toman de la requisición aunque no esté ligada

- **Corrección:** en `qbtesting` la ruta de surtido de crudo (182, regla `mts_else_mto`) crea la requisición REQ-MP al
  confirmar la orden pero no la liga al movimiento de consumo (`move_orig_ids` vacío). La programación caía al respaldo
  (líneas reservadas de la orden) y, si se surtía un baño mayor a lo pedido, mostraba los kg reservados (p. ej. 477 en
  vez de 569.9) y no ajustaba la orden al baño surtido.
- Ahora, sin vínculo, se buscan las requisiciones de la orden por origen (nombre de la orden), producto y destino
  (`_tintoreria_reqs_sin_ligar`). Si alguna no está hecha, pide surtir primero; si todas están hechas, los rollos son los
  que surtieron (rollos completos) y la orden se ajusta a su suma. Con vínculo nativo el comportamiento no cambia.
- Pruebas: `test_requisicion_sin_ligar_manda_sobre_lo_reservado`, `test_requisicion_sin_ligar_pendiente_bloquea`.

## Cambios 19.0.1.10.4 en main (2026-12-01): sin avisos de traducción en el build

- `repartir_rollos` recibe `env` para traducir sus errores (una función suelta no sabe el idioma y `_()` dejaba un WARNING) y el detalle de baños del asistente usa `self.env._`. Sin cambio de comportamiento.

## Cambios 19.0.1.10.3 (2026-11-20): la Rama elegida sí se fija

- **Corrección:** en la ventana, la orden y el número de baño de cada renglón de «Rama por baño» son de solo lectura y no
  se enviaban al guardar; el renglón quedaba sin orden y, al confirmar, no se encontraba la Rama elegida (las órdenes
  quedaban con la Rama de la lista). Ahora esos campos llevan `force_save`. Detectado en la prueba local de 1.10.2.
- Prueba: `test_renglones_de_rama_se_guardan_desde_la_pantalla`.

## Cambios 19.0.1.10.2 (Planeación, 2026-11-20): la validación de la Rama es aviso y el tiempo sale de la tela en esa Rama

- **Aviso, no bloqueo:** si la Rama no opera, el artículo no tiene proceso en ella o le falta la velocidad, la columna
  «Validación» muestra «⚠ Aviso (se puede programar)» y la programación se hace igual; el aviso queda en el chatter de la
  orden. Es para programar en la RAMA 3 telas en prueba, que no tienen velocidad dada de alta. Lo único que bloquea es
  elegir una máquina que no es Rama.
- **Tiempo de la Rama (sin tabla aparte):** la velocidad por tela y por Rama que ya está en la ficha técnica (proceso del
  artículo en la máquina). Al fijar la Rama, la operación toma el tiempo de la velocidad de esa tela en esa Rama
  (`_ft_tiempo_rama`: rendimiento de la ficha ÷ velocidad, por la capacidad del ciclo de esa Rama). Si esa Rama no tiene la
  velocidad de la tela, avisa y **deja el tiempo de la lista**. Antes el tiempo de la operación era el de la lista aunque
  se cambiara la máquina.
- Pruebas: `test_rama_sin_proceso_o_sin_velocidad_es_aviso_no_bloqueo`, `test_rama_toma_la_velocidad_de_la_tela_en_esa_rama`.

## Cambios 19.0.1.10.1 (2026-11-19): solo cuentan las máquinas que son Rama

El tipo «Acabado» lo comparten otras máquinas. Una Rama es una máquina de tipo «Acabado» **cuyo nombre dice RAMA**
(RAMA 1, RAMA 2, RAMA 3; `mrp.workcenter._es_rama`). La tabla «Rama por baño» solo ofrece esas, programar en otra
máquina del tipo da error («no es una Rama») y la operación de Rama de la lista que se fija es la primera cuya máquina
es una Rama (no cualquier operación de tipo «Acabado»). Prueba: `test_otra_maquina_de_tipo_acabado_no_es_rama`.

## Cambios 19.0.1.10.0 (Planeación, 2026-11-19): la Rama se programa junto con el jet

Respuestas de Planeación (programacion_Rama.md): la Rama se elige **en la misma ventana «Programar Tintorería»**, junto
con el HTJ, y no se mueve al planificar.

- **Tabla «Rama por baño (opcional)»** en la ventana: un renglón por baño (orden parcial) que sale de la programación
  (HTJ elegido); cada baño puede llevar **una Rama distinta**. Se ofrecen todas las ramas (máquinas del tipo «Acabado»,
  hoy las 3) y la columna «Validación» dice si el artículo se puede programar en ella con lo que hay cargado: la Rama
  opera y el artículo tiene proceso en esa máquina (`_ft_aviso_alternativa` de las fichas). Desde 1.10.2 el resultado es un aviso, no un bloqueo. Al cambiar el HTJ cambia el número de baños;
  las ramas elegidas se conservan por número de baño.
- **Opcional:** con la Rama vacía la elige el planificador de Odoo como hoy. Si se eligió Rama y la lista de materiales
  no tiene operación de Rama (máquina de tipo «Acabado»), error.
- **Rama fijada a mano:** la operación de Rama queda con `rama_fija` (campo nuevo en `mrp.workorder`) y
  `_ft_maquina_fija` la reconoce como el jet: el planificador de las fichas la deja en su máquina aunque haya otra
  alternativa. Queda nota en el chatter de cada baño.
- **Tiempo:** ver 1.10.2: sale de la velocidad de la tela en esa Rama.
- Pruebas: `test_rama_elegida_por_bano_queda_fijada`, `test_rama_opcional_vacia_la_elige_el_planificador`,
  `test_rama_sin_proceso_del_articulo_no_se_programa`, `test_ramas_distintas_en_numero_a_los_banos`,
  `test_ventana_programar_con_rama_por_bano`.
- Las órdenes ya programadas antes de esta versión no tienen Rama fijada.

## Cambios 19.0.1.9.2 (2026-11-11): metros enteros por baño

- Al dividir la orden en metros entre los baños, cada baño (menos el último) lleva metros **enteros** (antes salían
  3,003.8926 y 2,996.1074 de 6,000 m). El último toma lo que falta, así el total no cambia (6,000 → 3,004 + 2,996).
- Los kg de cada baño no se redondean: son la suma de sus rollos.

## Cambios 19.0.1.9.1 (2026-11-11): los rollos son los de la requisición

- Prueba de Dirección (J00006): la requisición surtió el lote completo (12 rollos, 400.76 kg) pero la orden pedía 381 kg; Odoo
  reservó 381 y recortó el último rollo (14.06 kg), y el asistente programó con 381 kg. Ahora los rollos salen de las líneas
  **hechas de la requisición** (`move_orig_ids`), completos, y la orden queda con esa cantidad. Sin requisición (existencia
  cargada directo en la Ubic. 2) se usan las líneas de la propia orden, como en 1.9.0.
- Prueba nueva: `test_rollos_son_los_de_la_requisicion_no_lo_reservado`.

## Cambios 19.0.1.9.0 (Dirección, 2026-11-11): programar con rollos completos

- **Flujo:** primero se surte el crudo (requisición Alm. 5 → Producción 2, con los lotes/rollos, p. ej. `H13850-0001…0012`) y
  después se programa. Si la orden tiene componente de tela cruda (categoría TEJIDO) y no está surtido, la programación se
  **bloquea** con aviso que nombra la requisición pendiente (o «sin rollos surtidos»). Órdenes sin componente de tejido
  siguen el cálculo aritmético de antes.
- **Reparto:** se parten los rollos **consecutivos** sin cortar ninguno: n inicia en `ceil(kg / capacidad)` y sube si no
  cabe; se minimiza el baño más cargado y luego la suma de cuadrados (kg lo más parejos). Un rollo mayor que la capacidad
  bloquea. Cada baño queda con los lotes exactos de sus rollos.
- **Cantidad:** la orden en kg de cada baño = suma de kg de sus rollos (la dosificación calcula sobre esa cantidad real).
  Una sola máquina = baño completo (p. ej. 394.70 kg, rollos 1-12). La orden en metros se divide proporcional a los kg de
  cada baño (total sin cambio).
- **Asistente:** muestra lote de crudo, kg totales, rollos totales y, al elegir jet, el detalle «Baño N: kg · rango
  (n rollos)». El registro de programación guarda `lote_crudo`, `n_rollos`, `kg_pedido` y `bano_ids`
  (`tintoreria.programacion.bano`).
- `kg_bano` y `kg_crudo_bano` ahora son promedios. Crear programaciones requiere permiso de gerente (igual que el modelo).

## Cambios 19.0.1.8.2 (revisión, 2026-11-08)

- Si la orden en metros no se puede dividir entre los baños (la abastecen varias órdenes, ya empezó, ya no está
  confirmada o también la abastece otra orden en kg), se queda como estaba, pero ahora deja nota en los baños y en la
  orden en metros. Antes no avisaba. Cada baño registra sus metros en ella y deja pendiente para los que siguen
  (rollos 3.3.0). Prueba 74 de rollos.
- Volver a programar no es posible: una orden ya programada se cancela y se vuelve a crear (sin cambio).
- Terminar una operación (`button_finish`) exige la misma Programación de Tintorería confirmada que iniciarla. Antes se
  podía terminar Devanado, Tintorería o Abridora sin iniciar (botón de terminar, Shop Floor o RPC): quedaban «hechas»
  con duración 0, la orden pasaba a «iniciada» y ya no se podía programar (hallazgo de la prueba de punta a punta en
  qbtesting, 2026-11-08).

## Cambios 19.0.1.8.1 (ronda 13 en main, 2026-11-06)

Al dividir la orden en metros se vuelven a ligar **todos** los terminados de cada baño, no solo el del acabado: el
desperdicio de Rama (subproducto en cero de la lista en kg) quedaba ligado a las dos partes de la orden en metros. Por eso
el cierre del primer baño dejaba un pendiente (TL/OP-M/00035-003) y cancelar un baño no cancelaba su orden en metros.
La revisión de cancelación cuenta solo los terminados del acabado.

## Cambios 19.0.1.8.0 (Dirección, 2026-11-06): un baño = una orden en metros

Al dividir la orden en kg en baños, la programación divide también, en la misma proporción, la orden en metros que la
consume (MTO), con la división nativa de Odoo, y liga cada parte a su baño. Cada baño cierra su propia orden en metros
con sus metros reales: ya no queda una orden en metros a medias con un pendiente calculado con el factor de la lista,
ni se reparte la demanda de kg entre baños. Motivo: en la ronda 12 en main la orden de 9,040 m cerró en 10,763 m y el
reparto hizo nacer una orden en kg que nadie pidió (corregido también en rollos 3.6.2).

- La orden en metros original queda como la del primer baño; las demás nacen con el sufijo nativo (`…-002`).
- La entrega del pedido queda ligada a todas las partes (la división nativa conserva el destino del terminado).
- No divide si la orden en metros ya empezó o la abastece otra orden en kg además de estos baños; en ese caso sigue el
  flujo de varios baños para una orden en metros (rollos 3.3.0).
- Un baño sin primera ni FE cancela solo su orden en metros (rollos 3.2.0); la de los otros baños no cambia.
- Cancelar un baño (antes de Rama) cancela también su orden en metros; la de los otros baños no cambia.
- Solo divide con `quimibond_rollos_bitacora` instalado: sin su cierre, cada orden en metros habría que cerrarla a mano.
- Si la división no da una parte por baño, no se programa nada (error).

## Cambios 19.0.1.7.1 (ronda 10 en main, 2026-11-06)

- **No se programa en un jet que no está operando.** El asistente dejaba escoger TINTORERIA 5, en montaje, sin aviso;
  como el jet programado queda fijo, la orden se quedaba en una máquina que no trabaja. Ahora el asistente solo ofrece
  jets operando y, si el renglón ya traía uno que no opera, muestra la advertencia y no confirma.

## Cambios 19.0.1.7.0 (auditoría del flujo, 2026-11-06)

- **El número de baños sale de los kg de crudo que entran al jet**, no de los kg de tela terminada de la orden. El
  crudo es el componente en peso de una categoría de tejido con más kg planeados (la misma regla con la que
  `quimibond_rollos_bitacora` valida el crudo al cerrar). En IWJ038Q22JNT160 entran 1.1505 kg de crudo por kg de
  tela: en TINTORERIA 1 (banda B, 600 kg) una orden de 550 kg de tela cabía en 1 baño, que cargaba 633 kg de crudo;
  ahora son 2 baños de 316 kg (ronda 8 en main, 2026-11-06). La orden se sigue repartiendo en kg de tela, en baños
  iguales.
- El cálculo del crudo (`_kg_carga_jet`) vive en `quimibond_tintoreria_dosificacion` 1.4.0, que con los mismos kg
  dosifica los químicos (g/L × relación de baño) y los colorantes (% sobre el peso cargado).
- El asistente, la programación y la nota de cada orden muestran los kg de crudo por baño. Sin componente de tejido
  se usan los kg de la orden, como antes, y queda un aviso en el chatter.
- La capacidad del jet se toma como kg de crudo cargado: en el flujo anterior la orden de Tintorería consume el crudo
  1 a 1 (TL/OP-TIN/06736: 404.44 kg de WJ035Q22HNT200 para 404.44 kg), y con ese flujo se fijaron las capacidades.

## Cambios 19.0.1.6.2 (ronda 5 de pruebas en main, 2026-11-05)

- Cancelar una orden de una programación lo anota en la programación; si ya no le queda ninguna orden viva, la
  programación pasa a «Cancelada» (antes se quedaba «Programada»).

## Cambios 19.0.1.6.1 (revisión de Consolti, 2026-10-30)

- Redacción del aviso del chatter cuando se usa la operación de Tintorería de la BoM: decía «150.0 min por 1.0 kg,
  500.0 kg por baño», que se leía como 150 min por kg aunque el cálculo da 150 min por baño. Ahora dice los minutos
  por baño y aparte la cantidad base de la lista: «… se usó la operación de Tintorería de la BoM, 150.0 min por baño
  (cantidad base de la lista: 1.0 kg; 500.0 kg por baño)». Sin cambio en el cálculo.

## Cambios 19.0.1.6.0 (revisión de Consolti, 2026-10-28)

- **El jet programado no se mueve.** Desde las fichas 2.20.0 el planificador solo usa alternativas que operan y tienen
  proceso del artículo; si el HTJ asignado aquí estaba en montaje o el artículo no tenía proceso ahí (HTJ5, con aviso),
  la operación se iba a otro jet al planear. Ahora la orden de trabajo de Tintorería de una orden programada
  (`tintoreria_programada`) es «máquina fijada a mano» (`mrp.workorder._ft_maquina_fija`, fichas 2.21.0): el
  planificador la deja en su HTJ y queda solo el aviso. Prueba: `test_jet_programado_no_lo_mueve_el_planificador`.
- **Respaldo de la operación de la BoM sin bloquear.** El tiempo se toma como lo da Odoo (`time_cycle`): manual o
  calculado por historial (antes solo manual, y el modo calculado bloqueaba la programación). Sigue por unidad de la
  BoM y con el aviso en el chatter de cada orden. Solo se bloquea si no hay ningún tiempo (ni ficha, ni fórmula, ni
  operación). Prueba: `test_respaldo_de_la_bom_en_modo_calculado_avisa_en_el_chatter`.

## Cambios 19.0.1.5.0

- El tiempo de respaldo de la operación de Tintorería de la BoM (cuando no hay tiempo de ciclo del artículo en el jet
  ni tiempo de la fórmula en ese HTJ) se tomaba como minutos por baño. En Odoo ese tiempo es por unidad de la BoM, y
  las listas en kg lo traen en minutos por kg (unos 0.5): un baño de 500 kg salía de medio minuto. Ahora se calcula
  como Odoo (`_minutos_operacion_bom`): preparación + limpieza + ciclos × tiempo, entre la eficiencia del HTJ, con
  los kg del baño (0.5 min/kg × 500 kg = 250 min). El aviso en la orden dice el tiempo, la unidad y los kg usados.
- El tiempo de la ficha y el de la fórmula siguen siendo por baño, sin cambio.
- Prueba: `test_tiempo_de_la_operacion_de_la_bom_va_por_kg`.

## Cambios 19.0.1.4.0

- La fórmula de tintorería (Fichas técnicas → Tintorería → Fórmulas) trae la pestaña «Tiempos por jet»: los minutos
  por baño de esa fórmula en cada jet se ven y se capturan ahí (`tintoreria.formula.tiempo_ids`). La lista «Tiempos
  por fórmula y jet» suma la columna de horas por baño.
- Lista de programaciones: totales de kg y de baños, y las canceladas en gris.

## Cambios 19.0.1.3.0
- El menú de tiempos pasa a **Fichas técnicas → Tintorería → Tiempos por fórmula y jet** (antes Fabricación → Configuración → Tiempos de Tintorería), junto a las fórmulas. Lo ven los usuarios de Fabricación en solo lectura y lo editan los jefes. «Programar Tintorería» y «Programaciones de Tintorería» no se mueven.

## Cambios 19.0.1.2.0
- Nuevo modelo `tintoreria.formula.tiempo` (fórmula × HTJ → minutos por baño), con lista editable y menú de configuración. Carga inicial de ejemplo en `data/tintoreria.formula.tiempo.csv` (NATURAL001/004/005 y BLANCO001, de `tiempos tintoreria.xlsx`; importar con Importar registros).
- La programación fija la duración esperada de la workorder de Tintorería (un ciclo por orden) y guarda `minutos_bano` y `origen_tiempo` en `tintoreria.programacion`.
- El asistente filtra los HTJ por **tipo de máquina «Tintorería»** (antes por nombre).

## Cambios 19.0.1.1.1
- `_check_programable`: los estados de la workorder en Odoo 19 son `blocked / ready / progress / done / cancel`; se sustituyen los `pending / waiting` de versiones anteriores (antes toda orden con operaciones bloqueadas se consideraba «iniciada»).
- Wizard: `_rendimiento_acabado()` (inexistente) → `_rendimiento_tejido()`.
- Manifest y README alineados con el diseño v5.3 (prefijo «I», fuente de capacidades en las fichas, bandas continuas).

## Pendiente (siguientes fases)
- **Reprogramación con merge** (antes de iniciar).
- Antes de programar, la duración de la workorder de Tintorería sigue siendo la que calcula la BoM (se corrige al programar).

## Pruebas
```
odoo-bin -d <base_de_pruebas> -i quimibond_tintoreria_programacion --test-tags /quimibond_tintoreria_programacion --stop-after-init
```
