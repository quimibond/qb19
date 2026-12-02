# Changelog — qb_costeo_sgi

## 19.0.1.9.2 — 2026-12-02

- **Corregido: aprobar una cotización que detuvo el desarrollo** tronaba con «AccessError» si quien aprueba
  (Finanzas) no escribe en Proyectos: quitar el candado del proyecto y dejar la nota se hace con sudo, a su nombre.
- `test_07` captura el consumo anual (el mensual se calcula de él y se recalculaba en cero).

## 19.0.1.9.1 — 2026-12-01

- **Pruebas del puente** (`test_bridge`): el proyecto de prueba se crea sin cargar las características del tipo
  (`sgi_dev_no_autoload`). En la base nueva de Odoo.sh se cargaban solas con masa y ancho en cero, la cotización
  tomaba esos renglones y no podía convertir el costo de m a kg. Sin cambio de código.
- `test_02` y `test_06` cotizan en metros, como el costo de la tela de prueba (con el volumen en kg del proyecto el
  precio de 14 quedaba debajo del costo variable y nadie de la prueba la podía aprobar); `test_07` dice cómo mide
  horas el centro de costo directo (`driver`), que `qb_costeo` exige.

## 19.0.1.9.0 — 2026-11-04

Dirección General (2026-11-04): «necesito poder aprobar directo desde la cotización, solo lo veo en Aprobaciones».

- **Aprobar desde la cotización con la solicitud viva en Aprobaciones**: quien aprueba la solicitud (su renglón
  pendiente) ve «Aprobar y presentar» y «Regresar a recotizar» en la cotización. Aprobar aprueba **la misma
  solicitud** con su renglón: Aprobaciones queda al día y, si la solicitud queda aprobada, la cotización se presenta
  como hasta ahora; si la categoría pide más aprobadores, espera y lo dice en el chatter. Regresar rechaza su renglón
  (o cancela la solicitud si quien regresa no es aprobador). Quien pidió la aprobación sigue sin poder aprobarla.
- Prueba `test_bridge.test_04` ampliada (Odoo.sh).

## 19.0.1.8.0 — 2026-10-26

Dirección General 2026-10-26 (qb_cotizador 1.7.0, quimibond_sgi 57.194.0):

- Con artículo generado (`sgi_dev_product_id`) la cotización nace (y «Tomar datos del proyecto» la pone) con la
  fuente **«Receta del desarrollo»**; si el artículo ya tiene costo en el período con que se cotiza, con el
  período. El artículo base sigue como hermano.
- **Aviso de lote mínimo contra un baño** (`bano_alerta`): el lote mínimo del PDF («2,000 yd», «5,000 m», «300 kg»)
  pasado a kg de tela teñida (consumo de la receta o kg por metro de la cotización) contra el mínimo de baño del
  desarrollo (`project._sgi_dev_min_bath`: jet de la ruta, parámetro general o el menor de los jets). Caso real:
  COT-2026-0015, 2,000 yd ≈ 119.6 kg contra 150 kg de TINTORERIA 4. Avisa, no bloquea.
- Prueba `test_bridge.test_08` (Odoo.sh).

## 19.0.1.7.0 — 2026-10-23

- **Regenerar artículos del desarrollo** (quimibond_sgi 57.190.0): antes de que
  el desarrollo suelte y borre sus artículos, las cotizaciones del proyecto que
  los usan los dejan (queda en su chatter); al terminar, las cotizaciones en
  borrador toman del proyecto el artículo y el hermano nuevos y se recalculan.
  Una cotización «Por aprobar», «Presentada» o «Ganada» con esos artículos lo
  detiene: hay que regresarla a borrador o hacer una revisión.

## 19.0.1.6.1 — 2026-10-22

- Retiro de `qb_capacidad_costeo`: fuera `LEGACY_MODEL` (`qb.cotizacion`) en
  `_qb_sgi_apuntar_entregables`. Al desinstalar ese módulo, el modelo de
  medición de las fichas que lo usaban quedó vacío, y esas ya pasan al
  entregable por «sin modelo». Sin cambio de comportamiento.

## 19.0.1.6.0 — 2026-10-13

Dirección General 2026-10-13 (quimibond_sgi 57.152.0): **capacidad a utilizar**
en la aprobación para iniciar el proyecto. `_sgi_dev_capacity_resources`
agrupa la ruta del artículo por centro de costo (`qb.centro` dueño del centro
de trabajo de cada operación) y pone su capacidad mensual en kg: la medida
(`capacidad_medida_kg_mes`) o la capturada en horas por el throughput medido.
Ambos campos los agrega `qb_tejido_ritmo`; sin ellos o en cero no hay
capacidad y el documento dice «Sin capacidad capturada». Hoy solo Tejido
Circular tiene dato (90,342 kg/mes). Prueba `test_bridge.test_07` (Odoo.sh).

## 19.0.1.5.1 — 2026-10-09

Dirección General 2026-10-09: **nadie aprueba lo que él mismo pidió.** Sin
código nuevo aquí: la solicitud de C1.05 en Aprobaciones toma sus aprobadores
del rol del SGI (quimibond_sgi 57.143.0), que quita a quien la pide. Si el
propio puesto que aprueba manda su cotización y el rol no tiene suplente,
«Enviar a aprobación» se detiene con el mensaje del SGI (nombrar el suplente
en la Matriz de responsabilidades o que la mande otra persona); con suplente,
la aprueba el suplente. Prueba `test_bridge.test_04c` (Odoo.sh).

## 19.0.1.5.0 — 2026-10-09

Dirección General 2026-10-09: Administración de Ventas (Usuario interno, sin
grupos de Aprobaciones) no podía usar «Enviar a aprobación»: la solicitud se
creaba con su usuario y al ponerle aprobadores nacían `approval.approver`, que
Usuario interno no puede crear (acceso 1922). A Dirección General le
funcionaba por sus grupos de Aprobaciones.

- **Corregido** la solicitud de Aprobaciones y sus aprobadores se crean y
  confirman con `sudo()`; `request_owner_id` sigue siendo quien la manda, así
  que en Aprobaciones se ve quién la pidió. No se da a Ventas ningún grupo de
  Aprobaciones («Encargado» le permitiría aprobar sus propias cotizaciones).
- **Agregado** «Retirar» cancela con `sudo()` la solicitud viva en
  Aprobaciones y lo anota; «Enviar a aprobación» otra vez crea una solicitud
  nueva. Registrar la aprobación del cliente ya corría con `sudo()` en la
  tarifa (`qb_cotizador`), sin cambio.
- Prueba `test_bridge.py` test_04b con un usuario sin grupos de Aprobaciones:
  enviar, retirar, volver a enviar y aprobación del cliente.

## 19.0.1.4.0 — 2026-10-09

Dirección General 2026-10-09, junto con SGI 57.141.0 («Generar artículos»
desde el artículo base).

- **Agregado** el artículo base del desarrollo pasa como **producto hermano**
  a la cotización que se crea desde el proyecto (`hermano_product_id`); si el
  proyecto aún no tiene artículo generado, la fuente del costo es «hermano».
- **Agregado** la cotización no se manda a aprobar mientras el desarrollo
  tenga renglones de lista de materiales **«Por capturar»**
  (`project.sgi_dev_bom_pending_count`): el error dice cuántos.
- Sin migración.

## 19.0.1.3.0 — 2026-10-08

Jose 2026-10-08, 5.6: precio en tarifa automático al ganar la cotización y
C1.17 medida con eso.

- **Artículo del desarrollo en la cotización**: al «Generar artículos» el
  acabado entra a las cotizaciones vivas del proyecto que no tenían artículo
  (la cotización se hace antes de que exista); una ganada con el cliente
  aprobando pone su precio en la tarifa ahí mismo. `_producto_para_tarifa`
  toma el artículo del proyecto si la cotización no lo tiene.
- **La aprobación de la muestra registrada en el envío (SGI) es la
  aprobación del cliente en la cotización**: medio, fecha y evidencia se
  copian a las cotizaciones vivas del proyecto. Ganada + aprobación ⇒ precio
  en la tarifa del cliente, sin captura a mano (brief §6.8 y C1.17).
- **C1.17 se mide con la tarifa**: el entregable C1-ARTICULO pasa de
  «producto vendible por categoría» a la cotización del proyecto con precio
  en tarifa (`tarifa_fecha` / `tarifa_user_id`); completo cuando el artículo
  está liberado con lista de materiales.
- **Al liberar sin precio en tarifa** el proyecto lo dice en el chatter con
  el motivo (sin cotización ganada, sin aprobación del cliente, sin artículo).
- **Pestaña «Cotización» del desarrollo** (Administración de Ventas 2026-10-08): las
  cotizaciones del proyecto con estado, precio, revisión cotizada y estado de
  la aprobación del puesto 183, y «Nueva cotización» que nace con lo que el
  proyecto ya tiene (va en el `div` «sgi_dev_quotes» del SGI 57.136.0).
- **Documentos del desarrollo** (SGI 57.137.0): la cotización ganada (o la
  presentada) más reciente va en la «Aprobación para iniciar el proyecto»
  (folio, precio, moneda, unidad, vigencia, revisión cotizada) y el
  expediente 8.3 / APQP suma dos renglones: cotización aprobada y precio en
  la tarifa del cliente (C1.17).
- **Migración** `19.0.1.3.0`: vuelve a apuntar los entregables (C1-ARTICULO).

## 19.0.1.2.0 — 2026-10-08

Jose 2026-10-08, puntos 1 y 3.

- **La liga de cotizaciones importadas no cambia valores de origen**: la
  regla a mano 121 → proyecto 491 ya no escribe la galga (1.0.0 puso «21»
  sobre el «18» de origen; se regresó a «18» por MCP el mismo día).
- **C1.06 se mide con la cotización nueva presentada** (`presented_date`,
  `presented_by_id`; estados presentada, vencida, ganada y perdida): la ficha
  que aún se medía con «Registro en Odoo» sobre `qb.cotizacion` pasa al
  entregable C1-COTIZACION. C1-COSTO y C1-COTIZACION dicen cuándo están
  completos (precio al cliente; vigencia).
- **Migración** `19.0.1.2.0`: vuelve a apuntar los entregables.

## 19.0.1.1.0 — 2026-10-08

- **El candado del puesto 183 es una aprobación de Odoo** (Jose 2026-10-08,
  punto 2): «Enviar a aprobación» crea una solicitud en Aprobaciones en la
  categoría y el asunto del rol «Aprueba» de C1.05 (hoy «Autorizaciones de
  Dirección»; el asunto «Cotización de desarrollo» se crea al instalar). La
  cotización se presenta cuando la solicitud se aprueba ahí y vuelve a
  borrador (motivo «Otro» con la nota) si se rechaza o cancela; mientras la
  solicitud está viva no se aprueba desde la cotización. Sin rol de C1.05
  como solicitud, aprueba el puesto desde la cotización como en 1.0.0.
- Con eso C1.05 se mide por esa aprobación: por el SGI (solicitudes del
  asunto) y por C1-COSTO (cotización aprobada).

## 19.0.1.0.0 — 2026-10-08

- Primera versión (spec §6.1 y §8.4, parte de cotización). `project_id` en la
  cotización (solo desarrollos de producto) con cliente, artículo, gramaje,
  ancho y galga de la tabla de características y volumen / precio objetivo de
  la solicitud; botón «Tomar datos del proyecto»; `project_revision`.
- Proyecto: botón inteligente «Cotizaciones»; al subir de revisión recalcula
  la cotización viva y, si el piso lleno cambia más que la tolerancia
  (parámetro, 0.5 %), la regresa a «Por aprobar» y detiene el proyecto
  (`qb_costo_bloqueado`: no cambia de etapa) hasta que se apruebe.
- Fichas C1-COSTO y C1-COTIZACION medidas con la cotización (aprobada /
  presentada, con fecha y persona); la actividad que solo entrega ese
  entregable pasa a medirse por él.
- Liga las cotizaciones importadas con su proyecto FT (artículo del proyecto,
  código en el nombre, y la lista a mano: 121 → proyecto 491 con galga 21).
