<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.indicator`

**Indicador SGI (F-P-A10-03)** (Model). Hereda de: `mail.activity.mixin`, `mail.thread`.

Indicador del SGI (F-P-A10-03): fórmula o modo de cálculo, metas, frecuencia y semáforo. El cron crea las mediciones del periodo; con ``nc_on_red`` un rojo levanta NC.

Orden: `code`.

Archivos: `addons/quimibond_sgi/models/sgi_indicator.py`, `addons/quimibond_sgi/models/sgi_activity_spec.py`, `addons/quimibond_sgi/models/sgi_business_line.py`, `addons/quimibond_sgi/models/sgi_direction_board.py`, `addons/quimibond_sgi/models/sgi_indicator_autovalidate.py`, `addons/quimibond_sgi/models/sgi_indicator_detail.py`, `addons/quimibond_sgi/models/sgi_indicator_formula.py`, `addons/quimibond_sgi/models/sgi_indicator_health.py`, `addons/quimibond_sgi/models/sgi_indicator_i3.py`, `addons/quimibond_sgi/models/sgi_indicator_ind2.py`, `addons/quimibond_sgi/models/sgi_indicator_integrity.py`, `addons/quimibond_sgi/models/sgi_indicator_p21.py`, `addons/quimibond_sgi/models/sgi_indicator_plan.py`, `addons/quimibond_sgi/models/sgi_indicator_sheet.py`, `addons/quimibond_sgi/models/sgi_indicator_trajectory.py`, `addons/quimibond_sgi/models/sgi_nav_links.py`, `addons/quimibond_sgi_revisado/models/sgi_calidad_pq.py`.

## Campos (69)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `active` | Boolean |  |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:221` |
| `activity_id` | Many2one | Actividad medida | Para «% a tiempo»: la actividad cuyo cumplimiento semanal se toma. |  | `sgi.process.activity` |  |  | `addons/quimibond_sgi/models/sgi_activity_spec.py:1017` |
| `baseline_date` | Date | Arranque desde | Fecha del valor de arranque; inicio de la trayectoria. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_trajectory.py:94` |
| `baseline_value` | Float | Valor de arranque | El primer mes medido. |  |  |  |  | `addons/quimibond_sgi/models/sgi_activity_spec.py:1008` |
| `calc_checked` | Datetime | Revisado el | Última vez que se revisó el cálculo automático. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:178` |
| `calc_fix_menu_id` | Many2one | Dónde se arregla |  |  | `ir.ui.menu` | compute `_compute_calc_fix_menu_id`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:171` |
| `calc_message` | Char | Motivo |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:169` |
| `calc_mode` | Selection |  |  |  |  |  |  | `addons/quimibond_sgi_revisado/models/sgi_calidad_pq.py:26` |
| `calc_status` | Selection | Último cálculo | Resultado del último cálculo automático y, si no dio valor, por qué. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:160` |
| `can_edit_formula` | Boolean |  | Indica si usted puede editar la fórmula. |  |  | compute `_compute_can_edit_formula`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_formula.py:399` |
| `can_set_official` | Boolean | Puede pasarlo a oficial | Su responsable, el dueño de su proceso o el Jefe MAST. |  |  | compute `_compute_official`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:187` |
| `code` | Char | Clave |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:85` |
| `critical` | Boolean | Crítico | Un solo periodo en rojo abre la NC (I-5). Sin marcar, hacen falta dos periodos seguidos en rojo. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:153` |
| `deliverable_id` | Many2one | Entregable medido | Para «% completo»: el entregable cuyo filtro «ya está completo» se compara contra lo entregado. Vacío: el entregable con el que se mide la actividad. |  | `sgi.deliverable` |  |  | `addons/quimibond_sgi/models/sgi_activity_spec.py:1020` |
| `direction` | Selection |  |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_trajectory.py:83` |
| `formula` | Text | Fórmula | Cómo se calcula, en palabras: «Entregas completas en la fecha compromiso ÷ entregas del mes». Sale en el procedimiento impreso. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:122` |
| `formula_text` | Text | Fórmula configurada |  |  |  | compute `_compute_has_formula`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_formula.py:396` |
| `frequency` | Selection | Frecuencia | Cada cuánto se mide: mensual o semanal. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:113` |
| `has_formula` | Boolean |  | Indica si el indicador tiene términos de fórmula. |  |  | compute `_compute_has_formula`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_formula.py:394` |
| `has_trajectory` | Boolean |  | Indica si la meta cambia por escalones trimestrales. |  |  | compute `_compute_has_trajectory`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_trajectory.py:101` |
| `last_detail_count` | Integer | Registros de la última |  |  |  | related `last_measure_id.detail_count`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:192` |
| `last_measure_id` | Many2one | Última medición |  |  | `sgi.indicator.measure` | compute `_compute_last_measure`, guardado |  | `addons/quimibond_sgi/models/sgi_indicator.py:225` |
| `last_semaphore` | Selection | Último semáforo | Semáforo de la última medición. Se calcula solo. |  |  | compute `_compute_last_measure`, guardado |  | `addons/quimibond_sgi/models/sgi_indicator.py:229` |
| `last_six` | Char | Últimos 6 periodos | Periodo: valor y semáforo (V verde, A amarillo, R rojo). |  |  | compute `_compute_last_six`, sin guardar |  | `addons/quimibond_sgi/models/sgi_direction_board.py:32` |
| `last_value` | Float | Último valor | Valor de la última medición. Se calcula solo. |  |  | compute `_compute_last_measure`, guardado |  | `addons/quimibond_sgi/models/sgi_indicator.py:227` |
| `level` | Selection | Nivel | Dirección: va al Tablero de dirección. Proceso: lo sigue el dueño del proceso. Actividad: medición de un paso del procedimiento. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_direction_board.py:25` |
| `measure_from` | Date | Medir desde | Fecha desde la que hay dato confiable (el proceso entra a piloto o existe el campo que lo alimenta). Antes de ella no se crea medición. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:93` |
| `measure_ids` | One2many | Mediciones |  |  | `sgi.indicator.measure` |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:223` |
| `measure_shown_ids` | One2many | Mediciones en la ficha |  |  | `sgi.indicator.measure` |  |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:175` |
| `measure_split` | Selection | Desglose | Además del total, una medición por equipo de ventas o por mercado (país del cliente contra el de la compañía). Solo con fórmula configurable y registros que lleguen al equipo o al cliente. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_business_line.py:266` |
| `measure_team_ids` | Many2many | Equipos a desglosar | Vacío = los equipos de venta de la compañía del indicador. |  | `crm.team` |  |  | `addons/quimibond_sgi/models/sgi_business_line.py:275` |
| `monthly_budget` | Float | Presupuesto mensual | Meta mensual para el cálculo de presupuesto de ventas. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:213` |
| `name` | Char | Nombre |  | sí |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:86` |
| `nc_generated_count` | Integer | NC generadas | No conformidades que levantaron las mediciones en rojo de este indicador. |  |  | compute `_compute_nc_generated_count`, sin guardar |  | `addons/quimibond_sgi/models/sgi_nav_links.py:150` |
| `nc_on_red` | Boolean | NC automática | Con el indicador oficial, abre una no conformidad por persistencia (I-5): dos periodos seguidos en rojo, o uno solo si el indicador es crítico. Nunca con muestra chica ni sin dato, y no duplica la NC mientras la anterior siga abierta. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:215` |
| `objective_id` | Many2one | Objetivo integral | Objetivo integral al que contribuye el indicador. |  | `sgi.objective` |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:100` |
| `official_ok_owner` | Boolean | Tiene responsable y proceso |  |  |  | compute `_compute_official`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:182` |
| `official_ok_target` | Boolean | Tiene meta |  |  |  | compute `_compute_official`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:183` |
| `official_ok_value` | Boolean | El cálculo da valor |  |  |  | compute `_compute_official`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:184` |
| `official_ready` | Boolean | Listo para oficial |  |  |  | compute `_compute_official`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:185` |
| `process_id` | Many2one | Proceso | Proceso que mide el indicador. |  | `sgi.process` |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:87` |
| `range_max` | Float | Máximo | Límite superior del rango aceptable (cuando el sentido es «dentro de un rango»). |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_trajectory.py:88` |
| `range_min` | Float | Mínimo | Límite inferior del rango aceptable (cuando el sentido es «dentro de un rango»). |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_trajectory.py:85` |
| `range_tolerance` | Float | Tolerancia | Fuera del rango pero dentro de esta distancia el semáforo es amarillo. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_trajectory.py:91` |
| `responsible_id` | Many2one | Responsable | Dueño del indicador: captura o valida las mediciones y atiende los rojos. |  | `res.users` |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:97` |
| `sgi_area_id` | Many2one | Área SGI | Área del SGI del indicador. |  | `sgi.area` |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:95` |
| `sgi_health_week_measure_id` | Many2one | Medición de la semana pasada |  |  | `sgi.indicator.measure` | compute `_compute_sgi_health_week`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_health.py:64` |
| `sgi_health_week_previous` | Char | Semana anterior | Valor de la semana antepasada, para comparar. |  |  | compute `_compute_sgi_health_week`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_health.py:74` |
| `sgi_health_week_semaphore` | Selection | Semáforo de la semana | Semáforo de la medición de la semana pasada. |  |  | compute `_compute_sgi_health_week`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_health.py:71` |
| `sgi_health_week_value` | Char | Semana pasada | Valor de la medición de la semana pasada (lunes a domingo). «Sin dato» si no hubo casos o todavía no se mide. |  |  | compute `_compute_sgi_health_week`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_health.py:67` |
| `sgi_last_value_label` | Char | Último valor (texto) | Valor de la última medición con dato, con su unidad. «Sin dato» si ninguna medición tiene dato todavía (un 0 real sí se muestra). |  |  | compute `_compute_sgi_last_value_label`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator.py:237` |
| `sgi_next_pending_date` | Date | Próxima captura | Periodo más antiguo con la medición todavía pendiente de capturar. |  |  | compute `_compute_sgi_next_pending`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator.py:284` |
| `sgi_next_pending_id` | Many2one | Medición pendiente |  |  | `sgi.indicator.measure` | compute `_compute_sgi_next_pending`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator.py:287` |
| `sgi_process_active` | Boolean | Proceso vigente | El proceso al que pertenece está activo. Sin proceso o con el proceso archivado, queda pendiente de proceso nuevo. |  |  | related `process_id.active`, guardado |  | `addons/quimibond_sgi/models/sgi_indicator.py:91` |
| `snapshot` | Boolean | Indicador de foto | Mide el estado al momento de calcular (saldo pendiente, existencias, vigencias), no el del cierre del periodo. Solo se mide el último periodo cerrado; un periodo anterior queda «sin dato: indicador de foto, no reconstruible». |  |  | compute `_compute_snapshot`, guardado |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:104` |
| `source` | Text | De dónde sale el dato | Qué registros o documentos alimentan la fórmula: «Fecha compromiso del pedido contra fecha de la orden de entrega». |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:126` |
| `source_info` | Char | Fuente del dato |  |  |  | compute `_compute_source`, guardado |  | `addons/quimibond_sgi/models/sgi_indicator.py:135` |
| `source_type` | Selection | Origen del dato | Automático si lo calcula el sistema; manual si se captura. Se calcula del modo de cálculo. |  |  | compute `_compute_source`, guardado |  | `addons/quimibond_sgi/models/sgi_indicator.py:130` |
| `spec_missing` | Char | Le falta |  |  |  | compute `_compute_spec_missing`, guardado |  | `addons/quimibond_sgi/models/sgi_activity_spec.py:1013` |
| `split_support` | Char | Desglose posible |  |  |  | compute `_compute_split_support`, sin guardar |  | `addons/quimibond_sgi/models/sgi_business_line.py:279` |
| `status` | Selection | Estado del indicador | Nace en prueba. El dueño revisa una vez la lista de registros de una medición contra la realidad y lo pasa a oficial. Solo los oficiales pueden abrir una no conformidad. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:86` |
| `step_ids` | One2many | Escalones | Escalones trimestrales interpolados entre el arranque («Arranque desde» y «Valor de arranque») y la meta final («Llegar a la meta el»). El aceptable de cada escalón guarda la misma distancia que el de la meta final. Corregir un trimestre a mano exige motivo, queda en el chatter y se respeta al rege… |  | `sgi.indicator.step` |  |  | `addons/quimibond_sgi/models/sgi_indicator_trajectory.py:96` |
| `target_acceptable` | Float | Aceptable | Valor mínimo aceptable (o máximo, si más bajo es mejor). Entre este y el objetivo, el semáforo es amarillo. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:110` |
| `target_date` | Date | Llegar a la meta el | Opcional: sin fecha, la meta es permanente. |  |  |  |  | `addons/quimibond_sgi/models/sgi_activity_spec.py:1010` |
| `target_label` | Char | Meta | La meta en una línea: objetivo y aceptable, o el rango. |  |  | compute `_compute_official`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_detail.py:190` |
| `target_objective` | Float | Objetivo | Valor meta. Alcanzarlo pone el semáforo en verde. |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:108` |
| `term_ids` | One2many | Términos de la fórmula | Numerador y denominador salen de los registros de Odoo de cada término; varios términos con el mismo papel se suman (factor −1 resta) y sin denominador el indicador vale su numerador (sin registros = 0). «Contar donde B − A cumple» y «Promedio de B − A» comparan dos fechas del mismo registro. Solo … |  | `sgi.indicator.term` |  |  | `addons/quimibond_sgi/models/sgi_indicator_formula.py:387` |
| `uom` | Char | Unidad | % , MXN, unidades, kg, m… |  |  |  |  | `addons/quimibond_sgi/models/sgi_indicator.py:102` |
| `window_label` | Char | Ventana | Qué periodo de datos resume cada medición. |  |  | compute `_compute_window_label`, sin guardar |  | `addons/quimibond_sgi/models/sgi_indicator_plan.py:64` |

## Métodos públicos (21)

| Método | Qué hace (docstring) |
|---|---|
| `action_generate_trajectory` | Escalones trimestrales entre arranque y meta final. Los corregidos a mano se conservan; los demás se recalculan. |
| `action_open_calc_fix` | 57.169.0: «Dónde se arregla» lo que le falta al cálculo. |
| `action_print_sheet` | Botón «Ficha en PDF» del indicador. |
| `action_recalculate_now` | Botón «Recalcular ahora»: el último periodo cerrado, guardando. |
| `action_set_official` | — |
| `action_set_trial` | — |
| `action_sgi_capture` | «Capturar»: abre en ficha la medición pendiente más antigua; si no hay, la lista de mediciones del indicador. |
| `action_sgi_measures` | Mis indicadores → «Mediciones»: la lista de mediciones con dato del indicador (primero lo más reciente); quite «Con dato» para ver las pendientes y las sin dato. 57.104.0 (B2): la gráfica ya no prome… |
| `action_sgi_new_indicator` | 57.167.0: «Nuevo indicador» es un botón de la lista (ya no menú). |
| `action_sgi_open_generated_ncs` | — |
| `action_sgi_recompute_pending_measures` | D-12 (57.5.0): botón «Recalcular mediciones» de la lista de indicadores, solo para el Administrador SGI. Sin selección, re-mide las pendientes de todos (como el cron diario). 57.104.0 (B3): con indic… |
| `action_sgi_set_official_many` | 57.184.0: «Pasar a oficial» desde la lista, con varios a la vez. Pasa los que tienen la lista completa y son suyos; los demás se dejan y el aviso dice cuáles. |
| `action_view_last_records` | 57.178.0: los registros de la última medición, para revisarlos contra la realidad antes de pasarlo a oficial. |
| `action_view_trend` | La pregunta real de MAST frente a un KPI: ¿cómo viene la tendencia? Abre las mediciones con dato del indicador en gráfica de línea: por mes, o por semana si el indicador es semanal (57.101.0, A1). El… |
| `create` | — |
| `cron_missing_trajectories` | Paso del cron de indicadores: escalones para los que ya tienen fechas. |
| `sgi_recalculate` | Calcula el indicador en un periodo con su modo actual, sin esperar al cron. Por MCP: ``call_model_method('sgi.indicator', 'sgi_recalculate', [ids], {'period_date': '2026-08-01', 'save': True})``. |
| `sgi_sheet_num` | — |
| `sgi_sheet_svg` | La gráfica de la ficha (Markup con el SVG). |
| `sgi_sheet_svg_b64` | El mismo SVG en base64, por si el PDF lo necesita como imagen. |
| `write` | — |
