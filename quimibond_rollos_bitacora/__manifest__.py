# -*- coding: utf-8 -*-
{
    'name': 'Quimibond - Taras y Bitácora de Rollos (Tela Acabada)',
    'version': '19.0.3.35.2',
    'category': 'Manufacturing',
    'summary': 'Tabla de taras por producto y operación, bitácora de rollos y pesaje en Rama de la MO en kg',
    'description': """
Taras y bitácora de rollos — tela acabada
=========================================
Diseño técnico v5.4, §8, §9, §12.1 y §13.

* ``mrp.tara.producto``: una tara por producto y operación (Rama, Clasificación final). Sin tara
  capturada el pesaje se bloquea; nunca se asume 0. Botón «Cargar taras iniciales» desde los
  archivos de Quimibond (ACABADO TARA RAMAS e INSPECCION TARAS).
* ``mrp.rollo.bitacora``: un registro por rollo, con los datos de Rama, Inspección y Clasificación
  final (§9.1). Esta primera entrega captura Rama; Inspección y Clasificación final llenan el resto.
* Pesaje en Rama: único pesaje del rollo en la orden en kg. Peso bruto (báscula IoT o captura manual
  con motivo) menos la tara de Rama = kg netos = cantidad del lote del Producto A. Lote-serie =
  Orden de Fabricación + No. de rollo (inmutable) y etiqueta pequeña ZPL solo con el código de barras.
* ``es_desarrollo`` en la MO (se hereda de la MO en metros a la MO en kg) para el ruteo al Almacén 31.
* Parámetros de alerta de metros en Ajustes de Manufactura.
* 3.1.0 (Dirección General, diseño 2026-11-03): Inspección como estación única. Corta o junta rollos de Rama del
  mismo baño, pesa cada rollo final con la tara de Inspección, le pone metros, calidad y defectos, lote
  ``M<orden en metros>-NNNN`` y etiqueta final (``mrp.rollo.final``). Al cerrar la orden en kg con el botón nativo,
  la orden en metros se registra sola: PQ y FE en metros a 14 y 15, Segunda y Desperdicio en kg (saldos) a 16 y 17.
  Sin botón CLASIFICAR en Empaque.
* 3.2.0: baño para venta en kg (sin orden en metros): los rollos finales (lote ``K<orden en kg>-NNNN``) salen de la
  orden en kg como el acabado en kg con su peso real, PQ a 14 y FE a 15, y los saldos en kg a 16 y 17. Baño sin
  primera ni FE: la orden en metros se cancela y una orden de saldos saca los saldos en kg.
* 3.7.0 (Dirección, 2026-11-06): numeración «J». Las órdenes «Fabricación Tela en kg» y «en m» se llaman
  ``TL/OP-KG/J00001`` y ``TL/OP-M/J00001``; el número de baño es el nombre de la orden sin el prefijo (``J00001``, o
  ``J00001-001`` en un baño dividido) y los lotes de Rama y de Inspección son ``<baño>-0001``. Sin secuencia aparte.
* 3.8.0 (Dirección, 2026-11-06): ubicación ``Toluca/Stock/Químicos-Colorantes Piso``. El engomado, los químicos y los
  colorantes se surten (requisición automática) al Piso y la orden en kg los consume de ahí; el crudo sigue en la Ubic. 2.
* 3.9.0 (Dirección, 2026-11-07): al cerrar la orden en kg, el sobrante del Piso (lo surtido que no se consumió) regresa a la
  ubicación exacta de donde salió, lote por lote, con una transferencia interna ligada a la orden. El scrap sigue siendo el
  botón nativo de Odoo.
* 3.10.0 (Dirección, 2026-11-07): campos de la Clasificación final en Empaque en el rollo final (calidad definitiva, peso y
  metros de Empaque, defectos, operador) y estado «Clasificado en Empaque». Inspección pasa a ser la calidad preliminar. Solo
  campos y vistas: el comportamiento no cambia (A3.1).
* 3.11.0 (Dirección, 2026-11-07): con el parámetro ``clasificacion_empaque`` = 1, el cierre de la orden en kg ya no registra ni
  cierra la orden en metros: sus rollos finales pasan a ella y se registran al cerrar la orden en metros, con la calidad,
  el peso y los metros definitivos de Empaque si los hay (A3.2). Apagado (por defecto) todo funciona como en 3.10.0.
* 3.16.0 (Dirección, 2026-11-08, A3.5): se retira el esquema de clasificación anterior (asistente ``rollo.clasificacion.wizard``,
  ``production_b_id``, etiqueta final de la bitácora) y el interruptor ``clasificacion_empaque``: Empaque siempre activo.
* 3.16.2 (José, 2026-11-10): la estación de Inspección habla de rollos, no de «pedazos»: «Último rollo de esta tela»,
  «Kg de rollos ya registrados» y mensajes acordes. Solo etiquetas y mensajes; la lógica no cambia.
* 3.20.0 (José, 2026-11-12): liberación de laboratorio para Empaque. En la orden en metros con rollos PQ por revisar,
  laboratorio libera con su número de empleado («LIBERAR PARA EMPAQUE» en la operación CLASIFICACION); mientras tanto
  CLASIFICAR no abre y la orden no cierra. Sin rollos PQ no hay liberación.
* 3.20.1 (José, 2026-11-12): el botón LIBERAR PARA EMPAQUE sale de la lista de operaciones; el wizard pide la orden y se
  abre desde el menú de Calidad (quimibond_hojas_calidad). La lista solo muestra «Pend. liberación lab».
* 3.21.1: Liberar para Empaque: el número de empleado solo se bloquea cuando ya se encontró al empleado (con un número repetido, como 20, se puede corregir sin cancelar); las líneas de rollos se guardan completas (force_save en Rollo) y ya no marca «Missing required value rollo_id».
* 3.21.0 (Junta de Calidad, 2026-11-13): al liberar, control de calidad registra la calidad final de cada rollo PQ (PQ, FE
  o Segunda; FE y Segunda piden defectos y causa del cambio). Empaque ve la calidad de Inspección y la de laboratorio y
  arranca con la de laboratorio; puede cambiarla antes de confirmar.
* 3.25.0 (junta del piloto, 2026-11-26): todas las etiquetas de 10 x 7.6 cm, ZPL sin acentos.
* 3.26.0: Manufactura → Configuración → «Empleados por botón» y Calidad → Laboratorio → «Empleados por botón»: qué empleados
  usan cada botón de Rama, desperdicio de Rama, Inspección, Juntar Tramos, Clasificación y los de Calidad. Lista vacía = todos.
* 3.27.0: el Desperdicio Orillas de Rama se pesa en varias bolsas (``mrp.desperdicio.bolsa``): cada una con su peso, su lote
  (<baño>-<mm-aaaa>-B01...) y su etiqueta; el desperdicio de orillas de la orden es la suma.
* 3.28.0: Juntar Tramos arma varios rollos por baño: se eligen los tramos de cada rollo, cada grupo con su calidad (FE, Segunda
  o Desperdicio, que se registra como DESPERDICIO TEJIDO) y su número de rollo; la tara es opcional («Lleva tara»).
* 3.29.0: Empaque ya no pesa desperdicio en la Clasificación (se retira el botón PESAR DESPERDICIO y su ventana); lo ya pesado
  en órdenes anteriores se conserva y se sigue sumando al cerrar. La ficha (2.30.0) deja de poner SALDO TEJIDO D en la lista en metros.
* 3.34.0 (pruebas en piso, 2026-12-08): el rollo de Rama es solo registro y el de Inspección se registra directo (sin leer la
  etiqueta de Rama); metraje y empalmes por cliente (P-I01-07 y P-I01-08); merma por total de kg Rama contra Inspección;
  ETIQUETAR TRAMOS sustituye a QUITAR y JUNTAR TRAMOS; el desperdicio de tramos va al lote mensual de Rama.
* 3.34.1: el cliente de la orden se elige de Contactos (sin selección automática) y con él se busca el renglón del
  artículo en las tablas de metraje; el catálogo se liga a Contactos (botón «Ligar a Contactos»).
* 3.34.2: los tramos (FE, Segunda y Desperdicio) llevan su propio consecutivo T001, T002 y no gastan número de rollo final;
  el desperdicio de un tramo es otra partida (su propio lote y etiqueta), aparte del desperdicio de Rama.
* 3.34.3: la tabla del cliente (metros y empalmes) solo se valida en rollos PQ; los rollos PQ pueden llevar defectos leves
  solo de referencia; en los tramos de Desperdicio los metros no se capturan: se calculan con el rendimiento de la ficha.
* 3.34.4: en la orden en kg (Inspección) solo se imprime la etiqueta de Inspección, también al reimprimir; la etiqueta final
  solo se imprime en la orden en metros (OP-M). Se retira el ajuste «Etiqueta al confirmar en la revisadora».
* 3.35.0 (pruebas en piso, 2026-12-11): control por empleado de iniciar, pausar y terminar operaciones. Manufactura → Configuración →
  «Permisos de operaciones»: por acción, los usuarios de Odoo autorizados (en piso es uno compartido) y los empleados con sus
  centros de trabajo (sin centros ni «todos» no autoriza nada). Con el interruptor de Ajustes encendido, ▶ ⏸ ✓ piden el número
  de empleado (el mismo de «Empleados por botón»), el servidor rechaza la llamada directa a los métodos nativos desde la
  interfaz y se guarda qué empleado inició y quién pausó o terminó. Producir (cierre de la orden) y los administradores de
  Manufactura no tienen control. Apagado por defecto.
* 3.35.1: en «Permisos de operaciones» los usuarios de Odoo se agregan en una lista con «Agregar una línea» (antes, etiquetas sin un
  botón visible).
* 3.35.2: se quita el aviso de etiquetas repetidas («Acción») en los permisos de operaciones.
* 3.30.0: los rollos clasificados entran todos a Toluca/Stock/Liberación (sin transferencias 10 → 14/15/16/17); el lote de cada
  rollo guarda su clasificación y las siglas de sus defectos. Interruptor en Ajustes para volver al flujo anterior.
""",
    'author': 'Jose Sacramento Consolti',
    'license': 'LGPL-3',
    'depends': [
        'mrp',
        'mrp_account',  # 3.3.1: la orden de saldos entra a costo cero (_cal_price)
        'hr',
        'stock',
        'iot_scale_common',
        'mrp_caja_surtido',  # 3.33.0: escaneo de los traslados DESPERDICIOS ACABADO y ENTRADA PRODUCTO TERMINADO
        'quimibond_ficha_tecnica_tela',
    ],
    'data': [
        'security/ir.model.access.csv',
        'data/calidad.defecto.tela.csv',
        'data/ir_config_parameter.xml',
        'data/mrp_rollo_acceso_data.xml',
        'data/mrp_operacion_permiso_data.xml',
        'data/mrp_rollo_metraje_data.xml',
        'views/calidad_defecto_tela_views.xml',
        'views/mrp_inspeccion_restriccion_views.xml',
        'views/mrp_tara_producto_views.xml',
        'views/mrp_rollo_metraje_views.xml',
        'views/mrp_rollo_bitacora_views.xml',
        'views/mrp_rollo_final_views.xml',
        'views/mrp_production_views.xml',
        'views/mrp_workorder_views.xml',
        'views/mrp_operacion_permiso_views.xml',
        'views/liberacion_views.xml',
        'views/res_config_settings_views.xml',
        'views/stock_lot_views.xml',
        'views/hr_employee_views.xml',
        'wizard/rollo_pesaje_rama_wizard_views.xml',
        'wizard/rollo_desperdicio_rama_wizard_views.xml',
        'wizard/rollo_inspeccion_estacion_wizard_views.xml',
        'wizard/rollo_empaque_clasificacion_wizard_views.xml',
        'wizard/rollo_liberacion_lab_wizard_views.xml',
        'wizard/rollo_tramos_etiquetar_wizard_views.xml',
        'wizard/mrp_operacion_wizard_views.xml',
        'report/report_etiqueta_rama.xml',
        'views/mrp_rollo_acceso_views.xml',
        'views/menus.xml',
    ],
    'post_init_hook': 'post_init_hook',
    'installable': True,
    'application': False,
}
