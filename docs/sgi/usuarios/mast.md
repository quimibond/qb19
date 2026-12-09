# Manual del Jefe MAST y SGI (día a día)

Para quien tiene el grupo **Jefe MAST y SGI**. Aquí está el trabajo de todos
los días; la configuración (procesos, documentos, parámetros, crons) está en
[../administracion/manual-jefe-mast.md](../administracion/manual-jefe-mast.md).

## 1. Qué ve al entrar

Todo el menú **SGI**, ordenado por capítulos de la norma desde 57.113.0:
**Inicio**, **Reportar**, **Sistema** (mapa, actividades, documentos, el MIID
y «Del Dropbox a Odoo»), **Planeación** (política, objetivos, partes
interesadas, riesgos, aspectos ambientales y requisitos legales),
**Seguridad y ambiente**, **Desempeño** (Tablero, indicadores, satisfacción,
auditorías, revisión por la dirección y Diagnóstico), **Mejora** y
**Configuración** (catálogos, Ajustes y Transición). Aprobaciones del SGI y
Publicar Mi procedimiento están en **Sistema** (desde 57.183.0 ya no hay
carpeta «Administración»).
Usted también es Usuario SGI y Auditor: tiene su propio procedimiento y lee
todo, salvo exámenes médicos (Salud ocupacional) y salarios (RH).

## 2. Su día

### 2.1 Vaciar su bandeja

**SGI → Inicio → Mis pendientes.** A usted le llegan, además de lo suyo:

- solicitudes de **cancelación de NC** (apruébelas con **Cancelar** en la NC,
  o conteste en el chatter);
- plazos de NC vencidos que ya escalaron a MAST;
- **validaciones** de mediciones de indicadores sin dueño;
- avisos de los crons: documentos por revisar, pilotos por vencer, acuses
  pendientes, calibraciones, programa de auditorías, Mi procedimiento por
  publicar (aviso semanal).

### 2.2 No conformidades

1. **SGI → Mejora → No conformidades**: agrupe por etapa (Abierta,
   Seguimiento, Cerrada, Cancelada) y filtre las vencidas.
   Cada NC tiene **Tipo** (desde 57.156.0): **Auditoría** (auditoría
   interna, externa o scorecard de cliente), **Indicador** (indicador
   incumplido) o **Proceso** (todo lo demás, también las reclamaciones). Sale
   solo del **Origen** que se captura; use los filtros «De auditoría», «De
   proceso» y «De indicador» o agrupe por «Tipo de NC».
2. Una NC no se cierra sin causa raíz, acciones terminadas (las correctivas,
   con evidencia: una nota o un archivo) y verificación de eficacia con
   resultado **Eficaz**, registrada en la fecha programada o después (y en una
   NC mayor, los 5 porqués y la lección aplicada). Si la verificación sale
   **No eficaz**, la NC pide una acción correctiva nueva (y, si estaba
   cerrada, regresa a Seguimiento). Solo la cierran el dueño del proceso o el Jefe MAST; ya cerrada,
   solo el Jefe MAST la modifica (el dueño del proceso puede reabrirla
   cambiando solo la etapa). Si hay que cerrarla sin cumplirlo, use **Cierre
   forzado (Jefe MAST)** con motivo; queda en el historial.
3. Para pasar una NC de Abierta a Seguimiento (o cerrarla sin pasar por
   Seguimiento) capture la **clasificación** y el **requisito (cláusula)**.
   Desde 57.97.0 hay cláusulas de tercer nivel (por ejemplo, 45001 8.1.2
   jerarquía de controles, 8.1.4 contratistas, 14001 6.1.2 aspectos
   ambientales); use la más precisa. El cierre forzado no lo pide.
4. **SGI → Mejora → Acciones correctivas** muestra todas las acciones de
   todos los orígenes, con filtro «De …».

### 2.3 Publicar Mi procedimiento

1. **SGI → Sistema → Publicar Mi procedimiento**.
2. Revise la pestaña de pendientes: puestos duplicados, empleados sin puesto,
   puestos sin roles y puestos con roles pero sin personas.
3. Publique un puesto o **Publicar todos los puestos**. A cada persona le
   llega el acuse de «leído y entendido».
4. **Acuses de lectura** muestra quién falta de firmar.
5. Los acuses pendientes ya no le llegan uno por uno. La gente con usuario
   recibe su propio aviso («Documentos por leer y firmar»); la que no tiene
   usuario, o que tiene usuario pero no puede abrir el documento, entra en el
   aviso de su jefe sobre el departamento del jefe («Acuses pendientes de su
   gente»). A usted solo le llegan los equipos de jefes sin usuario o **sin
   departamento** en su ficha y las personas sin jefe. La leyenda «no puede
   abrir el documento» solo aparece si Odoo no dejó agendar el aviso de la
   persona (falla al agendarlo); entonces le llega a usted. Para que deje de
   recibir los de un jefe, pida a RH que le asigne departamento o usuario.

### 2.4 Indicadores

1. **SGI → Desempeño → Indicadores → Mediciones**: filtre las pendientes
   de captura y de validación.
2. Un indicador nuevo nace «En prueba»; su dueño lo pasa a oficial (**Pasar
   a oficial**) después de revisar una vez los registros de una medición
   contra la realidad.
3. Si un automático no da valor, el campo «Último cálculo» dice por qué (sin
   fórmula, sin datos, error).
4. **Salud del SGI (desde 57.99.0):** los indicadores SG-01 a SG-10 nacen en
   prueba, del proceso E2 y con usted (o el dueño de E2) como responsable.
   Revise la primera medición de cada uno con **Registros** contra la
   realidad y páselo a oficial (regla I-2). Sus mediciones se quedan
   «capturadas»: no se validan ni piden causa y plan, y no salen en su
   bandeja. Para que alguien no cuente en SG-02 (por ejemplo, el CEO),
   ponga su id de usuario en `quimibond_sgi.health_excluded_user_ids`; para
   agregar destinatarios al correo de los lunes, en
   `quimibond_sgi.health_mail_user_ids` (ids separados por coma, en
   **Ajustes → Técnico → Parámetros del sistema**).

5. **Metas congeladas (desde 57.100.0):** al validar, la medición guarda las
   metas con las que se juzgó; si cambia la meta del indicador o corrige un
   escalón, las validadas no cambian de color (la ficha lo dice y el chatter
   del indicador cuenta cuántas). Para juzgar una validada con la meta nueva,
   use «Regresar a pendiente» y vuelva a validarla. Si corrige el valor de
   una validada sin reabrirla, el color sale de las metas guardadas.

6. **Sin dato y recálculo (desde 57.104.0):** el menú **Mediciones** y el
   botón «Mediciones» abren con el filtro «Con dato»; quítelo para ver las
   pendientes y las sin dato. El cron diario re-mide también las «sin dato»
   y las capturadas no validadas de los últimos 2 meses (el antes y el
   después quedan en el chatter de cada medición). Para re-medir todos los
   meses de un indicador: lista de indicadores → selecciónelo → **Recalcular
   mediciones** (solo Administrador SGI). Una medición con «Valor corregido
   a mano» no se recalcula sola; «Recalcular valor» quita la marca.
   **Registro vacío:** una fórmula «más bajo es mejor» cuya fuente nunca ha
   tenido registros (SST-01, C5-01) sale «Sin dato» hasta que alguien
   capture el primero. **TI-01:** junio, julio y agosto de 2026 quedaron
   validadas en 0 sin dato real; regréselas a pendiente, capture la
   disponibilidad del reporte de Odoo.sh y valídelas (las metas se vuelven a
   guardar).

### 2.4.1 Competencias, cliente automotriz e IA (desde 57.100.0)

- **Exámenes y cursos:** en **Empleados → Competencias SGI**, «Exámenes y
  competencias (Encuestas)» y «Cursos y competencias (eLearning)» ligan cada
  examen de certificación o curso con una competencia y un nivel; del curso,
  capture «Vigencia (meses)» si la competencia se renueva (por ejemplo,
  brigadas cada 12). Quien aprueba o termina la recibe sola y a los 90 días su
  jefe evalúa la eficacia (usted ve todas en «Eficacia de la capacitación» y
  es el único que cambia un resultado ya registrado).
- **Cliente automotriz:** en el contacto, «Exige PPAP ante cambios» y «Exige
  plan de contingencia» (las marca Calidad). Con ellas, el ECO de un producto
  que se les vende marca solo «Requiere PPAP» y genera un PPAP por cliente al
  aplicarse. Una salida validada sin CoA a un cliente que lo exige le avisa al
  Jefe de Calidad (o a usted si no hay) hasta que se adjunte.
- **PPAP automático (desde 57.204.0):** el PPAP se llena solo al crearse y con
  «Actualizar desde Odoo»: cada elemento liga su evidencia (columna «Evidencia
  en Odoo») y dice de dónde sale; pasa a Listo solo si la evidencia está
  vigente, emitida o cerrada, y nunca le quita un estado que usted puso.
  «Emitir PSW» firma el PSW cuando los elementos a presentar están listos y
  «Generar paquete» adjunta el paquete con la evidencia en PDF. Al liberar un
  desarrollo de un cliente que exige PPAP, el PPAP se crea solo con el «Nivel
  de PPAP que pide» del cliente.
- **AMEF de proceso desde Odoo (desde 57.205.0):** en un AMEF en borrador con
  producto, «Actualizar desde Odoo» escribe los pasos (la ruta del producto),
  un modo de falla por cada punto de control con característica y uno por cada
  desviación de las NC del producto de los últimos 12 meses, con sus datos de
  ocurrencia. Severidad, ocurrencia, detección, efecto y causa las califica el
  equipo: Odoo no las inventa. Si el producto no tiene AMEF, el PPAP crea uno
  en borrador.
- **IA en la NC:** apagada. Se enciende solo con la autorización escrita de
  Jose (manual de administración, sección 12). Encendida, en la pestaña
  «Desviación y análisis» de una NC abierta aparece «Pedir sugerencia a la
  IA»; la sugerencia es un borrador que usted copia con los botones. La causa
  raíz siempre la escribe el responsable.

### 2.5 Revisar la salud del SGI

**SGI → Desempeño → Diagnóstico**: Diagnóstico del SGI, Cumplimiento
de procedimientos (sin el filtro «Medibles» y agrupado por método de
medición: qué actividades se miden de verdad), Registro de cumplimiento (con
el botón **Por semana**) y Faltantes de especificación (lo que impide
publicar un proceso; filtro **Medición por revisar**). Detalle de cómo
leerlos en el manual de administración.

Desde 57.98.0 la sección **Documental** del Diagnóstico lista los reportes del
SGI que imprimen **sin formato controlado** (sin clave): dé de alta su mapeo en
**SGI → Configuración → Formatos en documentos de Odoo**.

### 2.5.1 Lo impreso y los colores (desde 57.98.0)

- **Pie de página:** los reportes propios del SGI (NC, incidente, revisión por
  la dirección, auditoría, CoA, matrices, AMEF, LOTO, lista maestra, NEWS,
  retención, permiso de trabajo y ficha por máquina) llevan en **cada hoja**
  la clave, la revisión, la **fecha de emisión** del documento vigente ligado y
  «Página x de y». Si el documento no tiene fecha de emisión, el pie sale sin
  ella: llénela en el documento (hoy faltan en 14). Los reportes de otras apps
  (venta, compra, entrega, orden de producción) y las etiquetas conservan el
  pie al final de la hoja, ahora con la emisión.
- **Colores:** un estado se pinta igual en todo el SGI: gris = borrador,
  cancelado u obsoleto; azul = abierto o en curso; amarillo = pendiente o por
  vencer; rojo = vencido o rechazado; verde = cerrado, vigente o validado
  (tabla completa en el README del módulo, sección «Colores»).
- **Filtros:** en todas las listas, **Míos** muestra lo suyo; en AMEF y
  riesgos, **De mis procesos**. Varias listas abren ya filtradas (permisos y
  revisiones sin cerrar, AMEF vigentes, PPAP en proceso, programa de este año,
  aspectos significativos, objetivos por política, proveedores por
  clasificación): quite el filtro para ver todo.

### 2.5.2 Fichas, diagramas y copias guardadas (desde 57.101.0)

- **8D, solicitud de desarrollo, responsiva de EPP y eficiencias** también
  llevan el pie en cada hoja. El 8D sale solo con la página: no comparte la
  clave del reporte de NC.
- **Diagnóstico → Documental:** los reportes cuyo formato aún no tiene clave
  del SGI (ficha del indicador, diagramas, programa contra realizado, mapa de
  calor de R&O y ambiental, 8D) salen en una línea aparte, informativa:
  imprimen solo con la página y la clave se da de alta en el código, no en
  «Formatos en documentos de Odoo».
- **Diagramas en PDF:** en la barra del diagrama, el botón PDF (junto a la
  impresora) imprime en formato controlado el mapa de procesos, la
  interacción (4.4), la tortuga, los roles (5.3) y el contexto (4.1/4.2); las
  flechas salen como tabla «Conexiones». En riesgos imprime el mapa de calor
  del instrumento elegido. Carriles y PDCA siguen con la impresora de
  pantalla.
- **Acta de revisión por la dirección:** al imprimir un acta **cerrada**, la
  copia queda guardada como adjunto y se vuelve a entregar igual. Si usted la
  regresa a borrador, la copia se renombra «(reabierta el …)» y no se borra;
  al cerrarla otra vez se guarda la nueva. El acta cerrada imprime la copia
  guardada; para corregirla, reábrala (la copia anterior se renombra).
- **Nombre del archivo** con folio en NC, 8D, auditoría, acta, incidente y
  AMEF.

### 2.5.2b Registro de cumplimiento: arranque, saneamiento y No aplica masivo (desde 57.149.0)

- **Fecha de arranque** (SGI → Configuración → Ajustes,
  bloque «Registro de cumplimiento»; por omisión 2026-10-05): un periodo que
  venció antes de esa fecha no se crea, no escala en Mis pendientes ni pone la
  actividad en rojo.
- **No aplica: anteriores al arranque** (botón de la lista de Registro de
  cumplimiento, solo usted): pone «No aplica este periodo» en los periodos
  «Pendiente» sin nota de avance que vencieron antes del arranque, con el
  motivo «Periodo vencido antes de la implementación del SGI» y una nota en
  su historial. La actualización a 57.149.0 lo corre una vez (los 12 anuales
  creados el 05/10/2026); volver a correrlo no hace nada.
- **No aplica este periodo a varios**: seleccione renglones en la lista y
  pulse el botón; el mismo motivo queda en cada uno. «Hecha» y «En proceso»
  siguen siendo de uno en uno (la evidencia es de cada periodo).
- **Escalamientos accionables**: quien escala ve un renglón por periodo
  atrasado de cada persona, con Hecho y No aplica. Al marcar un periodo, la
  medición de la actividad y Mis pendientes de todos se ponen al día en ese
  momento.

### 2.5.2c Bandeja accionable, correo diario y ligas (desde 57.150.0)

- **Cada renglón con su botón**: NC → **Registrar paso** (contención, causa
  raíz o plan), requisito legal → **Evaluar**, documento por revisar →
  **Revisar** (sigue vigente o necesita cambio), solicitudes y aprobaciones
  → **Aprobar** / **Rechazar**, revisión de medición → **Sí, es lo que
  hago** / **No corresponde**. **Hecho** ya no sale donde no hace nada.
- **Correo diario de Mis pendientes** (lo atrasado y lo que vence pronto,
  a cada persona): sale **apagado**. Para encenderlo: Ajustes → Técnico →
  Acciones planificadas → «SGI: Mis pendientes (correo diario por persona)»
  → Activo (12:00 UTC, 06:00 de México). Cada quien lo apaga en su perfil →
  Preferencias.
- **No repetir avisos en la campana** (Ajustes del SGI, bloque «Registro de
  cumplimiento», apagado por omisión): encendido, el aviso de un cron sobre
  una NC, un documento por revisar, un requisito legal o una acción no se
  crea como actividad si la persona ya lo ve como renglón propio en Mis
  pendientes. Conviene encenderlo junto con el correo diario.
- **Ligas nuevas**: en la NC, **Hallazgo**, **Auditoría** e **Indicador**
  (de dónde nació); en el proceso, **Auditorías**, **Hallazgos** y
  **Periodos atrasados**; en el documento controlado, **Riesgos que
  controla**; en el indicador, **NC generadas**.
- **Menús**: «Documentos controlados», «Todos los indicadores» y «Todas las
  auditorías» (antes repetían el nombre de su carpeta). El **Dueño de
  proceso** ya ve las carpetas Documentos e Indicadores (lectura; «Acuses de
  lectura» y «Solicitudes de cambio» siguen como antes). «Resolver menú de
  Odoo» y «Asignar clave nueva» (menú Acción de Documentos) solo le salen a
  usted.

### 2.5.3 El Manual del SGI (MIID) y el P-G01 generados desde Odoo (desde 57.105.0; generados desde 57.146.0 y 57.148.0)

**SGI → Sistema → Manual del SGI** es una carpeta con cinco entradas:
**Manual (MIID)**, **Control de información documentada (P-G01)**,
**Textos** (las secciones de los dos, agrupadas por documento),
**Revisiones** (todas las revisiones publicadas de los dos) y
**Solicitudes de cambio** (las generadas desde el manual o el P-G01).

Los dos documentos se arman igual: muy poco texto fijo y los datos vivos del
SGI. Ninguno describe en prosa lo que el sistema muestra.

- **El Manual (24 secciones)** trae las normas y cláusulas cargadas, los
  procesos con su mapa e interacción, la política, los objetivos, los
  dueños y los puestos que ejecutan, aprueban y escalan en cada proceso,
  los tipos de documento, los controles operacionales, los plazos de NC, la
  correspondencia por cláusula con las actividades que la cumplen, los
  procedimientos anteriores, los anexos y el control de cambios. Su
  capítulo 6 solo cita al P-G01 y deja los tipos de documento.
- **El P-G01 (14 secciones, en el orden de la revisión 11)** trae las
  reglas de quién elabora, aprueba, publica, difunde y resguarda cada tipo
  de documento, los plazos que aplica el sistema, y como «rutinas» las
  actividades de E2 ligadas a él (E2.01, E2.02, E2.03, E2.36, E2.42 y
  E2.43: quién, cuándo y criterio de terminado). Su primera revisión desde
  Odoo es la 12; al aprobarse, la del Dropbox queda «Migrado a Odoo».

Lo que sigue aplica a los dos:

- **Lo que ve en pantalla y en «Vista en PDF (borrador)»** es la vista del
  sistema, marcada «Borrador — no vigente». La revisión vigente es el
  documento de Documentos («PDF de la revisión vigente»).
- **Pantalla por capítulos (desde 57.161.0):** una pestaña por capítulo
  con la letra de Odoo. Los procesos, la política, los objetivos, las
  normas, los tipos de documento y las rutinas del P-G01 son listas que se
  abren; las tablas que no son registros (roles, plazos, controles,
  correspondencia, anexos) se ven como tabla. Cada apartado con pantalla en
  Odoo tiene su botón «Abrir en Odoo»; en el PDF sale la ruta.
- **Textos:** usted edita cada sección; cada sección dice de qué documento
  es y en qué pestaña sale (por su numeral). El texto es corto: lo que eran
  viñetas o tablas son **renglones** (pestaña «Renglones» de la sección:
  concepto, numeral, descripción, hasta dos columnas más y la pantalla en
  Odoo; en tabla o en lista, con los títulos de columna que usted ponga).
  Escriba `[[datos]]` en un párrafo propio para decidir dónde van los
  renglones y los datos del sistema (si no, van al final). La sección
  también tiene su «Pantalla en Odoo». «Texto solo si no hay datos» deja el
  texto como respaldo. Editar un renglón cuenta como editar la sección.
- **Lo que es dato se edita en su registro (desde 57.162.0), no en Textos:**
  el alcance en cada **Norma** («Alcance certificado»); lo que no aplica en
  la **Cláusula** («No aplica», el inciso y su justificación); las reglas
  que el sistema hace cumplir en **Configuración → Reglas
  del sistema** (tema, cláusulas, regla y pantalla); y quién elabora,
  dónde, quién revisa y quién aprueba cada tipo en **Tipos de documento**.
  El MIID y el P-G01 los leen, y el aviso diario de «ya no coincide» también
  los vigila. La «Situación» de cada anexo del
  Manual es una nota por renglón (7.2). Las secciones se archivan; no se
  borran. Cuando una actualización trae texto nuevo para una sección que
  usted editó, no la pisa: le deja una nota en el historial de la sección.
- **Lo que falta para aprobar (desde 57.164.0):** arriba del manual salen
  dos listas: las secciones por confirmar, con «Confirmar» y «Editar», y los
  procesos que faltan por publicar, con cuántos faltantes bloquean, «Qué
  falta» y, en verde, «Publicar» cuando ya se puede. La lista se vacía sola.
- **«Por confirmar»:** mientras una sección esté marcada (con la nota de qué
  falta), ninguna revisión de su documento se envía ni se aprueba. La carga
  del Manual trae cuatro: 1.2 (alcance de ISO 45001), 1.3 (justificación de
  las no aplicabilidades), 7.1 (P-A13, P-A22 y P-A30 sin registrar) y 7.2
  (situación de cada anexo). Lo quitan usted, Dirección o el Administrador
  SGI; queda en el historial de la sección.
- **Procesos:** el Manual solo se aprueba cuando **todos** los procesos
  activos están «Vigente» (piloto no cuenta); el P-G01, cuando E2 lo está.
  La pantalla y el Diagnóstico dicen qué falta.
- **Solicitar el cambio:** con todo confirmado, **Solicitar cambio de
  revisión** arma la solicitud de cambio documental de siempre con el PDF
  generado, la revisión propuesta y las diferencias. Revísela y **Envíela**
  usted: si los datos cambiaron desde que se armó, al enviar se genera otra
  vez el PDF (el anterior queda renombrado «(sustituido el …)»). Firman:
  Elaboró usted, Revisó el dueño de E2 y Aprobó Dirección. Lo que se firma
  es lo que se publica: al aprobarse queda la revisión nueva (la anterior
  obsoleta, con su archivo) y empiezan los acuses.
- **Si los datos cambian a mitad de la firma:** se publica lo firmado y al
  día siguiente le llega el aviso de que el documento ya no coincide;
  solicite otro cambio. Si las firmas se completan pero hay una sección por
  confirmar o el proceso sin publicar, la aprobación espera y le llega un
  aviso; al quitar el candado, la sincronización diaria con Sign la aprueba.
- **Aviso diario:** cuando el Manual o el P-G01 vigente ya no coincide con
  el sistema le llega un solo aviso por documento («El MIID vigente ya no
  coincide con el sistema», «El P-G01 vigente ya no coincide con el
  sistema») con las diferencias; vence a los 3 días hábiles y se cierra solo
  cuando vuelve a coincidir. Cada documento solo vigila lo que imprime: un
  cambio de dueño de proceso toca al Manual, no al P-G01; un plazo
  documental toca al P-G01, no al Manual. Los cargados del Dropbox no
  tienen contra qué comparar: no avisan hasta la primera revisión aprobada
  desde Odoo.
- **Antes de la primera aprobación:** capture los puestos del documento
  vigente (los acuses salen de ahí) y, si lo decide, corrija su revisión
  (el control de cambios imprime lo que hay en Odoo).

### 2.6 Seguridad y ambiente (desde 57.96.0)

- **IPER de riesgo alto:** al controlarlo o cerrarlo, declare la jerarquía del
  control (eliminación, sustitución, ingeniería, administrativo o EPP) en el
  riesgo o en sus acciones terminadas. Con solo EPP no se puede: registre y
  termine un control de mayor nivel.
- **Cerrar un incidente** pide, además del SCAT y las acciones terminadas:
  equipo de investigación con al menos un trabajador sin personal a su cargo
  o un integrante de la Comisión de Seguridad e Higiene; verificación de
  eficacia «Eficaz» con fecha y nota (pestaña **Investigación y eficacia**);
  y, si es moderado, grave o fatal con IPER ligado, el IPER reevaluado
  después del evento (**Registrar evaluación** en el riesgo). «No eficaz»
  regresa el incidente a Acciones y pide una acción nueva.
- **Permisos de trabajo:** cada hora le llega un aviso por cada permiso
  vencido que sigue autorizado. Un permiso no se cierra ni se cancela mientras
  un bloqueo (LOTO) ligado siga aplicado.
- **Requisitos legales:** los botones **Cumple**, **Cumple parcialmente**,
  **No cumple** y **No aplica** abren el registro de la evaluación con la
  evidencia (o el motivo por el que no aplica). Sin ella no se registra.
- **Aspectos ambientales:** se registran en **SGI → Planeación →
  Aspectos ambientales**, con su etapa del ciclo de vida. Un riesgo ya no se
  captura a mano como «Aspecto ambiental»; si el aspecto necesita acciones,
  use **Tratar como riesgo** desde el aspecto.

### 2.6.1 Tableta de planta (desde 57.186.0)

La gente de planta sin usuario de Odoo firma sus acuses en una tableta
compartida con su PIN (decisión de Jose, 22-oct-2026: sin papel). Para
encenderla:

1. **Sistemas** crea un usuario interno compartido **sin empleado** (por
   ejemplo `tableta.tejido@`), con «SGI en planta» como acción de inicio.
2. Usted da de alta la tableta en **SGI → Configuración → Tabletas de
   planta**: nombre («Tableta Tejido»), la cuenta y los **departamentos**
   cuya gente firma ahí. Al guardar, la cuenta recibe el grupo «Tableta de
   planta (SGI)».
3. **RH** genera los PIN (manual de RH, sección 2).
4. En la tableta, la persona elige su nombre, teclea su PIN y firma sus
   acuses pendientes. Queda la tableta y la hora en el acuse.

### 2.7 La transición

**SGI → Sistema → Del Dropbox a Odoo → Avance de la transición**: por proceso,
procedimientos sustituidos, rutinas resueltas y documentos migrados. Usted
importa las rutinas (**Importar rutinas**, primero **Probar (modo de
prueba)**) y corrige clase y estado de los formatos.

### 2.8 Instructivos en Conocimiento (desde quimibond_sgi_knowledge 1.2.0)

Los manuales del SGI, los instructivos (IT), controles operacionales (CO),
protocolos y reglamentos también se leen en **Conocimiento → SGI**. Los
manuales se actualizan solos con cada versión del sistema, salvo los que
alguien editó en Conocimiento (a esos les queda un mensaje para comparar).

1. **Importar:** **SGI → Configuración → Transición → Importar documentos a
   Conocimiento**. Empiece con **CO y C4** (los cinco controles operacionales
   y los instructivos de C4); el asistente trabaja por lotes de 10 y dice qué
   importó, qué ya estaba, qué no pudo leer (PDF escaneado) y qué actividades
   ligó o sugiere. Los documentos de la familia P-I01 nunca se importan
   (L-001) y los restringidos tampoco. El documento controlado no cambia.
2. **Borradores:** cada documento queda como borrador bajo su proceso, con el
   PDF vigente adjunto. Solo lo ven el dueño del proceso y usted.
3. **Revisar:** **SGI → Sistema → Conocimiento del SGI** lista los borradores
   («Por publicar»). El dueño corrige el texto comparándolo con el PDF y pide
   la publicación con **Pedir publicación**: a usted le llega una actividad.
4. **Publicar:** en la lista o en la ficha del documento, **Publicar**
   congela el artículo como revisión nueva del documento (PDF, misma clave y
   título, clave anterior y documento padre), obsoleta la anterior, pide
   acuses a los puestos y re-apunta las actividades. El artículo queda
   bloqueado y lo leen todos. Los puestos que usan el documento verán su Mi
   procedimiento desactualizado: es la revisión nueva.
5. **Cambios después de publicar:** si alguien desbloquea y cambia un
   artículo publicado, sale como «Cambió desde la publicación» y le llega un
   aviso diario para publicarlo otra vez.

En Conocimiento no use **Mover a la papelera** con artículos del SGI: la
papelera los borra a los días. El espacio de 2025 quedó como «SGI (estructura
2025, sin uso)»; usted decide si lo archiva.

## 3. Lo que le llega solo

Además de lo anterior: la NC mayor (correo crítico), incidentes graves, los
escalamientos de acciones vencidas y el aviso semanal de puestos con Mi
procedimiento sin publicar o desactualizado.

## 4. Lo que no puede hacer y a quién pedirlo

| No puede… | Pídalo a… |
|---|---|
| Cargar el catálogo por archivo | Administrador SGI |
| Cambiar Ajustes generales | Administrador del sistema (Ajustes) |
| Crear usuarios o cambiar grupos | Los decide Dirección; los crea Sistemas |
| Ver exámenes médicos | Salud ocupacional (Coordinador de RH) |
| Ver salarios de eficiencias | RH y Nóminas |

## 5. Preguntas frecuentes

- **«Una persona dice que no le aparece su procedimiento.»** Revise que el
  empleado tenga puesto y usuario, que el puesto tenga actividades y que esté
  publicado (pestaña de pendientes de Publicar Mi procedimiento).
- **«Apagué una fuente de NC automática y quiero saber cuántas se
  omitieron.»** En Configuración → Fuentes de NC automáticas, cada fuente
  cuenta las omisiones y guarda la última.
- **«Un aviso sigue abierto aunque ya se resolvió.»** Los crons cierran solos
  los avisos cuya causa se resolvió en su siguiente corrida diaria.

## Completar las propuestas de actividad (57.108.0)

Quien propone una actividad contesta seis preguntas sencillas; lo técnico lo
completa usted antes de aprobar. En la solicitud de Aprobaciones
(«Proponer cambio a mi procedimiento»), pulse **Completar antes de aprobar**:
abre la propuesta con todos los campos y arriba **lo que falta para
publicarla** (criterio de terminado, escalamiento, vencimiento, pantalla de
Odoo, instructivo o pasos). Complete y pulse **Guardar y actualizar la
solicitud**: el antes → después de la solicitud ya incluye lo que agregó.

## Asistentes (57.109.0)

- **Configurar una aprobación.** En SGI → Sistema → Aprobaciones del
  SGI, pulse **Configurar** en el renglón: diga qué se aprueba (la acción de
  un documento, una decisión que se pide en Aprobaciones o algo que se firma),
  si es siempre o solo a veces, y revise la vista previa antes de
  **Activar**. Las que solo necesitan una solicitud en Aprobaciones se activan
  en lote con **Activar las sugeridas como solicitud**. Las que faltan le
  llegan como aviso por proceso en Mis pendientes.
- **Por qué no hay dato** (desde 57.169.0). Cada medición «Sin dato» dice su
  causa: *Foto* (el indicador mide el estado de hoy y un mes pasado no se
  reconstruye; es normal y la ficha del indicador ya no las lista), *Antes de
  «Medir desde»*, *Falta configurar* (botón **Dónde se arregla** en la ficha
  del indicador: Ajustes para la capacidad instalada, Puestos para la
  plantilla autorizada), *La fuente no tiene registros* (no se captura en
  Odoo) y *Sin casos en el periodo*. En Mediciones, el filtro **Sin dato por
  arreglar** deja solo las dos que piden acción.
- **Nuevo indicador.** En SGI → Desempeño → Indicadores → Todos los indicadores, botón **Nuevo indicador**:
  elija qué quiere saber, de qué registros y cuáles cuentan (filtro visual);
  la vista previa muestra cómo habrían salido los últimos tres periodos y
  qué registros cuenta. Se crea en «prueba».
- **Medición de una actividad.** En la pestaña de medición de la actividad,
  el filtro es visual, la fecha y quién la hizo se eligen por su nombre, y
  «Lo que cuenta hoy» muestra los registros de 30 días y a quién se le
  atribuyen.
- **Quién la hizo, por el historial (57.111.0).** Cuando el modelo no tiene
  un campo de «quién lo validó» (transferencias, órdenes de fabricación, NC,
  solicitudes), marque **Quién lo hizo: quien lo pasó a su estado
  (historial)**: cuenta a quien pasó el registro a su estado actual, no al
  último que lo editó. Las que se medían con «write_uid» ya vienen marcadas.
- **Medición manual a propósito (57.112.0).** Si la actividad se hace en Odoo
  pero su evidencia es una revisión, un reporte o una junta, escriba **Por qué
  se mide a mano** (qué se revisa y dónde queda la decisión): se mide con el
  registro de cumplimiento y deja de salir «Se hace en Odoo, se mide a mano».
- **Categorías con asunto (57.116.0).** Varias aprobaciones comparten una
  categoría de Aprobaciones por área. En la categoría, la lista **Asuntos**
  liga cada asunto con su aprobación del SGI. Quien pide elige el asunto, y
  ese asunto define quién aprueba.
- **Riesgos reportados.** Cualquiera puede reportar un riesgo u oportunidad
  en SGI → Reportar; a usted le llega «Evaluar riesgo reportado» para
  confirmar probabilidad, impacto, proceso y categoría.
