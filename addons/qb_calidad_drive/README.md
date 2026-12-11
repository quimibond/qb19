# Libros de Calidad en Google Drive → mediciones (qb_calidad_drive)

Calidad captura hoy sus libros (formato F-IT-P-C05-02-01, hoja `CAPTURA LAB`) en **Google Sheets**, en dos carpetas de
Drive: Rama e Inspección. Este módulo los lee **solo para leer** (nunca escribe, mueve ni borra en Drive) y pasa cada
rollo × característica a una **inspección con medida** nativa (`quality.check`), igual que el puente
`qb_hojas_calidad_sgi` hace con los libros de Odoo. De ahí salen los resultados de producción y el Cpk del PPAP
(elementos 9 a 11) y el estudio de habilidad (puntos «PESO · RAMA», «ESPESOR · RAMA»…).

## Configuración (una vez)

1. En Google Cloud, un proyecto con **Google Drive API** y **Google Sheets API** habilitadas.
2. Una **cuenta de servicio** en ese proyecto y su **llave JSON**.
3. Compartir las dos carpetas de Drive con el correo de la cuenta de servicio (`…@….iam.gserviceaccount.com`) como
   **Lector**.
4. En Odoo, Ajustes → Técnico → Parámetros del sistema: clave `qb_calidad_drive.cuenta_servicio`, valor = el contenido
   completo del JSON. La llave vive solo ahí (no va en el repo).
5. Calidad → Configuración → **Carpetas de Drive de Calidad**: las dos carpetas ya vienen dadas de alta; «Probar
   acceso» confirma que Odoo las ve y «Leer ahora» hace la primera lectura.

## Qué lee

Cada hora (acción planificada «Libros de Calidad en Drive: pasar mediciones a Calidad») se listan las carpetas, con
sus subcarpetas, y se leen las hojas de cálculo que cambiaron en Drive desde la última lectura:

* **Solo el libro principal de cada artículo.** No se leen las plantillas y copias por su nombre: «BASE…»,
  «DESARROLLOS…», «(1)», «BD 2», «Copia de…», «respaldo». El artículo sale del encabezado de `CAPTURA LAB`
  («ARTICULO» y la clave a la derecha), no del nombre del archivo, que en Drive viene abreviado («WJ042-175 RAMA.»).
  Si aun así quedan dos libros del mismo tipo para el mismo artículo, vale el modificado más recientemente y el otro
  pasa a «No se lee» con el motivo (y pierde sus mediciones, que serían los mismos rollos dos veces).
* El producto es el de la clave del encabezado, o la misma clave con «I» al frente. Sin producto, el libro queda en
  «Error» con el motivo.
* Las mediciones se pasan con el mismo código que los libros de Odoo (`models/volcado.py` y `models/libro.py`):
  promedio de repeticiones, lote del rollo si existe, dictamen contra la especificación del libro (desde 1.0.3 «MÁX -3» se lee por valor absoluto, entre −3 y 3, y «MIN 40» como 40 o más; un mínimo sin máximo queda en el punto como tolerancia mínima 40 y máxima 0 y se lee con `qb.calidad.volcado._qb_limites`; sin número, como «170 +/-», no se dictamina), puntos «Bajo pedido» creados con la especificación del libro si no existen, y Rama en puntos propios
  «X · RAMA». Una celda que cambia se corrige y una que se borra quita su inspección en la siguiente lectura.
* Un archivo que ya no está en la carpeta se archiva con sus mediciones.
* **En segundo plano y por lotes** (1.0.1 y 1.0.2): cada pasada baja a lo más 20 libros por carpeta, primero los
  nunca leídos, guarda cada libro al terminarlo y deja de pasar mediciones a los 2 minutos; la acción planificada se
  vuelve a lanzar cada minuto hasta terminar. «Leer ahora» solo registra los libros de la carpeta y lanza la acción
  planificada en ese momento: un libro de Inspección trae miles de mediciones y no cabe en una petición de la
  pantalla. Leer ~90 libros en una sola petición topaba con el límite de tiempo de Odoo.sh (y se deshacía todo) y con
  el de Google (unas 60 lecturas de Sheets por minuto). Un libro con error que no cambió en Drive se reintenta cada
  hora, no en cada pasada.

## De Drive a los libros de Odoo

Cuando Calidad empiece a capturar un artículo en los libros de Odoo de `quimibond_hojas_calidad`, el puente
`qb_hojas_calidad_sgi` (1.2.0) lo detecta: en cuanto un libro de Odoo del mismo tipo y artículo pasa su primera
medición, el libro de Drive queda en «Se captura en Odoo», deja de leerse y conserva lo que ya pasó. El cambio es por
artículo y no duplica rollos.

## En el PPAP (1.0.5)

* **Tabla de 10 rollos** (elementos 9 y 10, SGI 57.210.0): un rollo es una columna del libro; si el producto tiene
  mediciones de Revisión de tela acabada, la tabla sale de ellas y no de Rama; la especificación es la del libro tal
  como la escribió Calidad y el lote, la orden del libro si `qb_calidad_mediciones` está instalado.
* **Plan de control desde los libros**: si el producto no tiene plan, «Actualizar desde Odoo» del PPAP arma uno en
  **borrador** con los puntos que salieron de sus libros (Rama e Inspección). Nunca vigente solo: Calidad completa
  criticidad, equipo de medición y plan de reacción, y lo libera. El criterio de muestreo va en la nota del plan desde
  el parámetro `qb_calidad_drive.plan_muestreo` (vacío: «por definir»).
* Desde 1.0.8 la «# ORDEN» del libro solo liga una orden de fabricación del mismo artículo (o su par con «I»): hay
  órdenes llamadas «1» a «5» de otros productos y ligar la medición a una hacía tronar la lectura de toda la carpeta.
  Además, un libro que truena queda en «Error» con su motivo y los demás siguen.
* Desde 1.0.7 la lectura no deja notas ni seguidores en el chatter de cada inspección (antes, «creado» de OdooBot por
  cada una: 235 mil mensajes en main) y «Leer ahora» del libro lo deja para la acción planificada en lugar de leerlo
  dentro de la petición (un libro grande se cortaba por tiempo).
* Desde 1.0.6 un libro sin la etiqueta «ARTICULO» toma la clave del primer renglón con forma de clave de artículo. El lote por el «# ROLLO» del libro solo se busca en el mismo artículo (o su par con «I»): antes el rollo
  «1» tomaba el lote «1» de cualquier producto. La fecha de control es la del libro y se escribe aparte, porque Odoo
  pone «ahora» al cambiar el dictamen; sin fecha o con fecha futura queda vacía (no entra a las ventanas del PPAP).
* Desde 1.0.4 la acción planificada no usa `registry.in_test_mode()`, que Odoo 19 ya no trae (1.0.2 y 1.0.3 fallaban
  antes de leer).

## Dónde se ve

* Calidad → **Libros de Calidad en Drive**: cada libro con su artículo, estado, motivo, última lectura y botón a sus
  mediciones y al archivo en Drive.
* Calidad → Configuración → **Carpetas de Drive de Calidad** (gerente de Calidad).

## Pruebas

`tests_puros/calidad_drive` (cliente de Google con una sesión de prueba, JWT firmado con una llave generada, libro
principal) corre en el CI. Las de Odoo (`tests/test_drive.py`, con un cliente de prueba y mediciones inventadas)
necesitan Enterprise: en el shell del build, `--test-tags qb_calidad_drive`.
