# qb_pedimento — Pedimentos

Un expediente por pedimento, de importación o exportación, dentro de Odoo. Sustituye
a los Excel F-P-A-16-05 IMPORTACIONES y F-P-A-16-06 EXPORTACIONES que lleva Logística.
El diseño y la evidencia de cada decisión están en
[`docs/superpowers/specs/2026-10-23-pedimentos-design.md`](../../docs/superpowers/specs/2026-10-23-pedimentos-design.md).

## Qué guarda

| Pestaña | Contenido |
|---|---|
| Encabezado | Folio del expediente (`PED00001`, consecutivo como el `PV` de ventas; desde 1.4.0, antes el nombre era el número), número (`26 16 3774 6000206`, puede capturarse al final; validado: año, aduana, patente, consecutivo), clave (A1, V1, V5, R1), aduana y patente (salen del número), proveedor o cliente, agencia, referencia de la agencia, fechas de cada etapa. |
| Documentos | Checklist según la operación: importación, exportación o virtual. Cada documento se cumple con su archivo o con «No aplica» (en uno obligatorio, con el motivo en «Folio / nota»). Los que vencen (carta encomienda, certificados de origen; columna «Tiene vigencia» en Configuración) piden «Vigente hasta» y no cuentan si vencieron antes del pago del pedimento. |
| Ligado a | Compras, ventas, recepciones o entregas, facturas de la mercancía y facturas de la agencia (muchos a muchos). |
| Contribuciones y partidas | Valor comercial y en aduana, tipo de cambio; DTA, IGI, IVA, PRV, IVA/PRV y multas; partidas con fracción arancelaria y tasa de IGI. |
| Cuenta de gastos y garantías | Total de la cuenta de gastos, anticipo y saldo (negativo = a favor de Quimibond, como en el Excel); garantías navieras, depósitos y cuenta aduanera hasta que se devuelven. |
| Embarque | Incoterm, BL o guía, booking, contenedores, COVE, DODA y Entry. |

## Tipo de operación (desde 1.4.0)

Cada expediente tiene un **tipo de operación** que quita del checklist lo que no se pide
(Configuración → Tipos de operación, editable):

| Tipo | No se piden |
|---|---|
| Compra o venta comercial | (checklist completo) |
| Mensajería / paquetería (DHL, UPS, FedEx) | Carta encomienda, Carta 3.1.8 |
| Muestras sin valor comercial | Carta encomienda, Carta 3.1.8 |

Cambiar el tipo rehace el checklist: quita los documentos vacíos que ya no aplican (los que
tienen archivo se quedan) y repone los que vuelven a aplicar.

**Pedimento de importación del cliente.** En la venta virtual (V1) hay dos pedimentos: nuestra
exportación y la importación del cliente. El documento «Pedimento de importación del cliente
(virtual)» se pide solo en exportaciones virtuales a clientes con la casilla **Nos manda su
pedimento de importación** (contacto → Ventas y compras, debajo de «Venta con pedimento
virtual»): Lear y FXI sí, Shawmut no. Su número va en «Pedimento de importación del cliente» y,
al cargar el expediente, el archivo que trae ese número cae en su documento y no en el
«Pedimento pagado».

## Requerimientos de la autoridad (desde 1.4.0)

Cuando la Secretaría de Economía, la aduana o el SAT rechaza la operación o pide documentos, se
registra en la pestaña **Requerimientos** del expediente: autoridad, fecha, motivo, documentos que
piden, fecha límite, responsable, oficio, respuesta y estado (Abierto, Contestado, Resuelto,
Rechazo definitivo). Con fecha límite deja una actividad al responsable que vence ese día. El
expediente muestra un aviso y **no se cierra** con requerimientos abiertos o contestados sin
resolver. Reporte: Pedimentos → Reportes → Requerimientos de la autoridad.

## Cargar el expediente completo

En el expediente, botón **Cargar expediente**. También está arriba de la pestaña Documentos.

1. **Subir los archivos.** Se suben todos de una vez: PDF, XML o un ZIP con todo, como los que mandan las agencias («REF. 82194-51473-MZ.zip», «26-03-26.zip»).
2. **Revisar la propuesta.** Al dar **Clasificar**, Odoo abre los ZIP y propone a qué documento del checklist va cada archivo según su nombre. Se lo reconoce así:

   | Nombre del archivo | Documento |
   |---|---|
   | «17404306000661NORMAL_PAGADO.PDF», «…SIMPDEC_PAGADO», «26-07-1612-6000590.pdf» | Pedimento |
   | «JJ28104.XML» | Cuenta de gastos |
   | «Doda5001894.PDF» | DODA |
   | «CEO TMEC 2026 SHAWMUT.pdf» | Certificado de origen |

   Un archivo puede cubrir varios documentos: «INVOICE AND PL BIANCO.pdf» va como factura y como packing list. Si el nombre trae el número de **otro** pedimento, la línea sale marcada con un aviso.
3. **Guardar.** Se puede cambiar el documento de cada archivo o marcarlo «No guardar». Los archivos sin documento quedan como adjuntos del expediente.
4. **Un solo PDF con todo el expediente.** Se marca «Es un solo archivo con todo el expediente» y cubre todos los documentos que pide la operación.

Los patrones se ajustan en Configuración → Documentos del expediente, columna «Patrón del nombre de archivo» (expresión regular). Una actualización del módulo no pisa lo editado.

## Archivos desde la memoria de correo

Las agencias mandan el pedimento pagado, el DODA y lo demás por correo a Logística, Contabilidad y CxC, y la
memoria de correo (Supabase) guarda cada adjunto. La tarea «Pedimentos - Traer archivos de la memoria» corre
cada hora con 50 expedientes (primero los que nunca se buscaron, después los abiertos cada semana): busca los
correos que traen el consecutivo del pedimento en el asunto o en el texto de un adjunto, entre 60 días antes
y 120 días después de sus fechas, baja sus adjuntos (sin firmas, imágenes chicas ni correos reenviados, sin
repetidos), los clasifica como «Cargar expediente» y los guarda. Deja fuera los archivos cuyo nombre trae
otro pedimento y no vuelve a traer uno que el expediente ya tiene. Las hojas de control de Logística
(F-P-A-16-05/06, «IMPORTACIONES 2025.xlsx») listan todos los pedimentos: no se traen, y el texto de una hoja
de cálculo no basta para ligar un correo al pedimento (desde 1.3.1). «Última búsqueda en la memoria» dice
cuándo fue. Usa `quimibond_intelligence.supabase_url` y `supabase_service_key` (los parámetros del push).

## Etapas

`Preparación → En tránsito → En aduana → Despachado → Entregado / Cruzado → Cerrado`.

- El expediente nace con su folio (`PED00001`) aunque todavía no haya número: la compra, la recepción y el seguimiento avanzan sin él y se busca por folio, número o referencia de la agencia.
- **Despachado** exige el número de pedimento.
- **Cerrado** exige además que no haya requerimientos de la autoridad sin resolver, la fecha de entrega o cruce, todos los documentos obligatorios vigentes a la fecha de pago y la cuenta de gastos (el total o la factura de la agencia).
- «Días hábiles a cierre» mide el indicador C2-05 (meta: 5).

## Lo que hace solo

- **Copia el número a la localización mexicana** cuando `l10n_mx_edi` está instalado. Va a
  `stock.picking.l10n_mx_edi_pedimento_number` y a `stock.landed.cost.l10n_mx_edi_customs_number`
  en borrador, con dos espacios. De ahí Odoo lo lleva a los lotes y al CFDI.
- **Crea el costo en destino en borrador** («Crear costo en destino», solo importación). Pone IGI, DTA,
  PRV y los gastos sin IVA sobre las recepciones validadas. Contabilidad lo revisa y lo valida. Los
  productos se configuran en Pedimentos → Configuración → Ajustes.
- **Avisa cada día con una actividad al responsable**, y no repite el aviso mientras siga abierto:
  - despachado sin cruce ni llegada en 3 días hábiles (C2.31);
  - entregado sin cerrar en 5 días hábiles (C2.32);
  - garantía sin devolver a los 60 días.

  Los plazos se cambian en Ajustes. Al cerrar el expediente o devolver la garantía, el aviso se marca hecho.
- **Revisa el expediente contra contabilidad** (1.2.0, solo importaciones pagadas). En la pestaña Contribuciones,
  «Contra contabilidad» compara DTA, IGI y PRV con las líneas de esos productos en las facturas publicadas ligadas
  (de la mercancía y de la agencia), y el IVA + IVA/PRV con las líneas de impuesto de la factura de impuestos (la que trae
  IGI, DTA o PRV), a la cuenta que sea (1.2.1: hasta abril 2026 el IVA iba a 118.02.02 en base de flujo). Aviso diario al responsable en contabilidad (Ajustes; vacío, al del expediente): «Sin factura de
  impuestos» a los días de cierre del pago, o «No cuadra con contabilidad» con las diferencias. Se cierra solo al
  cuadrar. No crea ni cambia asientos.
- **Facturas sin pedimento** (Reportes): facturas de venta publicadas con complemento de comercio exterior,
  o a un cliente marcado «Venta con pedimento virtual» (ficha del contacto, Ventas y compras), que no
  tienen pedimento ligado. Es el cruce que pidió la auditoría del Edomex.
- **Arancel por fracción** (Reportes): valor en aduana e IGI por fracción y año.

Desde una compra, una recepción o entrega, una venta o una factura, el botón **Pedimentos** abre los
expedientes ligados. También crea uno nuevo con el documento ya ligado.

## Permisos

Privilegio **Pedimentos**:

- **Usuario** (Logística, Contabilidad, CxC): captura expedientes y garantías.
- **Administrador**: configura catálogos y plazos, reabre y borra.

## Fuera de esta versión

- Leer el PDF del pedimento desde el correo «PEDIMENTO PAGADO» (la memoria ya extrae su texto).
- Señales a Supabase.
- Anexo 24/30: Quimibond no tiene IMMEX propio.
