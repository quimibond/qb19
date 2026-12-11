# quimibond_nomina — CFDI de nómina y centinela de reglas

Quimibond migra su nómina de NOI/CONTPAQi a Odoo 19 (Odoo.sh). **Fecha de
corte: 1 de enero de 2027**, elegida para que el arrastre de provisiones sea
cero (validar una sola semana hoy cargaría 724,629 pesos de provisión de golpe
contra una nómina de 284,892).

El cálculo ya cuadra contra el despacho: 87 de 87 en la semana 38 y 89 de 89 en
la semana 39 (59 centavos de diferencia en toda la nómina). La póliza contable
está probada de punta a punta en staging. Lo que falta para timbrar son tres
defectos de `l10n_mx_hr_payroll_account_edi`; este módulo resuelve los tres.

> **Regla que no se rompe nunca:** no validar, no contabilizar y no timbrar
> nada en producción. El PAC apunta a producción y validar es el paso previo a
> timbrar un CFDI real ante el SAT. Las corridas piloto están marcadas
> `PILOTO, NO VALIDAR NI TIMBRAR`. En staging sí se puede: está neutralizada y
> la llave privada es una dummy.

## Qué trae

### 1. Registro patronal por contrato

Odoo guarda **uno solo**, en `res.company.l10n_mx_imss_id` (verificado: el
campo existe únicamente en `res.company` y `res.config.settings`). Quimibond
tiene dos, confirmados contra los CFDI que hoy timbra el despacho:
`C-675994510-1` (Toluca, 1,916 timbres) y `Y6087828106` (México, 154).

El módulo agrega `l10n_mx_employer_registration` a `hr.version` (y su reflejo
en `hr.employee`, que es donde Odoo 19 edita el contrato) y lo inyecta en
`nomina12:Emisor/@RegistroPatronal`. Vacío = el de la compañía.

### 2. SalarioDiarioIntegrado y SalarioBaseCotApor

El módulo de Odoo los alimenta al revés: manda `l10n_mx_daily_salary`, el
salario diario simple, al atributo del integrado. Aquí salen del recibo ya
calculado:

| Atributo | Línea del recibo | Qué es |
|---|---|---|
| `nomina12:Receptor/@SalarioDiarioIntegrado` | `INT_DAY_WAGE_BASE` | SDI declarado en la ficha |
| `nomina12:Receptor/@SalarioBaseCotApor` | `INT_DAY_WAGE` | el mismo, topado a 25 UMA |

**Las líneas se buscan POR CÓDIGO, nunca con `env.ref()`.** Es deliberado: el
módulo resuelve las reglas por XML id, y cuando la regla de fábrica está
archivada y en su lugar corre una copia activa con el mismo código (la
situación de esta base) el `env.ref()` devuelve la archivada, no produce
línea, y el CFDI sale con `0.00` sin error, sin advertencia y sin nada en el
log. Si el recibo no trae la línea, se cae al salario diario simple (lo que
hacía el módulo) y se escribe un aviso en el log.

Cómo está hecho: `hr.payslip._l10n_mx_edi_add_payslip_cfdi_values` llama al
original y corrige por dos vías. Primero **sobrescribe las llaves del
diccionario** que arma el módulo (`salario_diario_integrado`,
`salario_base_cot_apor`, `registro_patronal`, `clave_ent_fed`,
`num_empleado`, estén en `nomina_receptor`, `nomina_emisor` o donde estén;
nunca inventa llaves), así al inspeccionar `cfdi_values` en staging se ve lo
corregido. Segundo, agrega `cfdi_values['qb_nomina']` (valores planos, porque
`_clean_cfdi_values` destruye los recordsets) y la plantilla
`cfdiv40_nomina_quimibond`, que hereda
`l10n_mx_hr_payroll_account_edi.cfdiv40_nomina`, sobrescribe los atributos
con eso: es la red de seguridad si el módulo cambia el nombre de una llave.
**Revisar esa herencia en cada actualización del módulo de Odoo.**

### 3. ClaveEntFed y NumEmpleado del Receptor

El módulo los deja vacíos y los dos son obligatorios en el Anexo 20
(`ClaveEntFed` además lo exige el PAC cuando hay ISR retenido).

| Atributo | De dónde sale |
|---|---|
| `ClaveEntFed` | estado de la **dirección laboral** del empleado → de la ubicación de trabajo → de la compañía → parámetro `quimibond_nomina.clave_ent_fed`. Los códigos de estado de México en Odoo son los del SAT (`MEX`, `CMX`). La compañía está en `MEX`, que es lo que manda NOI |
| `NumEmpleado` | *Referencia de empleado* (`registration_number`): el número de trabajador de NOI con el prefijo de su nómina, `S-1` semanal, `Q-14` quincenal Toluca, `C-26` CDMX (NOI repite números entre nóminas y en Odoo la referencia es única por compañía; capturada en producción el 22-sep-2026 para los 153 activos). El atributo es **requerido** en Nómina 1.2 (1 a 15 caracteres, todo menos `\|`): **sin referencia el módulo detiene el CFDI con un error** ("El empleado X no tiene Referencia de empleado…") en vez de emitir uno que el PAC rechaza. Nunca se inventa: antes se rellenaba con la credencial o el id de Odoo (la credencial de Ricardo es `041460744711` y NOI manda `32`; el id de Genaro es 325 y NOI manda 1) |

### 4. Centinela de reglas

`SUBSIDY` (id 42) e `INT_DAY_WAGE` (id 95) de «Paga regular» **no son copias
propias**: son registros del módulo de Odoo con el código de Quimibond escrito
encima (creados con la instalación del módulo, editados el 16-sep-2026). Las
demás reglas «(Quimibond)» sí son registros nuevos y están a salvo.

**Ya pasó una vez:** el 16-sep-2026 quince reglas volvieron solas al código de
fábrica a media corrida de la quincena 18. El daño no es que truene, es que no
truena: la nómina sigue calculando con la lógica de Odoo y nadie se entera.

El centinela (Nómina → Configuración → Centinela de reglas) guarda un SHA-256
de la condición y la fórmula de cada regla vigilada, la revisa a diario (cron
de las 7:00 CDMX) y manda correo a los responsables de nómina (grupo
*Nómina / Administrador*; más direcciones en el parámetro
`quimibond_nomina.sentinel_email`). **No revierte solo, a propósito**: esas
reglas se editan deliberadamente y revertir por detrás sería peor que el
problema. Cuando el cambio es querido, «Aceptar huella actual». Al instalar se
siembra con las dos reglas y toma como línea base lo que esté vivo: el estado
ya verificado contra el despacho. Se pueden agregar más reglas a mano.

### 5. El nodo `nomina12:HorasExtra`

El módulo de Odoo **nunca lo emite**: escribe cada `nomina12:Percepcion` como
elemento vacío, incluidas las de `TipoPercepcion="019"`. El Anexo 20 obliga a
que toda percepción 019 lleve al menos un `HorasExtra`; sin él el PAC rechaza
el CFDI, y en una semana normal 39 de 86 recibos traen horas extra. Hay ticket
abierto con Odoo; este parche funciona solo y **se apaga solo** si Odoo lo
corrige de origen (ver abajo).

Así lo timbra NOI hoy (empleado 325, semana 39):

```xml
<nomina12:Percepcion Clave="P003" Concepto="HORAS EXTRAS DOBLES"
                     ImporteExento="373.28" ImporteGravado="373.28" TipoPercepcion="019">
  <nomina12:HorasExtra Dias="3" TipoHoras="01" HorasExtra="9" ImportePagado="746.55"/>
</nomina12:Percepcion>
```

| Atributo | De dónde sale |
|---|---|
| `TipoHoras` | entrada `HE_DOBLE` (id 16) → `01`; `HE_TRIPLE` (id 17) → `02`. Las horas sencillas (`H_SENCILLA`) **no llevan nodo**: van al concepto 038 |
| `HorasExtra` | `amount` de esas entradas (son horas) |
| `ImportePagado` | líneas `HE_EXEMPT` (id 463) + `HE_TAX` (id 464) del recibo, por código. Con dobles y triples en el mismo recibo se reparte en proporción a horas × factor (2 y 3) y la suma queda exacta |
| `Dias` | entrada `HE_DIAS` (días con tiempo extra, captura de RH); si falta, se estima (abajo) |

**`Dias` es un dato capturado, no una fórmula.** Es el número real de
días en que se generó el tiempo extra, y NOI lo captura: 3 horas en un solo
día son `Dias=1` (Ricardo Salgado, quincena 18 de CDMX:
`Dias="1" HorasExtra="3"`); las mismas 3 horas en tres días son `Dias=3`
(semanal de Toluca). No se deduce de las horas. La primera versión del módulo
traía una regla sacada de medir 142 nodos de NOI (3 por semana del periodo, 1
si fueron una o dos horas): describía el caso más común y lo generalizó de
más; la quincena de CDMX la desmintió.

Hoy sale así:

1. **Entrada `HE_DIAS` ("Días con tiempo extra")**, cantidad, en la
   estructura `MX_REGULAR`. Si el recibo la trae con cantidad > 0, **ese
   valor es `Dias`**, sin tocarlo. Es el dato que RH captura junto con las
   horas (`HE_DOBLE`, `HE_TRIPLE`). Aplica a **todos** los nodos del recibo,
   dobles y triples: son los días en que hubo tiempo extra, no los días de
   cada tipo.
2. **Sin `HE_DIAS`, `Dias` se estima** con `max(1, min(3 × semanas,
   ceil(horas)))`: 3 horas dan 3, 9 dan 3, 18 en quincena dan 6, 1 da 1.
   Nunca emite un valor imposible (más días que horas, cero, más de 3 por
   semana), pero **es una estimación**: en el caso de Ricardo saldría 3 y NOI
   timbra 1. Queda un `info` en el log cada vez que se estima. El dato bueno
   es la captura de RH.

**Primero se fusionan las dos percepciones 019.** Odoo genera una percepción
por regla, así que las horas extra salen partidas: `P19_2` exenta
(`HE_EXEMPT`) y `P19` gravada (`HE_TAX`). El SAT exige que *toda* percepción
019 lleve un hijo `HorasExtra`, y con la lista partida sólo hay dos salidas,
ambas malas: colgar el nodo a las dos declara el doble de horas; colgarlo a
una deja a la otra sin hijo y el PAC rechaza. NOI emite una sola con los dos
importes dentro, y eso es lo que el SAT ya acepta.
`_qb_fusionar_percepciones_019` suma `importe_gravado` e `importe_exento`,
conserva clave y concepto de la gravada, no toca las demás percepciones y es
idempotente (si Odoo deja de partirlas, no hace nada). `ImportePagado` del
nodo = gravado + exento de la percepción fusionada (Genaro, semana 38:
581.77 + 581.77 = 1163.54); si no se puede leer, se cae a las líneas
`HE_EXEMPT` + `HE_TAX`.

**Cómo está hecho.** `hr.payslip._qb_add_horas_extra` anota los nodos en
`cfdi_values['qb_horas_extra_por_indice']` (índice de la percepción 019 dentro
de `percepcion_list` → lista de nodos) y la vista
`quimibond_nomina.cfdiv40_nomina_horas_extra` los imprime dentro de cada
`nomina12:Percepcion` leyendo `<variable>_index` del `t-foreach`. Esa vista
**se configura sola** (`qb_nomina_ensure_horas_extra_view`, llamada por
`<function>` en `data/cfdi_horas_extra.xml` en cada instalación/actualización):
lee la plantilla real de Odoo, saca el nombre de la variable del `t-foreach`
sobre `percepcion_list` y escribe el arch. Si la plantilla ya trae
`HorasExtra` (Odoo corrigió el defecto) o no tiene la forma esperada, la vista
queda apagada y se avisa en el log: sale un CFDI sin nodo, nunca uno con dos ni
una instalación rota por un xpath que no resuelve.

**Falla en silencio hacia el lado seguro.** Horas capturadas sin percepción
019, percepción 019 sin horas, o sin líneas `HE_EXEMPT`/`HE_TAX`: aviso en el
log y el CFDI sale como estaba. Más vale un CFDI sin nodo (el PAC lo rechaza y
se ve) que uno con un nodo inventado. Desinstalar el módulo basta para
quitarlo: no toca reglas, entradas, conceptos ni registros de fábrica.

### 6. Conceptos en español

Los conceptos del CFDI son lo que el trabajador lee en su recibo y NOI los
manda en español. El módulo los toma del nombre del concepto
(`l10n.mx.concept.name`) en el idioma del contexto, y cuando el CFDI se arma
en `en_US` (shell de Odoo, cron) salen "Overtime", "Savings Fund". Los
registros ya están traducidos a `es_MX`; `_qb_conceptos_en_espanol` vuelve a
leer cada `concepto` de percepciones, deducciones y otros pagos desde su
registro (por `clave` = `payroll_code`) en `es_MX`. No hay diccionario en el
código: un concepto sin traducción se queda como estaba. Si algún concepto
sigue saliendo en inglés, es que a su registro le falta la traducción: se
corrige en Nómina → Configuración → Conceptos CFDI, en español.

**El módulo sólo LEE `l10n.mx.concept`; no escribe ni traduce registros.**
`_qb_conceptos_en_espanol` hace un `search` por `payroll_code` y lee `name`
con `lang='es_MX'`; el resultado va al diccionario del CFDI de ese recibo y
nada más. `l10n.mx.concept` lo usa todo el CFDI mexicano y no se toca.

### 7. Horas sencillas: el divisor de días (regla `H_SENC`, id 465)

La regla `H_SENC` calculaba el valor de la hora con
`payslip.l10n_mx_daily_salary / 8`, o sea sueldo ÷ 15 en la quincenal. NOI
divide entre 15.2083 (= 365/24), que es el mismo divisor que ya usan
`DIAS_IMSS`, `HE_EXEMPT` y `HE_TAX` (`payslip.l10n_mx_days_of_year / 24.0`).
Cada hora sencilla salía 1.3887 % arriba de NOI; en la quincena 18 de Toluca
las 18 personas con diferencia de gravable mayor a 5 pesos eran exactamente
las 18 con horas sencillas, y la diferencia era, al centavo,
`horas_sencillas × (15.2083 / 15 − 1)`.

**Arreglo (2026-09-29, en la base, no en código):** la fórmula de `H_SENC`
toma ahora `dias_periodo`, `sd` y `vh` con las mismas líneas que `HE_TAX`;
no hay constante nueva. Verificado recalculando la corrida 122 (quincena 18
Toluca): Luis Oswaldo Hernández Castelar (273) pasa de 9,983.08 a 9,952.01 y
José Antonio Flores Vázquez (88) de 9,414.84 a 9,392.88 (NOI: 9,952.00 y
9,392.87). Quien sólo tiene horas extra dobles no se mueve. La regla quedó
vigilada por el centinela.

```python
if payslip.version_id.schedule_pay == 'bi-weekly':
    dias_periodo = payslip.l10n_mx_days_of_year / 24.0
elif payslip.version_id.schedule_pay == 'weekly':
    dias_periodo = 7.0
else:
    dias_periodo = payslip._rule_parameter('l10n_mx_schedule_table')[payslip.version_id.schedule_pay]
sd = payslip.version_id._get_contract_wage() / dias_periodo
vh = sd / 8
horas = sum(l.amount for l in payslip.input_line_ids if l.input_type_id.code == 'H_SENCILLA')
result = horas * vh
```

### 8. ISR sobre el acumulado del mes (`models/isr_mensual.py`)

**La regla real.** NOI no calcula el ISR de cada periodo por separado:
calcula el ISR del mes calendario completo sobre el gravable acumulado del
mes (con el subsidio al empleo mensual dentro del mismo cálculo) y en la
última nómina del mes retiene la diferencia contra lo ya retenido en los
periodos anteriores del mismo mes. Semanal: el ajuste cae en la última semana
del mes (septiembre 2026 → semana 40); quincenal: en la quincena par
(→ quincena 19). Odoo calculaba cada periodo con la tarifa del periodo: bien
el primero del mes (dentro de 4 centavos), mal el último.

**Evidencia** (reportes de NOI, quincenas 18 y 19 de Toluca, 50 personas):
`tarifa_mensual(grav18 + grav19) − subsidio_mes − ISR18` reproduce el ISR de
la quincena 19 con residuo máximo de 1 centavo en las 50; tres personas con
el mismo gravable mensual (14,356.54) pagan el mismo ISR mensual al centavo
(1,293.04). Cuando las quincenas son parejas el efecto es de centavos; cuando
no: Jessica Francisco (Q18 29,975 / Q19 9,758) NOI 834.11 vs Odoo 1,139.53.

**Cómo está hecho.** El módulo aporta `hr.payslip._qb_isr_mensual(gross)`,
que devuelve `None` cuando no toca ajustar y, si toca, el `isr` y el
`subsidio` del periodo. Las reglas `ISR` (id 514) y `SUBSIDY` (id 42) de
«Paga regular» lo llaman (ver las fórmulas abajo; se editan en la base y las
vigila el centinela):

| Decisión | Cómo quedó |
|---|---|
| Última nómina del mes | Una nómina es del mes de su **fecha de pago**, como en NOI (desde 1.8.0; antes era el mes de `date_to`). Semanal: la fecha de pago es el viernes del periodo (parámetro `quimibond_nomina.dia_pago_semanal`, 0 = lunes … 6 = domingo) y es la última cuando `fecha_pago + 7 días` cae en otro mes. Quincenal: `date_to` es el último día del mes. Mensual: siempre. Otra periodicidad: no se ajusta. Octubre 2026 paga 5 semanas (viernes 2 a 30): la 41 (28-sep a 4-oct) es la primera y la 45 (26-oct a 1-nov) la última |
| Acumulado | Recibos del mismo empleado, misma estructura, misma compañía, sin nota de crédito, con fecha de pago en el mismo mes y anterior, en estado **validado o pagado**. Gravable = líneas `GROSS`; retenido = líneas `ISR` + `ISR_ADJUSTMENT`; subsidio aplicado = líneas `SUBSIDY` |
| Un periodo previo en borrador | **No se ajusta**: el periodo se calcula como hoy y queda en el log. Ajustar contra un acumulado incompleto es peor. Lo mismo si el contrato empezó antes del mes y no hay ningún recibo previo |
| Corridas piloto (viven en borrador) | Parámetro `quimibond_nomina.isr_mensual_incluye_borrador = 1`: cuenta los borradores y, con dos recibos del mismo periodo, toma el más reciente (aviso en el log). Quitarlo antes de la nómina real |
| Tarifa mensual y subsidio | Parámetros de la localización, nada a mano: `l10n_mx_isr_tables['monthly']`, `l10n_mx_subsidy_salary_limit`, `l10n_mx_uma['monthly']` × `l10n_mx_uma_percentage_for_subsidy` (2026: 3,566.22 × 15.02 % = 535.65, límite 11,492.66). El subsidio del mes nunca excede el ISR del mes |
| Signo | `isr` y `subsidio` del periodo pueden salir negativos: ISR negativo = devolución (la «compensación de ISR» de NOI); subsidio negativo = se recupera el aplicado en un periodo anterior cuando el mes completo rebasa el límite |
| `ISR_ADJUSTMENT` (entrada manual, tipo 10) | Sigue igual y **se suma** al ISR del periodo; el ajuste automático no la sustituye. En periodos anteriores cuenta como retenido. No hace falta capturarla para cuadrar el mes |
| Salario mínimo | El bloque de la regla `ISR` que deja el ISR en cero (`result_qty = 0`) no cambia, y `SUBSIDY` respeta esa cantidad cero |

```
isr_del_periodo      = tarifa_mensual(gravable_mes) − Σ ISR ya retenido en el mes
subsidio_del_periodo = min(subsidio_mes, tarifa_mensual) − Σ subsidio ya aplicado
```

**Verificado** (simulación con las reglas de producción y los reportes de
NOI, 2026-09-29): con el defecto 1 corregido, la corrida 121 (quincena 19
Toluca) queda dentro de 2 pesos de NOI en 41 de 48 recibos; los 7 restantes
tienen el gravable distinto a NOI por datos (horas extra o percepciones no
capturadas: 499, 276, 275, 471, 99, 498, 270), no por el cálculo. Jessica
Francisco (244): 6,622.08 vs 6,623.82 (la diferencia es el crédito
INFONAVIT ya documentado); 345: 6,104.34 vs 6,104.38; 11: 11,908.72 vs
11,908.78; 464: 9,707.31 vs 9,707.35.

Fórmula de `ISR` (id 514) desde 19.0.1.7.0 — sólo cambia el bloque marcado:

```python
def find_rates(x, rates):
    for low, high, fix, rate in rates:
        if low <= x <= high:
            return low, high, fix, rate
periodicidad = payslip.version_id.schedule_pay or version.schedule_pay
if periodicidad == 'bi-weekly':
    dias_periodo = payslip.l10n_mx_days_of_year / 24.0
elif periodicidad == 'weekly':
    dias_periodo = 7.0
else:
    dias_periodo = payslip._rule_parameter('l10n_mx_schedule_table')[periodicidad]
gross = categories['GROSS']
result = 0
if gross:
    # Última nómina del mes: tarifa mensual sobre el acumulado menos lo ya retenido
    # (quimibond_nomina, models/isr_mensual.py). None = periodo normal.
    mes = payslip._qb_isr_mensual(gross)
    if mes is not None:
        result = -mes['isr']
    else:
        tablas = payslip._rule_parameter('l10n_mx_isr_tables')
        low, high, fix, rate = find_rates(gross / dias_periodo, tablas['daily'])
        result = -(((gross / dias_periodo - low) * rate + fix) * dias_periodo)
daily_min_wage = payslip._rule_parameter('l10n_mx_daily_min_wage')
if payslip.l10n_mx_daily_salary > daily_min_wage:
    min_wage = 0
else:
    min_wage = daily_min_wage * dias_periodo
if gross <= min_wage:
    result_qty = 0.0
```

Condición de `SUBSIDY` (id 42); el importe sigue siendo `result = subsidy_accumulated`:

```python
subsidy_accumulated = result_rules['SUBSIDY_CURRENT_MONTH']['total'] + result_rules['SUBSIDY_NEXT_MONTH']['total']
# Última nómina del mes: subsidio mensual menos el ya aplicado (quimibond_nomina).
mes = payslip._qb_isr_mensual(categories['GROSS'])
if mes is not None:
    subsidy_accumulated = mes['subsidio'] if result_rules['ISR']['quantity'] else 0.0
result = bool(subsidy_accumulated)
```

### 9. Fecha de pago, FONACOT y tope del subsidio (1.8.0, semana 41)

El paralelo de la semana 41 (28-sep a 4-oct, pagada el 2-oct) contra los 89
XML de NOI dejó tres cosas claras:

**NOI asigna cada nómina al mes de su fecha de pago.** Octubre 2026 paga cinco
semanas (viernes 2, 9, 16, 23 y 30) y la del 26-oct al 1-nov es de octubre;
septiembre pagó cuatro. El módulo usaba el mes de `date_to`, que en
septiembre coincide y en octubre no (habría cerrado el mes en la semana 44).
Desde 1.8.0 `hr.payslip._qb_nomina_fecha_pago()` da la fecha de pago (semanal:
el día de pago dentro del periodo, viernes por default; quincenal y mensual:
`date_to`) y el ajuste mensual, el acumulado y `_qb_nomina_periodos_del_mes()`
(cuántas nóminas paga el mes: 4 o 5 semanales, 2 quincenales) van por ella.

**FONACOT se reparte entre las nóminas que paga el mes.** La ficha del crédito
guarda la retención mensual; la regla la dividía siempre entre 4 (o 2) y NOI
la divide entre las nóminas del mes: en octubre 2026, entre 5 (Sarmiento de la
Cruz: 2,682.65 / 5 = 536.53 en NOI, 670.67 en Odoo). Fórmula de `FONACOT`
(id 527) desde 1.8.0:

```python
creditos = payslip.version_id.l10n_mx_fonacot.filtered(lambda f: f.status == 'in_progress')
# Nóminas que paga el mes de la fecha de pago (quimibond_nomina): 4 o 5 semanales, 2 quincenales.
periodos = payslip._qb_nomina_periodos_del_mes() or (4 if payslip.version_id.schedule_pay == 'weekly' else 2)
importe = 0
for c in creditos:
    importe += c.monthly_import + c.extra_fixed_monthly_contribution
result = -(importe / periodos) if importe else 0
```

**El subsidio no se entrega en efectivo.** En una semana parcial el ISR del
periodo puede ser menor que el subsidio semanal (123.34); Odoo pagaba la
diferencia en el neto (Cabrera Arriaga, 2.9 días: +70.14) y NOI lo topa al
ISR. La condición de `SUBSIDY` (id 42) topa el subsidio del periodo al ISR
del periodo; en la última nómina del mes el tope ya lo pone
`_qb_isr_mensual` (al ISR del mes):

```python
subsidy_accumulated = result_rules['SUBSIDY_CURRENT_MONTH']['total'] + result_rules['SUBSIDY_NEXT_MONTH']['total']
# El subsidio es un crédito contra el ISR del periodo: nunca se entrega en efectivo (quimibond_nomina 1.8.0).
subsidy_accumulated = min(subsidy_accumulated, max(-result_rules['ISR']['total'], 0.0))
# Última nómina del mes: subsidio mensual menos el ya aplicado (quimibond_nomina 19.0.1.7.0).
mes = payslip._qb_isr_mensual(categories['GROSS'])
if mes is not None:
    subsidy_accumulated = mes['subsidio'] if result_rules['ISR']['quantity'] else 0.0
result = bool(subsidy_accumulated)
```

Las tres reglas (`ISR`, `SUBSIDY`, `FONACOT`) se editan en la base y las
vigila el centinela.

### 10. Movimientos afiliatorios IMSS: SUA e IDSE (1.9.0)

Lo que NOI hace con «Enlace SUA» y «Avisos al IMSS (IDSE)»: cada dos meses
(y en cada alta y baja) RH genera un archivo que se importa en el **SUA**
(el programa del IMSS que calcula las cuotas obrero-patronales) y otro que se
sube firmado al **IDSE** para que el IMSS registre el movimiento, en vez de
capturarlos uno por uno. Desde 1.9.0 salen de Odoo, menú **Nómina → IMSS**:

| Paso | Dónde | Qué hace |
|---|---|---|
| 1. Detectar | IMSS → Detectar movimientos | Lee los contratos del periodo: **altas/reingresos (08)** por fecha de inicio del contrato, **bajas (02)** por fecha de salida del empleado (la causa IMSS sale del motivo de salida: Abandono de empleo → 3, Término de contrato → 1, Renunció → 2, Despedido → 8, Retirado → 9; lo que no reconoce queda con aviso para que RH escoja) y **modificaciones (07)** cuando una versión del contrato cambia la propiedad `sdi_imss` respecto a la anterior. No repite lo que ya existe (trabajador + tipo + fecha). |
| 2. Bimestre | IMSS → SDI del bimestre | La modificación por **salario variable** (LSS art. 30-II): `SDI = min(SD × factor + variables del bimestre / días cotizados, 25 UMA)`. SD = sueldo del contrato / 7, 15 o 30. Factor = `1 + (16 días de aguinaldo + vacaciones LFT × 25 %) / 365` a cuatro decimales, por año de servicio en la fecha de aplicación (es la tabla del Excel de RH: 1.0521, 1.0534, 1.0548…). Variables = líneas de los recibos del bimestre con código en `quimibond_nomina.sdi_variables_codigos` (default `COMMISSIONS,BONUS,LOGRO_OBJ,PDOM_EXEMPT,PDOM_TAX,TAX_TRANSPORT,NO_TAX_TRANSPORT`; horas extra y premios dentro de los topes legales no integran). Días = línea `DIAS_IMSS` de esos recibos (o los días del bimestre en contrato). Se revisa en pantalla y al aplicar se escribe `sdi_imss` en el contrato y se crea el 07 con fecha del primer día del bimestre siguiente, solo para quien cambia ≥ 0.01. |
| 3. Lote | IMSS → Lotes | Un lote **por registro patronal** (`C6759945101` Toluca, `Y6087828106` México, sin guiones) con su **guía IDSE** (5 dígitos, `00000` por default como NOI, se recuerda en `quimibond_nomina.idse_guia.<registro>`). «Traer los pendientes» y «Generar archivos» produce `MOVT_<registro>_<fecha>.txt` (SUA) e `IDSE_altas/modificaciones/bajas_….dat`, marca los movimientos como exportados y deja el resumen en el chatter. Lo generado no se edita ni se borra; «Regresar a borrador» lo libera para corregir y rehacer. |

**Formato SUA (`MOVT.TXT`, 49 posiciones), verificado al carácter contra los
archivos de NOI del 4.º bimestre 2026** (`MOVS MOD 4TO BIM 2026 QTOL 01-SEP-2026.txt`,
correo de RH 2026-10-12): registro patronal (11) + NSS (11) + tipo (2) +
fecha `DDMMAAAA` (8) + folio de incapacidad en blanco (8) + días `00` (2) +
**1.14.6 (2026-10-22):** hasta 1.14.5 el módulo leía `sdi_imss` en 0 en todos los contratos: en Odoo 19 `payroll_properties` es un objeto `Property` (se lee como diccionario) y la lectura solo entendía diccionario o lista. «Detectar» no veía las modificaciones (07) y «SDI del bimestre» no podía aplicar. En producción no había movimientos IMSS registrados, así que no hubo datos que corregir.

SDI con cinco enteros y dos decimales sin punto (7). Ejemplo de NOI:
`C6759945101160076080250701092026        000088943` = modificación del
1-sep-2026 a 889.43. CRLF, latin-1, mayúsculas.

**Formato IDSE (168 posiciones, estructura DISPMAG), verificado al carácter
contra los `.DAT` de NOI del 4.º bimestre 2026** (`IDSE0005 01-09-2026 SEMANAL.DAT`
e `IDSE0003 01-09-2026 Q TOLUCA.DAT`, correo de RH 2026-10-14, 115
modificaciones aceptadas por el IMSS): registro patronal (11), NSS (11),
apellido paterno (27), apellido materno (27), nombres (27), SBC con cuatro
enteros y dos decimales (6), 6 en blanco, tipo de trabajador (1), tipo de
salario (1), semana o jornada reducida (1), fecha `DDMMAAAA` (8), UMF (3, solo
en altas; en modificaciones y bajas en blanco), 2 en blanco, tipo de
movimiento (2), guía (5), clave del trabajador (10: el número de nómina
alineado a la derecha, `S-4` → `         4`), 1 en blanco (en las bajas, la
causa), CURP (18) e identificador `9`. En las bajas SBC y tipos van en blanco.
La Ñ va como `#`, sin acentos. Cada archivo **cierra con un renglón de
totales**: 13 asteriscos, el número de movimientos en las posiciones 57-62, la
guía en 134-138 y `9` en 168. CRLF también en el último renglón.

**Guía IDSE: `00000`**, la que manda NOI y el IMSS acepta (acuse del lote
442625196, 2-sep-2026). Lo que RH encontró en el SUA (1601 Toluca, 3916
México) es la subdelegación, no la guía. Es el valor por default del lote.

**Datos nuevos en el contrato** (ficha del empleado, grupo IMSS, y plantilla de
contrato): **UMF** (clínica, 3 dígitos; la pide el IDSE en las altas), tipo de
trabajador (permanente por default), tipo de salario (mixto por default, como
están en NOI) y semana/jornada reducida. En el empleado, **apellido paterno,
materno y nombres**: si están vacíos se deducen del nombre completo con la
CURP (primera letra y primera vocal interna del paterno, inicial del materno,
inicial del nombre, saltando MARIA/JOSE); sin CURP, las dos últimas palabras
son los apellidos. Para apellidos compuestos (DE LA ROSA) la CURP resuelve;
si no, se capturan a mano.

Lo que no hace todavía: el archivo de **alta de trabajadores del SUA**
(`ASEG.TXT`, 164 posiciones: hace falta el layout de la versión del SUA que
usa RH) y las **incapacidades** (`INCAP.TXT`). Las altas se capturan en el
SUA a mano mientras tanto; en el IDSE sí salen.

Parámetros (todos opcionales): `quimibond_nomina.sdi_dias_aguinaldo` (16),
`quimibond_nomina.sdi_prima_vacacional` (0.25), `quimibond_nomina.sdi_variables_codigos`,
`quimibond_nomina.uma_diaria` (respaldo si no está el parámetro de nómina
`l10n_mx_uma`), `quimibond_nomina.idse_guia.<registro patronal>`.

### 11. Referencia del empleado siempre visible (1.11.0)

La **Referencia** (`hr.employee.registration_number`: letra de la nómina, guion
y número de empleado de NOI; `S-250` semanal, `Q-127` quincenal, `C-26`
Ciruelos) es el `NumEmpleado` del CFDI y de ella sale el número del checador
(`S-250` → 1250). `hr_payroll` la muestra en la pestaña **Nómina**, junto a
«Categoría del pago», solo en modo desarrollador; RH no la veía y las altas de
octubre de 2026 quedaron sin ella. La vista `payroll_hr_employee_view_form_referencia`
la deja visible para los usuarios de RH, con un ejemplo de formato. No es el
«Número de identificación» de la pestaña Personal.

### 12. Infonavit: el primer bimestre, como NOI (1.12.0)

La regla `INFONAVIT` reparte la **cuota bimestral** de la ficha del crédito
(cuota mensual × 2 + 15 de seguro de vivienda) entre los pagos del bimestre
(9 semanas fijas hasta 1.16.2; 8 o 9 desde 1.17.0, sección 16) o 4 quincenas.
Eso cuadra en un bimestre completo, pero no cuando el crédito empieza a la
mitad (alta, reingreso o aviso nuevo). NOI cobra solo los días desde el inicio
del descuento, con la fórmula de cuota fija del Infonavit (cuota mensual × 2 ÷
días del bimestre × días + seguro), y reparte ese monto en partes iguales
entre los periodos del bimestre desde el inicio. Caso real: Reyes Sánchez,
aviso del 22-sep-2026 por 2,668.35 → 3,514.48 entre las quincenas 19, 20 y 21
= **1,171.49** (Odoo retenía 1,337.93).

- Campo nuevo **«Inicio del descuento»** (`l10n.mx.hr.infonavit.qb_fecha_inicio`),
  en la ficha del crédito y en la lista de créditos del empleado: la fecha del
  aviso de retención. Vacío = bimestre completo, como antes. Si el contrato
  empezó después, cuenta el contrato.
- `payslip._qb_infonavit_retencion()` (`models/infonavit.py`) hace el cálculo;
  pruebas en `tests/test_infonavit.py`. Los bimestres son los del Infonavit y
  la nómina es del bimestre de su fecha de pago.
- **Después de desplegar**, la regla `INFONAVIT` de «Paga regular» se cambia en
  la base para llamar al método (el centinela avisará del cambio; aceptarlo):

  ```python
  # Retencion de Infonavit: cuota bimestral de la ficha entre 9 semanas o 4
  # quincenas; el primer bimestre de un credito que empieza a la mitad, solo
  # por los dias desde «Inicio del descuento» (quimibond_nomina 1.12.0,
  # models/infonavit.py).
  # Mas la entrada AJ_INFONAVIT («Ajuste de Infonavit», importe): el ajuste que NOI
  # hace en la ultima nomina del bimestre para cuadrar con la liquidacion del SUA
  # (positivo = retener mas).
  ajuste = sum(l.amount for l in payslip.input_line_ids if l.input_type_id.code == 'AJ_INFONAVIT')
  result = -(payslip._qb_infonavit_retencion() + ajuste)
  ```

  Aplicada en producción el 2026-10-21 junto con el tipo de entrada
  «Ajuste de Infonavit (importe)» (`AJ_INFONAVIT`, «Paga regular»). NOI cierra
  cada bimestre contra la liquidación del SUA y retiene la diferencia en la
  última nómina (Reyes Sánchez, Q21 2026: liquidación 3,581.19 − 2,342.98 ya
  retenidos = 1,238.21; Odoo da 1,171.49, así que el ajuste es 66.72). La regla
  quedó bajo el centinela.
- Regla `PRESTAMO` (2026-10-21): si el recibo trae la entrada «Préstamo personal
  (importe)», manda esa **aunque sea 0**; así se omite el descuento de un periodo
  sin tocar la ficha (Miguel Medina, Q21 2026). Antes una entrada en 0 caía a la
  propiedad del contrato.

- Un cambio de cuota a partir del siguiente bimestre (aviso de modificación)
  sigue siendo a mano: se cambia la cuota de la ficha después de calcular la
  última nómina del bimestre anterior.
- Matías Salinas (aviso desconocido, alta del 23-sep-2026): NOI reparte su
  primer bimestre en 5 semanas (40 a 44, 467.83) porque entró a la nómina en la
  semana 40; con el inicio en la fecha del contrato Odoo daría 6 semanas
  (389.86). Su ficha queda sin fecha hasta aclarar su NSS.

### 13. Lista de incidencias semanal desde el checador (1.13.0)

Nómina → Incidencias → Listas semanales. Es la F-P-A01-49 de RH armada en Odoo:
una lista por semana (lunes a domingo) con un renglón por persona con contrato
semanal. «Generar desde el checador» lee las checadas del reloj (`qb.checada`
de `qb_checador`, **no** las asistencias emparejadas, que a veces quedan
invertidas), el horario del contrato y las ausencias aprobadas. Reglas en
`models/incidencias_calculo.py` (funciones puras, probadas en
`tests/test_incidencias.py`), tomadas de la lista de RH y de las respuestas de
Miguel y Lorena del 20 y 21 de octubre de 2026:

- **Turno**: checadas separadas por menos de 8 horas; cuenta la primera y la
  última. Una checada sola acepta su salida hasta 16 horas después (el turno
  de 12 de noche sin checar a la comida; antes de 1.14.0 se partía en dos), la
  misma regla que `qb_checador` 1.7.0 usa para las asistencias. Es del día de su entrada de referencia, la más cercana entre las de
  la planta (parámetro `quimibond_nomina.incidencias_entradas`, default
  `07:00,19:00`): el turno de 19:00 a 07:00 es del día en que entra.
- **Base = horario** (lunes a jueves 10, viernes 8). Lo de más es tiempo extra.
- **Falta**: día con horario, dentro del contrato, sin turno y sin ausencia.
  Quita el día más 2 horas de lunes a jueves (12; el viernes 8). Va al recibo
  como `FALTAS` = horas / 8 (como NOI); `DESC_FALTAS` le suma el séptimo día.
- **Ausencias de Odoo**: incapacidad «I», vacaciones «V», permiso con goce «P»,
  sin goce (horas quitadas). Se ven en la lista pero **no van al recibo como
  incidencia**: el recibo ya las descuenta por la entrada de trabajo
  (`IMSS_DISABLE`, `DIS_ABSENCE`). Por eso «Pasar a recibos» no escribe ni
  borra `INCAP`; una incapacidad que no esté en Ausencias se sigue capturando
  a mano en el recibo.
- **Retardo** desde el minuto 1 después de la entrada de referencia. **Salidas
  antes**: se anotan, no se descuentan (se reponen).
- **Tiempo extra según checador**: lo que el turno pasa de las horas del día
  (sábado y domingo, todo el turno), desde la entrada de referencia. Odoo
  propone las horas completas en «HE autorizadas»; el supervisor las corrige
  (nadie trabaja extra sin solicitud) y volver a generar no pisa lo que
  capturó. Las primeras 9 de la semana son dobles y el resto sencillas;
  «Sencillas a mano» suma bono rama y pendientes.
- **Prima dominical**: horas redondeadas del turno que toca el domingo (el que
  entra el sábado en la noche y el que entra el domingo).
- **Sin ninguna checada** en la semana: «?» y no se marcan faltas (aún no
  registra su huella). Días posteriores a hoy: se proyectan con el horario.

**Por turno (1.20.0).** Todo el personal semanal tiene el mismo horario en el
contrato (lunes a jueves 10, viernes 8), pero la planta trabaja 6 turnos (archivo
«TURNOS NOVIEMBRE 2026» de RH, 11-nov-2026; rotan cada 15 días salvo los de
turno fijo): 1 07–17 L–V, 2 08–18 L–V, 3 07–19 L–J, 4 19–07 L–J, 5 19–07 Ma–J y
domingo 07–19, 6 19–07 Sá–Lu. Medido contra el horario, el paralelo de la semana
47 dio 104 faltas contra 6 de RH (los de noche y fin de semana salían con falta
los días que no les tocan) y 543 horas extra dobles contra 385 (las 12 horas del
turno salían como 2 de extra diarias). Ahora:

- La ficha del empleado tiene **Turno (RH)** y **Turno fijo** (pestaña de
  nómina, junto a los datos del IMSS). Se llenan del archivo de turnos de RH.
- Cada semana, `inferir_turno` reconoce de las checadas cuál de los 6 turnos
  trabajó la persona (horas dentro de sus jornadas, menos lo que faltó de
  cubrir, menos la mitad de lo trabajado fuera). El de RH gana si queda a menos
  de 12 horas del mejor (2 hasta 1.20.0) (así se separan el 1 y el 2). Si el checador ve otro,
  se usa el del checador y queda en Observaciones («Turno 4 según checador;
  RH lo tiene en el 3»). Sin checadas, el de RH; sin nada, el horario como antes.
- Con el turno: **faltas** solo en sus días (los del horario que no son del
  turno se pagan; una falta en sábado o domingo del turno quita sus 12 horas);
  **retardos y salidas antes** contra su entrada y duración; **tiempo extra**
  lo que pasa de las horas del turno ese día y todo lo trabajado en un día que
  no es del turno. La **base de pago no cambia** (48 horas) ni la prima dominical.
- El renglón muestra «Turno de la semana» (y «Turno según RH», oculto por
  defecto).

Supuesto por confirmar con RH: el viernes de los turnos 1 y 2 es de 8 horas
(07:00–15:00 y 08:00–16:00), como el horario de la planta.

**Ajustes de 1.21.0** (semana 47 en producción contra lo capturado por RH,
19-nov-2026: con 1.20.0 salían 25 días de falta contra 12, 195 horas dobles
contra 385 y 296 horas de prima dominical contra 180):

- **Turno 3** son cuatro días de 12 horas entre lunes y viernes: quien no vino
  un día y repuso otro (casi siempre el viernes) no tiene falta. Falta solo si
  trabajó menos de cuatro; el quinto día trabajado es todo extra.
- **Tiempo extra de los turnos 3 y 4**: lo que pasa de las horas del horario
  ese día (10 de lunes a jueves, 8 el viernes), como lo paga RH. Los turnos 5
  y 6 no llevan extra dentro de su turno.
- **Prima dominical**: 12 horas por semana como máximo (el turno 6 que entra
  sábado y domingo en la noche cobraba 24).
- **El turno de RH pesa más**: el del checador gana solo con más de 12 horas
  de diferencia (antes 2), así un día faltante no cambia el turno 3 por el 1.

Pendiente de confirmar con RH (correo del 19-nov-2026): la regla exacta del
tiempo extra de los turnos 3 y 4 y los días del turno 3.

**Comida (1.22.0).** Las checadas de salida y regreso de comer no cambian las
horas (la comida va dentro de la jornada). La lista ahora anota cuánto duró:
el hueco más largo entre las checadas de en medio del turno, con cuatro o más
checadas (repetidas en menos de 2 minutos cuentan una). «Comida (min)» suma la
semana y «Comidas largas» cuenta los días que pasaron del límite, con la nota
en Observaciones («Mi comida 85 min (13:00 a 14:25)»). El límite es el
parámetro `quimibond_nomina.incidencias_comida_max` en minutos (60 si no
está). **Solo se anota, no se descuenta** (Dirección, 19-nov-2026). Pendiente
que RH diga cuánto dura la comida permitida en cada turno.

«Marcar revisada» y «Pasar a recibos» (la corrida se crea sola si no hay, 1.36.0) escriben `FALTAS`,
`HE_DOBLE`, `H_SENCILLA`, `DOM` y `HE_DIAS` en los recibos en borrador o por
verificar de esa persona (borra antes las suyas de esos tipos) y los
recalculan. **Nunca valida ni timbra.** Mientras la nómina salga del Excel de
RH, sirve para comparar persona por persona.

**Premio de asistencia mensual (1.14.0).** No se paga desde aquí: vive en la
hoja mensual de eficiencias del SGI (F-P-A01-32/34, `sgi.staff.efficiency`,
columna «Asistencia», sobre el salario diario × 30). El botón **Asistencia
desde el checador** de esa hoja llama a
`qb.nomina.incidencias.qb_premio_asistencia_mes(mes)`: suma faltas y retardos
de las listas de las semanas que paga el mes (las de viernes dentro del mes,
como el ISR y el FONACOT) y aplica el Contrato Colectivo: 5.5 % sin faltas ni
retardos, 4.5 % con 2 retardos o 1 falta, 0 % con más de 2 retardos o más de
1 falta. **Un solo retardo** no lo aclaró RH: parámetro
`quimibond_nomina.premio_asistencia_un_retardo` (default 4.5; poner `5.5` si
Miguel confirma que con uno no baja). Quien tuvo una semana sin checadas se
queda sin calificar; si falta la lista de alguna semana, el botón avisa y no
toca nada.

### 14. Prima vacacional con el art. 174 del Reglamento (1.15.0)

NOI grava la prima vacacional con el procedimiento opcional del art. 174 RLISR
y no junto con el sueldo. Se vio en el paralelo de la semana 44: con el mismo
gravable (3,399.53) NOI retuvo a Lorena Santiago 163.87 con 123.34 de subsidio
y Odoo 313.25 sin subsidio. Con el art. 174 salen los siete recibos con prima
de las semanas 43 y 44 a 1–2 centavos (Levario 351.89, De la Cruz 1,417.84,
Ambrocio 99.77 con subsidio, Delgadillo, Nava, Aguilar y Lorena Santiago).
Cuando la prima no cambia de renglón de la tarifa los dos métodos dan lo mismo;
por eso la quincena 17 parecía calcularse «junto con el sueldo».

El cálculo (`payslip._qb_art174(gravable, prima_gravada)` en
`models/isr_mensual.py`):

1. Ordinario = gravable del periodo − prima gravada (`PVAC_TAX`).
2. Ingreso mensual ordinario = ordinario ÷ días del periodo × 30.4.
3. Prima mensual = prima gravada ÷ 365 × 30.4.
4. Tasa = (tarifa mensual de 2 + 3 − tarifa mensual de 2) ÷ 3.
5. ISR de la prima = prima gravada × tasa.

El ordinario sigue con la tarifa del periodo (o el ajuste mensual de la
sección 8, sobre el ordinario acumulado del mes) y el subsidio se decide sobre
el ordinario. Qué líneas van por el art. 174: parámetro
`quimibond_nomina.isr_art174_codigos` (default `PVAC_TAX`; el aguinaldo gravado
se agrega cuando exista su regla, antes de diciembre); `0` lo apaga (vacío no
se puede guardar en Odoo y regresa al default).

**Reglas que se cambian en la base después de desplegar 1.15.0** (sin ellas el
código nuevo no se usa, salvo el ajuste mensual, que ya descuenta la prima de
los recibos previos):

- `ISR` (id 514), en lugar de `gross` para la tarifa:

  ```python
  a174 = payslip._qb_art174(gross, payslip._qb_art174_monto(result_rules))
  ordinario = a174['ordinario']
  mes = payslip._qb_isr_mensual(ordinario)
  if mes is not None:
      result = -(mes['isr'] + a174['isr'])
  elif ordinario > 0:
      tablas = payslip._rule_parameter('l10n_mx_isr_tables')
      low, high, fix, rate = find_rates(ordinario / dias_periodo, tablas['daily'])
      result = -(((ordinario / dias_periodo - low) * rate + fix) * dias_periodo + a174['isr'])
  else:
      result = -a174['isr']
  ```

- `SUBSIDY_CURRENT_MONTH` (id 524), condición: el límite del subsidio se
  compara contra el ordinario
  (`gross = categories['GROSS'] - payslip._qb_art174_monto(result_rules)`).
- `SUBSIDY` (id 531): `payslip._qb_isr_mensual(...)` recibe el ordinario.
- `PVAC_TAX` (id 468): solo el comentario, que decía «NO con el art. 174».

Las cuatro están bajo el centinela: aceptar el cambio después de editarlas.

### 15. FONACOT e Infonavit: sin sueldo no se retiene y lo que faltó se recupera (1.16.0)

Dos cosas que NOI hace y Odoo no (respuestas de RH del 22-oct-2026 al
paralelo de la semana 44):

1. **Una semana sin sueldo no retiene.** Filiberta Florentino estuvo
   incapacitada toda la semana 42: NOI no le pagó ni le retuvo; Odoo le
   retenía la cuota normal de FONACOT (387.91) e Infonavit (239.86).
2. **Lo que no se retuvo se reparte entre las nóminas que quedan** del mes
   (FONACOT) o del bimestre (Infonavit): `(lo que se debe − lo ya retenido) ÷
   nóminas que quedan, contando esta`. Filiberta, semanas 43 y 44: FONACOT
   (1,939.56 − 387.91 − 0) ÷ 3 = 517.22 (NOI 517.21) e Infonavit (2,158.72 −
   5 × 239.84 − 0) ÷ 3 = 319.84. Jorge Matías Salinas (alta 23-sep-2026,
   crédito de 3,650.24 bimestrales): el bimestre septiembre–octubre se cobra
   por los días desde el alta (sección 12: 2,339.17) y el aviso
   llegó después de la semana 40, que no retuvo; desde la 41, 2,339.17 ÷ 5 =
   467.83.

Si las nóminas anteriores retuvieron lo suyo, se retiene la cuota de siempre.
No se recupera (cuota de siempre) si falta un recibo anterior del mes o del
bimestre o si alguno sigue en borrador; en las pilotas cuenta el parámetro
`quimibond_nomina.isr_mensual_incluye_borrador`. Cálculo en
`models/retenciones.py` (`_qb_fonacot_retencion`, `_qb_retencion_recuperada`)
y `models/infonavit.py` (`_qb_infonavit_retencion`).

**Reglas que se cambian en la base después de desplegar 1.16.0** (sin ellas
la recuperación de Infonavit ya funciona, pero FONACOT sigue con la fórmula de
1.8.0 y ninguna de las dos se salta las semanas sin sueldo):

- `FONACOT` (id 527), fórmula completa:

  ```python
  # Retencion de Fonacot: la retencion mensual de la cedula repartida entre las nominas que paga
  # el mes (4 o 5 semanales, 2 quincenales); sin sueldo no se retiene y lo que no se retuvo se
  # reparte entre las nominas que quedan del mes (quimibond_nomina 1.16.0, models/retenciones.py).
  result = -payslip._qb_fonacot_retencion(categories['GROSS'])
  ```

- `INFONAVIT` (id 526), última línea:
  `result = -(payslip._qb_infonavit_retencion(categories['GROSS']) + ajuste)`.

### 16. Infonavit: el divisor son los pagos del bimestre (1.17.0)

Hasta 1.16.2 la cuota bimestral completa se repartía entre **9 semanas fijas**
(o 4 quincenas). Septiembre–octubre de 2026 tiene 9 viernes y NOI usó 9 en las
semanas 37 a 41 (Filiberta Florentino: 2,158.72 ÷ 9 = 239.84), pero
noviembre–diciembre tiene **8** (6, 13, 20 y 27 de noviembre; 4, 11, 18 y 25
de diciembre) y NOI usa 8: en la semana 46 Odoo retenía 8/9 de lo de NOI en los
14 recibos con crédito y el lote quedaba +788.78 arriba del neto de NOI.

- **Divisor** = `payslip._qb_pagos_en_bimestre()` (`models/infonavit.py`):
  semanal, cuántas veces cae el día de pago (`quimibond_nomina.dia_pago_semanal`,
  viernes) entre el día 1 del primer mes del bimestre y el último del segundo;
  quincenal, 4 siempre. El bimestre es el de la **fecha de pago** del recibo
  (la semana 45, del 26-oct al 1-nov, se paga el 30-oct: es de
  septiembre–octubre). Nunca da 0.
- **Un solo conteo de días de pago** (`models/calendario.py`, funciones puras
  `_qb_pagos_en_ventana`, `_qb_bimestre_de`, `_qb_mes_de`): lo usan el divisor
  del Infonavit, los periodos que quedan del bimestre
  (`_qb_infonavit_periodos_desde`), las nóminas que paga el mes del FONACOT y
  el ISR (`_qb_nomina_periodos_del_mes`) y los periodos previos y restantes del
  FONACOT (`_qb_fonacot_periodos`). Los tres bucles que había daban lo mismo
  (comprobado día por día de 2024 a 2029 con los siete días de pago posibles).
- Divisores semanales con viernes: 9 en todos los bimestres de 2026 menos
  noviembre–diciembre (8); 9 en enero–febrero de 2027 (el 1-ene-2027 es
  viernes). Los seis bimestres de un año suman los viernes del año (52, 52, 53
  y 52 en 2025–2028). Pruebas en `tests/test_calendario.py` y
  `tests/test_infonavit.py`.
- **La regla `INFONAVIT` (id 526) no cambia**: sigue llamando
  `payslip._qb_infonavit_retencion(categories['GROSS'])`. Su comentario («entre
  9 semanas o 4 quincenas») quedó viejo; corregirlo es decisión de Jose y el
  centinela avisará si se edita.
- Efecto lateral corregido: con el 9 fijo, en un bimestre de 8 pagos el primer
  recibo «tenía» un recibo anterior que no existe, y la recuperación de 1.16.0
  (sección 15) nunca se disparaba en noviembre–diciembre.

### 17. Aguinaldo: los días de cada grupo de nómina (1.18.0)

La regla `BASIC` de la estructura «Aguinaldo» (id 104) paga el salario diario
por `l10n_mx_christmas_bonus`, un parámetro de la localización con un solo
valor por país: **15 días**. Quimibond paga **25** a la planta semanal
(sindicalizados, acuerdo con el sindicato; prima vacacional al 41 %) y **16** a
los quincenales de Toluca y CDMX (empleados, desde el incremento de agosto de
2025; prima al 25 %). Sustento: la tabla de factores de «MOD SALARIAL VARIABLES
5o BIMESTRE 2026» (MSTOL 25, MQTOL y MQMEX 16), el aguinaldo de NOI de
diciembre de 2025 (14 de los primeros 24 renglones de la semanal dan 25.000
días exactos; 19 de 20 de la quincenal de Toluca dan 16.000) y Lorena por
correo el 5-nov-2026. El ensayo del lote 133 (5-nov) dio a Gerónimo Bartolo
$7,756.95 (15 días) contra los $12,928.25 que le tocan.

- Campo **«Días de aguinaldo»** en el tipo de estructura
  (`hr.payroll.structure.type.qb_dias_aguinaldo`, Nómina → Configuración →
  Tipos de estructura). Al instalar o actualizar se siembra donde está en
  cero: 16 en «Mexico: Employee» (`l10n_mx_hr_payroll.l10n_mx_employee`, los
  quincenales) y 25 en los tipos semanales de México («Mexico: Employee
  semanal»). En cero, cuenta el parámetro de la localización.
- `payslip._qb_aguinaldo_base()` (`models/aguinaldo.py`) es la regla 104 con
  los días del grupo: salario diario × días × (días del año desde el 1-ene o
  el alta − días no pagados) ÷ días del año. Los días no pagados son los de
  la regla (`LEAVE90`, `LEAVE1000`, `LEAVE1100`, `LEAVE1200`) de los recibos
  regulares del año validados o pagados; con
  `quimibond_nomina.isr_mensual_incluye_borrador` también los borradores, un
  recibo por periodo (el más reciente), para comparar la piloto contra NOI.
- **Límite del paralelo de 2026:** la piloto solo tiene recibos desde la
  semana 42, así que las faltas e incapacidades de enero a septiembre no
  están en Odoo y el aguinaldo de 2026 en Odoo no las descuenta (Gerónimo
  Bartolo cobró 23.63 días en 2025 por sus faltas). Ese aguinaldo lo timbra
  NOI; el prorrateo completo cuadra con el de 2027, cuando todo el año viva en
  Odoo. Para el paralelo, comparar a quien no faltó en el año.
- La exención (30 UMA = 3,519.30 en 2026) y el ISR del art. 174 (regla 61) ya
  estaban bien y no cambian.
- **La prima vacacional también cambia por grupo** (41 % contra 25 %); no se
  tocó aquí. La semanal ya cuadra contra NOI; los quincenales quedan por
  revisar en su paralelo.

**Regla que se cambia en la base después de desplegar 1.18.0** (sin el cambio
el aguinaldo sigue a 15 días): `BASIC` de «Aguinaldo» (id 104), fórmula
completa:

```python
# Aguinaldo: salario diario por los dias del grupo de nomina (25 la planta semanal, 16 los
# quincenales; quimibond_nomina 1.18.0, models/aguinaldo.py), prorrateado por el ano trabajado.
result = payslip._qb_aguinaldo_base()
```

Aplicada en producción el 2026-11-06 (lote 133 recalculado: Gerónimo Bartolo
$12,928.25 = 517.13 × 25) y agregada al centinela ese mismo día.

### 18. ISR y subsidio de la semana, como NOI (1.19.0)

Comparando la semana 46 de 2026 recibo por recibo contra «NOMINA 46 SMTL»,
los 95 netos quedaban a 5 centavos o menos, pero solo 40 al centavo exacto.
IMSS, fondo de ahorro, cuota sindical, FONACOT, Infonavit, préstamos y
pensión daban iguales; todo salía del ISR:

- **La tarifa.** NOI calcula el ISR de la semana con la tarifa **mensual**
  sobre el gravable llevado a mes (÷ 7 × 30.4) y lo regresa a la semana
  (÷ 30.4 × 7). Odoo usaba la tarifa diaria × 7, cuyos límites no son los de
  la semanal (1,650.74 contra 1,650.68). Con el procedimiento de NOI salen 94
  de 95 recibos al centavo; el que no, es de prima vacacional (art. 174).
- **El subsidio.** NOI usa el mensual redondeado hacia arriba (535.65) ÷ 30.4
  × 7 con 4 decimales (123.3405) y redondea una sola vez el ISR neto. Odoo lo
  redondeaba a 2 decimales (123.34) por separado.
- **El neto contra sus líneas.** Odoo calculaba el neto con el ISR sin
  redondear: en 39 recibos la suma de las líneas no daba el neto (clave 1:
  5,224.14 contra 5,224.13). Al timbrar, un CFDI así lo puede rechazar el PAC.
- **El mes de la semana.** La semana es del mes de su fecha de pago completa
  (sección 9). El subsidio la partía por días entre los dos meses (6/7 y 1/7
  en la semana 45; 1/7 y 6/7 en la 49) con el acumulado del mes de
  `date_from`. Ahora el tope del mes descuenta lo ya aplicado en las semanas
  pagadas ese mes.

`payslip._qb_isr_semanal(ordinario)` y `payslip._qb_subsidio_semanal(ordinario)`
(`models/isr_mensual.py`, sección 5) devuelven el ISR y el subsidio de la
semana ya redondeados como NOI; la línea `ISR` lleva el subsidio más el ISR
neto, así que la suma de las líneas es el neto. Solo la nómina semanal; en
la quincenal devuelven `None` y las reglas siguen como estaban. La última
semana del mes sigue con el ajuste mensual (sección 8). Pruebas:
`tests/test_isr_semanal.py`.

**Reglas que se cambian en la base después de desplegar 1.19.0** (sin el
cambio el módulo no altera nada):

- `ISR` (id 514), el bloque del periodo normal:

  ```python
      mes = payslip._qb_isr_mensual(ordinario)
      # Semana normal: tarifa mensual / 30.4 x 7 y subsidio redondeado como NOI (quimibond_nomina 1.19.0).
      semanal = payslip._qb_isr_semanal(ordinario) if mes is None else None
      if mes is not None:
          result = -(mes['isr'] + a174['isr'])
      elif semanal is not None:
          result = -(semanal + a174['isr'])
      elif ordinario > 0:
  ```

- `SUBSIDY_CURRENT_MONTH` (id 524), al principio del cálculo del monto, antes
  de `if schedule_days >= 30:` (que pasa a `elif`):

  ```python
  # Semanal: la semana completa es del mes de su fecha de pago, 4 decimales y tope del mes (1.19.0).
  semanal = payslip._qb_subsidio_semanal(categories['GROSS'] - payslip._qb_art174_monto(result_rules))
  if semanal is not None:
      result = semanal
  elif schedule_days >= 30:
  ```

- `SUBSIDY_NEXT_MONTH` (id 91), condición, última línea:
  `result = is_within_subsidy_limit and is_cross_month_period and payslip.version_id.schedule_pay != 'weekly'`.

`ISR` y `SUBSIDY_CURRENT_MONTH` están bajo el centinela: aceptar el cambio
después de editarlas. `SUBSIDY_NEXT_MONTH` no lo está; conviene agregarla.

### 19. El neto es la suma de sus líneas y las horas extra se reparten como NOI (1.19.1)

El paralelo de la semana 44 (lote 127 en `main`, 6-nov-2026) con 1.19.0 dejó
45 de 93 netos al centavo y 86 de 93 ISR. Lo demás eran tres redondeos:

- **El neto.** La regla `NET` suma `categories` con los montos sin redondear.
  En la clave 9 cada línea cuadraba con NOI y el neto salía 1,901.15 contra
  1,901.16 (la suma de sus líneas). `payslip._qb_neto_lineas(result_rules)`
  suma lo mismo que `categories['BASIC'] + categories['ALW'] +
  categories['DED']`, pero con el total de cada regla redondeado como su
  línea; las cuotas IMSS del trabajador (`IMSS_EMPLOYEE`, una regla por ramo)
  se redondean juntas, como «Total IMSS (empleado)».
- **Las horas extra.** `HE_EXEMPT` y `HE_TAX` partían el pago en dos mitades
  sin redondear y cada línea perdía medio centavo (9 dobles a 61.1525:
  1,100.745 → 550.37 + 550.37). NOI redondea el pago (1,100.75) y el exento
  (550.37), y el gravado es la resta (550.38); el detalle final está en la
  sección 20. La prima dominical no lo
  necesita: su exento es 1 UMA exacta o la prima completa.
- **El gravable del ISR.** `_qb_isr_semanal_partes` redondea el ordinario a
  centavos antes de la tarifa (clave 5: 3,571.9575 → 3,571.96, ISR 344.17).

**Reglas que se cambian en la base después de desplegar 1.19.1:**

- `NET` (id 131): `result = payslip._qb_neto_lineas(result_rules)`.
- `HE_EXEMPT` (id 463) y `HE_TAX` (id 464): ver la sección 20 (el primer
  intento, exento redondeado y gravado como resto, dejaba 6 de 46 recibos 1
  centavo abajo).

Las tres, y `SUBSIDY_NEXT_MONTH` (91), van al centinela.

### 20. El factor semana-mes de NOI (1.19.2)

Tras 1.19.1, 3 de 93 ISR de la semana 44 quedaban 1 centavo abajo (claves 22,
90 y 242). NOI no usa 30.4 / 7 exacto: lleva la semana a mes con el factor
redondeado a 5 decimales, **4.34286**, y la regresa dividiendo entre el mismo
factor (`FACTOR_SEMANA_MES` en `models/isr_mensual.py`). Con eso cuadran 92 de
93 ISR de la semana 44 y 94 de 95 de la 46; los dos que no son de prima
vacacional (art. 174). El subsidio sigue con 535.65 / 30.4 × 7 a 4 decimales
(123.3405, como lo muestra NOI). Sin reglas que editar.

También quedó el reparto de las horas extra como NOI (sección 19, reglas
`HE_EXEMPT` 463 y `HE_TAX` 464): **pago redondeado, gravado = pago − exento
redondeado, y el exento es lo que queda**. Cuando el exento cae en medio
centavo (6 dobles a 54.2375: 325.425) NOI lo deja en 325.42 y el gravado en
325.43. Semana 44: 46 de 46 recibos con horas extra al centavo en el gravable.
Texto vigente de las dos reglas:

- `HE_EXEMPT`: `pago = float_round(dobles * vh * 2 + triples * vh * 3, precision_digits=2)`,
  `exento = min(min(dobles, 9 * semanas) * vh * 2 * 0.5, 5 * uma * semanas)`,
  `result = pago - float_round(pago - exento, precision_digits=2)`.
- `HE_TAX`: el mismo `pago` y `exento`, `result = float_round(pago - exento, precision_digits=2)`.

### 21. El descuento por faltas redondea el sueldo pagado (1.19.3)

En la semana 44, S-182 y S-310 quedaban 1 centavo abajo: el descuento sin
redondear caía en medio centavo (S-310: 483.875 sobre 2,322.60) y la línea
`DESC_FALTAS` lo redondeaba a 483.88, con lo que el sueldo pagado quedaba en
1,838.72. NOI redondea el **sueldo pagado** (1,838.725 → 1,838.73) y el
descuento es lo que falta. Regla `DESC_FALTAS` (id 470), últimas líneas:

```python
basico = categories['BASIC']
result = -(basico - float_round(basico - min(descuento, basico), precision_digits=2))
```

Fuera de los medios centavos da lo mismo que antes. Editada en `main` y en
producción el 2026-11-06, bajo el centinela.

### 22. Reportes de nómina con el formato de NOI (1.23.0)

RH revisa la nómina con dos reportes de NOI (correo de RH del 20-nov-2026,
semana 48): el **previo/final «Reporte de la nómina»** y el
**«Percepción/deducción»**. Nómina → Reportes NOI → Reporte de la nómina (o,
desde un lote, Acción → Reportes de nómina (NOI)) los arma con los recibos de
Odoo, por lote o por periodo, en PDF o Excel:

* **Reporte de la nómina**: un bloque por recibo con clave, nombre, RFC, CURP,
  NSS, fecha de alta, puesto, departamento, periodicidad, sueldo, salario
  diario y por hora, días trabajados (`DIAS_IMSS`) y SDI (`INT_DAY_WAGE`); sus
  percepciones y deducciones con clave NOI, clave SAT y monto; total de
  percepciones, de deducciones, gravado, exento y neto. Al final, el resumen
  por concepto (importe, gravado, exento), total gravable, subsidio aplicado y
  neto. En Excel, una fila por recibo con una columna por concepto y una hoja
  «Resumen». El previo y el final son el mismo reporte: con o sin recibos en
  borrador.
* **Percepción/deducción**: por concepto (todos o los elegidos), los
  trabajadores con su importe y el total. Un trabajador con varios recibos en
  el periodo sale sumado.

**Catálogo de conceptos NOI** (`qb.nomina.concepto.noi`, Nómina → Reportes
NOI → Conceptos NOI, `data/conceptos_noi.xml` con `noupdate`): cada concepto
dice qué reglas lo forman. P001 SUELDO = `BASIC` + `DESC_FALTAS`; P003 = `HE_TAX`
+ `HE_EXEMPT` (exenta); P017 OTRAS PERCEPCIONES = `H_SENC`; D001 ISR = `ISR` +
`SUBSIDY` (NOI imprime el ISR menos el subsidio aplicado y no lo imprime si da
cero); D002 IMSS = `-IMSS_EMPLOYEE_TOTAL` (el `-` invierte el signo: esa línea es
positiva); D111 SUBS. PARA EL EMPLEO APLICADO es *informativo*: sale en
Percepción/deducción y en el resumen, no resta al neto. Lo que el recibo trae
con concepto de CFDI y no está en el catálogo (premio de asistencia,
retroactivo, vales: no hubo en la semana 48) sale con el nombre de la regla y
sin clave NOI; si el neto del recibo no es percepciones − deducciones, el PDF
lo marca en rojo (falta una regla en el catálogo).

Semana 48 (lote 137) contra NOI: todos los conceptos cuadran al centavo salvo
las diferencias ya conocidas del paralelo (ISR 2 centavos por redondeo en S-87
y S-96, Infonavit 1 centavo en S-15). NOI imprime horas extra 41,596.38 como
20,798.31 gravado + 20,798.31 exento (suma 41,596.62): su exento trae 24
centavos de más; Odoo da 20,798.31 + 20,798.07. El cálculo vive en
`models/reporte_calculo.py` (sin Odoo) y se prueba con pytest puro en
`tests_puros/nomina/` con esos recibos.

1.23.1: la periodicidad del contrato (`schedule_pay`) tiene la selección como función en Odoo 19; leerla con `.selection` tumbaba los dos reportes («'function' object is not iterable», primera prueba en producción el 20-nov).

1.23.2: la regla «Bruto sin vacaciones» (`GROSS_WITHOUT_HOLIDAY`) lleva el concepto P01 del CFDI y salía como renglón propio, duplicando el sueldo (la diferencia en rojo lo marcó). El catálogo trae ahora el tipo «No reportar» y un concepto con esa regla. Generado en producción, la semana 48 cuadra con NOI en los 95 recibos salvo los 3 centavos ya conocidos (S-15 Infonavit, S-87 y S-96 ISR).

1.25.0 (pedido de RH, 24-nov): el «Reporte de la nómina» muestra gravado y exento de cada percepción por trabajador (las deducciones no tienen gravado ni exento en el CFDI; sólo monto) y, al pie de cada recibo y en el resumen, **Total en especie** y **Total en efectivo** (neto menos lo que va en especie). El concepto marca «Se paga en especie» (`en_especie`). Nuevo concepto **VALES DE DESPENSA** (SAT 029, `TAX_MEAL_VOUCH` + `NO_TAX_MEAL_VOUCHER` exento), sin clave NOI hasta que RH la confirme: en la semana 47 la regla exenta no sale en el recibo de Odoo (`appears_on_payslip` apagado), así que el respaldo «nombre de la regla» no la veía, pero el neto sí la incluye (S-1: 6,116.46 = 5,266.46 en efectivo + 850 en vales). El Excel trae además la hoja «Detalle» (un renglón por trabajador y concepto con gravado y exento) y el «Percepción/deducción» gravado y exento por trabajador.

1.29.0 (claves por nómina, 30-nov): NOI tiene **un catálogo por nómina** (semanal, quincenal Toluca y quincenal CDMX, que en NOI es otra empresa), con claves distintas para lo mismo (capturas de RH del 24-nov y reportes de NOI de la semana 49 y de la quincena 23 de Toluca y CDMX). Cada concepto trae tres casillas, **Semanal**, **Quincenal Toluca** y **Quincenal CDMX** (`en_semanal`, `en_quincenal`, `en_cdmx`, al menos una), y cada recibo se arma sólo con los conceptos de su nómina, que sale del prefijo de la referencia del trabajador (`S-`, `Q-`, `C-`, como el `NumEmpleado` del CFDI) y, sin prefijo, de la periodicidad del contrato (`weekly` → semanal, `bi-weekly` → quincenal Toluca; otra, sólo los conceptos de las tres). Lo que cambia: horas sencillas `H_SENC` es **P017** OTRAS PERCEPCIONES en la semanal y **P021** OTRAS PERCEPCIONES en las quincenales (allá P017 es PREMIO DE PRODUCTIVIDAD); **P015** es LOGRO DE OBJETIVOS (`LOGRO_OBJ`) en la semanal y PREMIOS DE ASISTENCIA (`PA`) en las quincenales; el fondo de ahorro del trabajador (`FAE`) es **D006** salvo en CDMX, donde es **D008**; los vales son P014 VALES DE DESPENSA en la semanal y P014 DESPENSA en las quincenales. El festivo trabajado quedó **P028 DIA FESTIVO LABORADO** en todas (RH lo creó en NOI el 25-nov). Como una clave puede ser dos conceptos, el resumen y el Excel agrupan por clave **y** nombre: un periodo con varias nóminas saca P015 LOGRO DE OBJETIVOS y P015 PREMIOS DE ASISTENCIA por separado. En una base con el catálogo ya cargado (`noupdate`), `migrations/19.0.1.29.0` liga a su xmlid los conceptos P015 PA y P026 que se dieron de alta a mano (para no duplicarlos), restringe las nóminas de P015, P017, D006 y los vales, y pone P028 al festivo; P021, D008 y P014 DESPENSA los crea la carga de datos.

1.29.0, ajuste al subsidio (1-dic): cuando la última nómina del mes revierte el subsidio para el empleo ya dado en las anteriores, Odoo deja `SUBSIDY` en negativo y el ISR retenido ya lo incluye (D001 = ISR + reversa, igual que NOI). El reporte agrega el par que imprime NOI y pide el CFDI, **P105 ISR AJUSTADO POR SUBSIDIO** (otro pago SAT 007) y **D103 AJUSTE AL SUBSIDIO CAUSADO** (deducción SAT 107), por el mismo importe (se anulan en el neto, sin gravado ni exento), y ya no imprime el D111 en negativo. Semana 49 (lote 139): 11 recibos con reversa, mismos importes que NOI (123.34 o 246.68); S-87 Filiberta Florentino sale en NOI con reversa de 246.68 y en Odoo con subsidio aplicado (diferencia del paralelo, no del reporte).

### 23. Reglas de turnos de RH, cuadrillas y festivos (1.24.0)

Respuesta de RH (Miguel Medina) del 23-nov-2026, con el archivo «TURNOS 23nov
al 06dic 2026» y el calendario de festivos 2026. Aplican desde la nómina 49,
para sindicalizados y empleados. En `models/incidencias_calculo.py`:

- **Turno 3** (cuatro días de 12 horas): no genera tiempo extra. Ya no se mide
  contra las 10 horas del horario; solo un quinto día trabajado sale como
  extra.
- **Turno 4** (noche de lunes a jueves): **6 horas extra fijas** si trabaja
  completo el turno del jueves (checó entrada y salida y no salió antes de la
  hora): la jornada nocturna legal es de 42 horas y cubren 48 (`HE_FIJAS`). Si
  no lo completa queda la nota «Ju sin turno completo».
- **Turnos 5 y 6** (Tejido): sin tiempo extra; **prima dominical de 12 horas**
  solo si completan los turnos que tocan el domingo (`DOM_COMPLETO`; turno 5
  el domingo de día, turno 6 las noches del sábado y del domingo).
- **Comida permitida** (sigue siendo solo anotación): empleados 60 minutos
  (el parámetro `quimibond_nomina.incidencias_comida_max`); sindicalizados
  (referencia `S-`) 30 en jornadas de 10 horas o menos y 45 en las de 12.
- **Turno 7** (Ciruelos, 09:00 a 16:00 y viernes 09:00 a 14:00): el checador
  no lo propone, solo cuenta si RH lo tiene en la ficha.

**Cuadrillas de turno** (`qb.nomina.cuadrilla`, Nómina → Incidencias →
Cuadrillas de turno): RH pidió agrupar los turnos por área. Cada cuadrilla
tiene área, turno vigente, la rotación («3,4»; en Tejido «3,5,6») y sus
integrantes. Cambiar el turno, o «Rotar al siguiente turno», lo escribe en el
«Turno (RH)» de cada integrante sin turno fijo; la persona también tiene el
campo «Cuadrilla» en su ficha.

**Festivos** (`qb.nomina.festivo`, Nómina → Incidencias → Festivos): un
festivo sin trabajar sale «F» en la lista y se paga (no es falta); trabajado se
cuenta en «Festivos trabajados» con la nota. Desde 1.26.0 pasa al recibo
(sección 24).

### 24. Respuestas de RH del 24-nov-2026: HE del turno 4 por área, tolerancia, prima proporcional y festivo trabajado (1.26.0)

Correo de Miguel Medina del 24-nov-2026, en respuesta a las dudas de 1.24.0:

- **Las 6 HE del turno 4 solo en Inspección, Acabado, Tintorería y
  Mantenimiento**: casilla «Paga las 6 HE del turno 4» (`he_fijas`) en la
  cuadrilla. Una persona sin cuadrilla o en una cuadrilla sin la casilla no las
  lleva (José Israel Cruz y Sergio González «en ocasiones»: el supervisor las
  autoriza a mano en «HE autorizadas»).
- **Turno completo**: 10 minutos de tolerancia a la entrada
  (`TOLERANCIA_COMPLETO`); salir antes ya no es completo. El retardo se anota
  desde el minuto 1, como antes (premio de asistencia).
- **Prima dominical de los turnos 5 y 6 proporcional**: sin los turnos del
  domingo completos, las horas trabajadas dentro del domingo (00:00 a 24:00) de
  esas jornadas, con tope de 12 (antes, cero). Con el turno completo da 12.
- **Prima dominical a todo el que trabaje en domingo** (LFT art. 71): ya era
  así para quien trabaja domingo fuera de su turno.
- **Festivo trabajado al recibo**: «Pasar a recibos» escribe la entrada
  `FESTIVO` (días, `data/payslip_input_types.xml`, se liga sola a
  `MX_REGULAR`). Las reglas `FEST_TAX` y `FEST_EXEMPT` de «Paga regular» (en la
  base, bajo el centinela) pagan **salario doble por día** además del día que
  ya va en el sueldo (art. 75 LFT), con el mismo salario diario que las horas
  extra (sueldo ÷ 7 en la semanal, ÷ 15.2083 en la quincenal). Exento como el
  trabajo en día de descanso (LISR art. 93 fracc. I): 50 % con el tope de 5 UMA
  por semana que comparte con las horas extra; percepción SAT 055 (conceptos
  P55 y P55_2). En los reportes NOI sale como «FESTIVO TRABAJADO», sin clave
  hasta que RH la confirme.

### 25. Corte de los miércoles, como NOI, y quien pasó a la quincenal (1.27.0)

Dudas de Miguel Medina al correr la semana 49 (25-nov-2026):

- **Corte de la lista** (`corte`, «Corte»): último día que paga la lista,
  por omisión el **miércoles** (parámetro `quimibond_nomina.incidencias_corte`,
  0 lunes … 6 domingo; 2 si no está). RH reporta a NOI el miércoles y paga el
  jueves, así que lo de jueves a domingo (faltas, tiempo extra, las 6 HE del
  turno 4, prima dominical) se paga la semana siguiente. «Generar» mide la
  semana solo con los turnos que empiezan a más tardar el corte
  (`calc.marcas_hasta`; el de noche que entra el miércoles cuenta completo) y
  proyecta el resto. Solo cuentan días terminados: generada el miércoles, la
  lista cuenta hasta el martes (`corte_aplicado`, «Contado hasta») y el
  miércoles pasa a la siguiente.
- **Semana anterior**: cada lista vuelve a medir la semana anterior completa y
  le resta lo que esa semana ya contó hasta su `corte_aplicado` (sin lista, o
  lista de antes de 1.27.0: hasta su miércoles). La diferencia se suma a
  faltas, horas de falta, retardos, HE propuestas, días con extra, prima
  dominical y festivos, se ve en las columnas «sem. anterior» y en una nota
  «Semana anterior (del … al domingo)». Así no se enciman dos listas ni se
  pierden días: cada día se paga una vez. Las reglas semanales (turno 3,
  turno 4, prima de los turnos 5 y 6) se aplican sobre la semana completa de
  lunes a domingo, como antes; los nueve dobles se reparten sobre el total que
  paga la lista, como NOI. Con corte en domingo la lista paga su semana entera y
  la siguiente no trae pendientes.
- **Quien pasó a la quincenal ya no sale en la semanal**: `_contratos` toma la
  versión vigente al domingo de cada persona y solo después deja fuera a quien
  no es semanal. Antes buscaba solo versiones semanales, y una semanal vieja sin
  fecha de fin (Carlos Luna, Q-129, quincenal desde el 26-oct-2026) seguía
  saliendo.

### 26. Entrada anticipada y salida sin entrada (1.28.0)

Caso de Mario Gómez Soria (S-19, turno 1) en la semana 49: el martes 24 le
faltó la entrada; su salida de las 17:05 y la entrada del miércoles 06:37 se
juntaban en un «turno de noche» fuera de su turno, y las 11.6 horas de 19:00 a
06:37 salían como tiempo extra (11 HE propuestas). Reglas de Dirección
(26-nov-2026):

- **La entrada anticipada no es tiempo extra**: el turno se cuenta desde su
  entrada de referencia, como ya se hacía. Si llegó una hora o más antes queda
  la nota «entró … antes: no cuenta como extra; si se le citó, autorizarlo a
  mano», para que el supervisor lo capture en HE autorizadas cuando de verdad
  se le citó.
- **El extra de la salida en horas completas** por día (`floor`), como ya se
  hacía.
- **Una checada sola se junta con la siguiente solo si caben en una jornada de
  su turno** (`agrupar_turnos(…, turno=…)`): la entrada a menos de 4 horas del
  inicio de una jornada y la salida a más tardar 4 horas después de su fin.
  Sin turno queda la regla de antes (acepta la salida hasta 16 horas después).
  `inferir_turno` agrupa las checadas con cada turno candidato, así la noche
  sin checar a la comida sigue siendo un turno del 4, 5 o 6. Con esto la
  salida suelta queda como «una sola checada» y el supervisor la corrige.

### 27. Finiquito: nómina extraordinaria, exentos y separación (1.32.0)

El finiquito de Ivi Zavala (Q-111) timbrado en la base de pruebas el 2-dic-2026
salió como nómina ordinaria (`TipoNomina="O"`, `PeriodicidadPago="04"`, 15 días
pagados) y con la prima vacacional exenta (579.09) y el aguinaldo exento
(3,519.30) como **gravados**: Odoo decide gravado o exento por el concepto de
CFDI de la regla (`l10n_mx_concept.is_taxable`) y en la estructura
`MX_SEPARATION` la regla exenta y la gravada comparten concepto (P21, P02, P22,
P25, todos gravables).

`hr.payslip._qb_finiquito_cfdi` (lógica pura en `models/finiquito_cfdi.py`,
pruebas en `tests_puros/nomina/test_finiquito_cfdi.py`) corrige el CFDI cuando
la estructura del recibo es `MX_SEPARATION`, sin tocar reglas ni conceptos de
la base:

- `TipoNomina` **E** y `PeriodicidadPago` **99** (la única que el SAT acepta con E).
  `NumDiasPagados` = días de la entrada `FIN_SUELDO`, mínimo 1.
- La lista de percepciones se arma otra vez desde las líneas del recibo: la
  regla cuyo código termina en `_EX` o `_EXEMPT` es exenta, y la exenta y la
  gravada del mismo tipo SAT salen en **una** percepción con los dos importes.
- Prima de antigüedad (022) e indemnización (025) salen de `TotalSueldos`, y
  la plantilla heredada agrega `TotalSeparacionIndemnizacion` y el nodo
  `SeparacionIndemnizacion` (`UltimoSueldoMensOrd` = salario diario × 30,
  `IngresoAcumulable` = el menor entre lo pagado y ese sueldo, `IngresoNoAcumulable`
  = el resto; `NumAñosServicio` de la línea `ANTIG_ANOS`).

Pendiente de cotejar contra un XML de finiquito timbrado por NOI (pedido a
Lorena el 2-dic): `NumDiasPagados`, `FechaPago` y si NOI parte el aguinaldo.

### 28. Dispersión BBVA desde el lote (1.33.0)

En el lote de nómina, menú **Acción → Dispersión BBVA**: los dos archivos `.txt`
que RH sube a BBVA net cash, con el mismo layout que los de NOI
(`models/dispersion_bbva.py` trae las posiciones): **mismo banco** (`01` +
cuenta BBVA de 10 dígitos) e **interbancario** (`40` + CLABE). 108 posiciones,
CRLF, mayúsculas ASCII, en el orden de la referencia del trabajador (S-1, S-2…).

- **Importe** = neto − lo pagado en especie (el «Total en efectivo» del
  reporte de NOI).
- **Cuenta**: la cuenta bancaria principal del empleado. Con CLABE, si empieza
  en `012` va a BBVA con los dígitos 8 a 17; si no, interbancario. Sin CLABE,
  el número de cuenta si es una CLABE de 18 dígitos o una cuenta BBVA de 10. La
  CLABE se valida con su dígito verificador.
- **No van** (y salen en la tabla del asistente con su motivo): sin cuenta,
  CLABE inválida, cuenta que no se puede clasificar, importe cero.
- **Nombre**: el nombre legal del empleado (`legal_name`, el del CFDI).
- Por defecto sólo recibos validados; «Incluir recibos en borrador» sirve para
  revisar antes de validar. No paga, no valida y no crea asientos.

Comprobado contra los archivos de RH de la semana 48 de 2026 (lote 137 de la
base de pruebas): el interbancario sale igual renglón por renglón (6, 20,592.54);
en BBVA, mismo orden y cuentas, salvo los 3 trabajadores que no tienen cuenta en
Odoo (S-323, S-325, S-328) y diferencias de un centavo en el neto de 3 recibos.
Las pensiones alimenticias (archivos aparte de RH, a la cuenta del
beneficiario) no están: Odoo no tiene la cuenta de los beneficiarios.

### 29. Centavos de la quincenal y de FONACOT, como NOI (1.34.0)

Comparado contra los reportes de NOI de las quincenas 22 y 23 de Toluca de 2026.

**En las reglas de la base** (2 de diciembre, en producción; respaldo de los textos
anteriores en los archivos del proyecto, `nomina/redondeo/`):

- **Salario diario de la quincenal con 2 decimales.** NOI guarda el SD (525.00) y
  paga sueldo = SD × 15.20833, redondeado; Odoo guardaba la quincena (SD ×
  15.2083) y pagaba eso, de 1 a 4 centavos abajo. `BASIC` paga ahora
  `float_round(SD × 15.20833)` cuando la quincena va completa (Q23: 50 de 50 al
  centavo), y `DESC_FALTAS`, `HE_EXEMPT`, `HE_TAX`, `H_SENC`, `PDOM_*` y
  `FEST_*` usan el SD de 2 decimales (`wage / 15.2083` redondeado) en lugar de
  `wage / 15.208333`.
- **ISR de la primera quincena con la tarifa mensual.** Como la semanal (sección
  18): gravable ÷ 15.2083 × 30.4, tarifa mensual, de vuelta × 15.2083 ÷ 30.4.
  Quincena 22: 50 de 50 sin subsidio al centavo (con la tarifa diaria eran 0 de
  54). La segunda quincena sigue con el ajuste mensual.
- **Subsidio quincenal** = 535.65 ÷ 30.4 × 15.2083 = 267.97 (NOI), no la mitad
  (267.82).
- **Premios de asistencia y puntualidad y fondo de ahorro patrón redondeados a
  centavos** en su regla: el gravable de NOI suma los montos ya redondeados
  (Q-22, quincena 22: 813.144 × 2 dejaba el ISR 1 centavo arriba).

**En código** (`models/retenciones.py`): la cuota de FONACOT de cada nómina va
en centavos, semanal a la mitad hacia arriba y quincenal hacia abajo, y la
última nómina del mes lleva el resto (S-7: 698.90 × 3 + 698.88 = 2,795.58;
Q-24: 1,140.44 + 1,140.45). Antes el mes pasaba la cédula por 1 a 3 centavos.
Con alta a media mes no hay resto.

Resultado en las corridas piloto (borrador): quincena 22, 45 de 53 recibos al
centavo o a 1 centavo; quincena 23, 35 de 53. Lo que queda son diferencias de
contenido ya conocidas (festivo, Zaira, finiquitos, prima dominical) y el
Infonavit de Q-20 (NOI retiene 1,002.79 = 4,011.16 ÷ 4; la ficha de Odoo dice
4,011.10).

### 31. «Pasar a recibos» arma la corrida (1.36.0)

Semana 50 (2-dic-2026): RH pasó la lista a una corrida que solo tenía un
recibo, y dos recibos salieron con básico en cero porque RH capturó un aumento
(versión nueva del contrato desde el 30-nov) después de armar la corrida.

Ahora «Pasar a recibos», antes de escribir las incidencias:

- **Crea la corrida** de la semana («Semana del 30/11 al 06/12/2026») si la
  lista no tiene una elegida.
- **Crea el recibo en borrador** de cada persona de la lista que no lo tiene,
  con la versión del contrato vigente en la semana (`_contratos`, la misma que
  usa la lista) y la estructura por omisión de su tipo.
- **Cambia la versión** de los recibos en borrador que tienen una vieja.
- **No pasa nada** (deshace todo) si alguien de la lista sigue sin recibo en
  borrador (por ejemplo, un recibo ya validado) o si algún recibo sale con
  salario básico en cero, y dice quiénes.

Así RH no depende del orden: puede pasar la lista sin que nadie haya armado la
corrida, o volver a pasarla después de un cambio de contrato.

### 32. Incapacidades del IMSS por días naturales, como NOI (1.37.0)

María del Refugio Corona, semana 50 de 2026: incapacidad por enfermedad del
martes 1 al viernes 4 de diciembre, aprobada en Ausencias. Odoo descontaba por
las **horas** de las entradas de trabajo de incapacidad (38 de 67.2 = 3.958
días, sueldo 1,009.23); NOI descuenta **días naturales del certificado** y
conserva el séptimo día (2,322.60 / 7 × 3 = 995.40). Con una incapacidad de
viernes a lunes la diferencia crece (Odoo 1.875 días, NOI 4).

**En código** (`models/incapacidad.py`): `hr.payslip._qb_incap_dias()` cuenta
los días naturales de las incapacidades aprobadas (`LEAVE1000` riesgo de
trabajo, `LEAVE1100` maternidad, `LEAVE1200` enfermedad) dentro del periodo, y
`_qb_incap_monto_horas()` da lo que Odoo dejó de pagar por sus horas.

**En las reglas de la base** (se cambian después de desplegar el módulo; textos
nuevos y respaldo en los archivos del proyecto, `nomina/incapacidad/`):

- `BASIC` suma `_qb_incap_monto_horas()`: el sueldo queda completo.
- `DESC_FALTAS` y `DIAS_IMSS` suman `_qb_incap_dias()` a la entrada `INCAP`:
  un día de sueldo por día y sin cuotas del IMSS esos días, como ya hacían con
  `INCAP` capturada a mano (Paula De la Luz, semana 22). Con la ausencia
  aprobada ya **no** se captura `INCAP`: se contaría dos veces.

### 33. Infonavit: saldo del bimestre, como NOI (1.37.1)

Lorena Mondragón (3-dic-2026): en NOI la última nómina del bimestre retiene
solo el saldo pendiente de la cuota, y cuando la cuota cambia a medio bimestre
reparte lo que falta entre las nóminas que quedan. María del Carmen Nieves
(S-318), aviso del 20-nov-2026 por 3,225.16 mensuales (6,465.32 bimestrales)
después de tres semanas a 824.27: NOI retiene (6,465.32 − 3 × 824.27) ÷ 5 =
798.50 en las semanas 49 y 50; Odoo retenía 6,465.32 ÷ 8 = 808.17.

**En código** (`models/retenciones.py`, punto 3, y `models/infonavit.py`):
`_qb_retencion_recuperada(..., saldo=True)` para `INFONAVIT` reparte el saldo
también cuando lo retenido va arriba de lo esperado, y en la última nómina
del bimestre devuelve exactamente lo que falta. Con lo retenido al corriente y
nóminas por delante, la cuota de siempre. FONACOT no cambia (ya llevaba el
resto en la última del mes, 1.34.0). Sin cambios en las reglas de la base.

### 34. Dispersión de la pensión alimenticia (1.38.0)

La pensión que retiene la regla `CHILD_SUPPORT` se deposita a los beneficiarios,
no al trabajador. En NOI salía en dos archivos más («PENSION BBVA» y «PENSION
OB»); el asistente **Dispersión BBVA** ahora también los arma, con el mismo
layout de 108 posiciones:

- **Beneficiarios**: Reportes NOI → **Beneficiarios de pensión**
  (`qb.nomina.pension.beneficiario`): trabajador, nombre, porcentaje de la
  pensión y CLABE (o cuenta BBVA de 10 dígitos). La cuenta se valida al guardar.
- **Reparto**: cada beneficiario recibe su porcentaje de lo retenido en el
  recibo, redondeado al centavo, y el último se lleva el resto
  (`repartir_pension`). Semana 50 de 2026: 1,915.30 al 40/30/30 =
  766.12 + 574.59 + 574.59, igual que NOI.
- Un trabajador con pensión retenida y sin beneficiarios sale en la tabla de
  pendientes del asistente.

Comprobado contra los archivos de RH de la semana 50 de 2026 (lote 142 de
producción, en borrador): BBVA (88) e interbancario (6) traen el mismo neto que
Odoo en 92 de 94 trabajadores; los otros son S-25 y S-41 (9.06 de ISR que NOI
no retuvo, en aclaración con RH) y dos de un centavo (S-4, S-15). Dos nombres
Los nombres salen iguales, salvo S-229: Odoo tiene «TRINDAD» y el banco «TRINIDAD».

### 35. Horas extra triples en la lista de incidencias (1.39.0, retirado en 1.40.0)

Jose, 2-dic-2026: las horas extra se pagan como dice la LFT (art. 67 y 68): las
primeras 9 de la semana dobles y las que pasan de 9 **triples**. Hasta 1.38.0 la
lista de incidencias pagaba el excedente de 9 como horas sencillas (al 100 %),
igual que NOI (semana 48: P003 dobles y P017 OTRAS PERCEPCIONES; NOI no tiene
concepto de triples).

- «HE autorizadas» (las captura el supervisor) se reparte en **HE dobles** (hasta
  9) y **HE triples** (el resto). «Pasar a recibos» escribe la entrada
  `HE_TRIPLE` (de fábrica, id 17 en producción); las reglas `HE_TAX`/`HE_EXEMPT`
  ya la pagaban al 300 % y gravada completa, y el CFDI ya emite el nodo
  `HorasExtra` con `TipoHoras` 02.
- **Las horas sencillas son solo «Sencillas a mano»**: bono rama y pendientes de
  la nómina anterior, que no son tiempo extra legal. Es la columna que RH edita;
  «HE sencillas» (oculta por omisión) es lo que va al recibo y es igual a ella.
- En los reportes NOI las triples salen dentro de P003 (mismas reglas
  `HE_TAX`/`HE_EXEMPT`, percepción SAT 019).

## Qué escribe el módulo en la base (inventario completo)

Para revisar el riesgo antes de instalarlo en producción. Todo lo demás es
lectura o valores en memoria del CFDI de cada recibo.

| Qué | Cuándo | Registro |
|---|---|---|
| Campo `l10n_mx_employer_registration` en `hr.version` (y su reflejo en `hr.employee`) | al instalar | columna nueva, nace vacía: inerte hasta que alguien la llene |
| Modelo `qb.nomina.rule.sentinel` (tabla nueva) y sus dos filas `SUBSIDY` / `INT_DAY_WAGE` | al instalar (`post_init_hook`) | sólo lee las reglas para sacar la huella; **nunca escribe en `hr.salary.rule`** |
| Cron «Nómina Quimibond - Centinela de reglas salariales» | al instalar | diario, 7:00 CDMX; manda correo, no modifica nada |
| Tipo de entrada `HE_DIAS` (`hr.payslip.input.type`) | al instalar; en cada actualización se liga a la estructura `MX_REGULAR` (`struct_ids`) | registro propio del módulo (`noupdate`) |
| Vista QWeb `cfdiv40_nomina_quimibond` y vista `cfdiv40_nomina_horas_extra` (herencias de la plantilla del CFDI) | al instalar; la segunda reescribe su propio `arch`/`active` en cada actualización | registros propios del módulo; la plantilla de Odoo no se modifica |
| Vistas del empleado, plantilla de contrato y del centinela; menú del centinela (se cuelga de Nómina → Configuración en cada actualización) | al instalar | registros propios del módulo |
| Parámetro `quimibond_nomina.isr_mensual_incluye_borrador` | nunca lo escribe; sólo lo lee | lo pone a mano quien corre las pilotos |
| Parámetro `quimibond_nomina.dia_pago_semanal` (0 = lunes … 6 = domingo; sin él, viernes) | nunca lo escribe; sólo lo lee | sólo si el día de pago semanal deja de ser viernes. En producción está en `4` desde el 2026-10-05 (1.8.0 leía `False` como lunes; 1.8.1 lo corrige) |
| Campos `qb_imss_umf`, `qb_imss_tipo_trabajador`, `qb_imss_tipo_salario`, `qb_imss_semana_reducida` en `hr.version` (reflejo en `hr.employee`) y `qb_apellido_paterno/materno`, `qb_nombres` en `hr.employee` (1.9.0) | al instalar | columnas nuevas; los tipos nacen con default (1, 2, 0), lo demás vacío |
| Modelos `qb.nomina.imss.movimiento` y `qb.nomina.imss.lote` (tablas nuevas) y los asistentes `qb.nomina.imss.detectar` / `qb.nomina.imss.sdi.bimestre` (1.9.0) | al instalar | nacen vacías; «SDI del bimestre» al **aplicar** escribe la propiedad `sdi_imss` del contrato (`hr.version.payroll_properties`) de los trabajadores marcados |
| Menú «IMSS» en la raíz de la app de Nómina (`qb_nomina_colgar_menu_imss`, 1.9.0) | al instalar y en cada actualización | registro propio del módulo |
| Parámetro `quimibond_nomina.idse_guia.<registro>` (1.9.0) | al generar un lote | la guía capturada, para proponerla la próxima vez |
| Modelos `qb.nomina.incidencias` y `qb.nomina.incidencias.linea` (tablas nuevas) y menú «Incidencias» en la raíz de Nómina (1.13.0) | al instalar y en cada actualización (menú) | nacen vacías |
| Entradas `FALTAS`, `HE_DOBLE`, `H_SENCILLA`, `DOM`, `HE_DIAS`, `FESTIVO` (`hr.payslip.input`) de los recibos en borrador de una corrida, y su recálculo (1.13.0) | sólo al pulsar «Pasar a recibos» en una lista revisada | nunca valida, contabiliza ni timbra |
| Corrida (`hr.payslip.run`) de la semana si la lista no tiene, recibos en borrador (`hr.payslip`) de quien está en la lista y no lo tiene, y la versión vigente del contrato en los recibos en borrador (1.36.0) | sólo al pulsar «Pasar a recibos» | nunca valida, contabiliza ni timbra; si alguien queda sin recibo o con básico en cero, no pasa nada |
| Campo `qb_dias_aguinaldo` en `hr.payroll.structure.type` (1.18.0) | al instalar y al actualizar a 1.18.0 | columna nueva; se siembra 16 en «Mexico: Employee» y 25 en los tipos semanales de México solo donde está en cero; nunca pisa lo capturado |
| Modelo `qb.nomina.concepto.noi` (tabla nueva, 18 conceptos de NOI con `noupdate`), asistente `qb.nomina.reporte`, dos reportes PDF, dos formatos de papel y menú «Reportes NOI» en la raíz de Nómina (1.23.0) | al instalar y en cada actualización (menú) | sólo lee recibos; el Excel queda en el asistente (transitorio) |
| Asistente `qb.nomina.dispersion` y acción «Dispersión BBVA» en el lote (1.33.0) | al instalar y en cada actualización | sólo lee recibos y cuentas bancarias; los `.txt` quedan en el asistente (transitorio) |
| Modelos `qb.nomina.cuadrilla` y `qb.nomina.festivo` (tablas nuevas), campo `qb_cuadrilla_id` en `hr.employee` y menús «Cuadrillas de turno» y «Festivos» (1.24.0) | al instalar | nacen vacíos; la cuadrilla escribe `qb_turno` de sus integrantes sin turno fijo al cambiar su turno o sus integrantes |
| Tipo de entrada `FESTIVO`, campo `he_fijas` en `qb.nomina.cuadrilla` y concepto NOI «FESTIVO TRABAJADO» (1.26.0) | al instalar; la entrada se liga a `MX_REGULAR` en cada actualización | registros propios del módulo (`noupdate`) |
| Campos `en_semanal`, `en_quincenal`, `en_cdmx` en `qb.nomina.concepto.noi`, conceptos P021 OTRAS PERCEPCIONES, P014 DESPENSA (quincenales) y D008 (CDMX) y, en una base con el catálogo cargado, xmlid de P015 PREMIOS DE ASISTENCIA y P026, nóminas de P015/P017/D006/vales y clave P028 del festivo (1.29.0) | al actualizar a 1.29.0 | sólo en conceptos que siguen en las tres nóminas y el festivo sin clave; lo que RH haya cambiado se respeta |
| Estructura «Finiquito y liquidación» (`MX_SEPARATION`): entrada `FIN_FONDO`, reglas `PA`, `PP`, `FAP`, `FAE`, `FA_EMPRESA` (copias de «Paga regular») y `FONDO_FIN` (1.51.0, `qb_nomina_asegurar_estructura_finiquito`) | al instalar/actualizar y antes de calcular una baja | solo crea lo que falta; no cambia reglas existentes. Modelos `qb.nomina.baja` y `qb.nomina.baja.linea` nacen vacíos |
| Fila **existente** de `hr.salary.rule`, `l10n.mx.concept`, `res.company`, `res.partner`; `hr.payslip` fuera de «Pasar a recibos» y de «Calcular» de una baja (1.51.0) | nunca | — |

Las reglas `H_SENC`, `ISR`, `SUBSIDY` (2026-09-29), `FONACOT` (2026-10-02 y
1.16.0), `INFONAVIT` (1.12.0 y 1.16.0), `SUBSIDY_CURRENT_MONTH` y `PVAC_TAX`
(1.15.0) de «Paga regular», y `BASIC` de «Aguinaldo» (1.18.0), **se editaron en
la base**, no las escribe el módulo: las fórmulas vigentes están en las
secciones 7, 8, 9, 14, 15 y 17, y el centinela avisa si cambian.

**Reglas bajo el centinela en producción (24 desde el 2026-11-06):** `ISR`,
`SUBSIDY`, `SUBSIDY_CURRENT_MONTH`, `INT_DAY_WAGE`, `INT_DAY_WAGE_BASE`,
`DIAS_IMSS`, `FONACOT`, `INFONAVIT`, `PRESTAMO`, `CHILD_SUPPORT`, `CUOTA_SIND`,
`H_SENC`, `HE_EXEMPT`, `HE_TAX`, `PDOM_EXEMPT`, `PDOM_TAX`, `PVAC_EXEMPT`,
`PVAC_TAX`, `PA`, `PP`, `MEAL_VOUCHER_PERIOD`, `RETRO_SUELDO` y `DESC_FALTAS`
(todas las de «Paga regular» con código de Quimibond), más `BASIC` de
«Aguinaldo» (id 104, desde el 2026-11-06). Al instalar, el módulo solo
siembra `SUBSIDY` e `INT_DAY_WAGE`; las demás se agregaron a mano (Nómina →
Configuración → Centinela de reglas → Nuevo). Una regla nueva o editada en la
base se agrega ahí.

Desinstalar el módulo borra lo propio (modelo, vistas, cron, tipo de entrada,
campo) y no deja nada cambiado en registros de Odoo.

## Cómo verificarlo después del build

1. Instalar `quimibond_nomina` en la staging de `main`.
2. **El campo aparece:** abrir un empleado de planta, pestaña de nómina: el
   campo *Registro patronal IMSS* debe estar junto a *Fondo de ahorro*.
3. **El centinela arrancó:** Nómina → Configuración → Centinela de reglas
   trae dos renglones (`SUBSIDY`, `INT_DAY_WAGE`) con huella aceptada y sin
   marca de cambio.
4. **El CFDI sale bien.** En staging, sobre el recibo 4358 (semana 38, ya en
   estado `paid` con su póliza publicada, que es lo que el render exige):

```python
p = env['hr.payslip'].with_context(lang='es_MX').browse(4358)
D = env['l10n_mx_edi.document'].with_context(lang='es_MX')
cv = D._get_company_cfdi_values(p.company_id)
D._add_certificate_cfdi_values(cv)
p._l10n_mx_edi_add_payslip_cfdi_values(cv)
D._clean_cfdi_values(cv)          # SIEMPRE al final: destruye los recordsets
print(env['ir.qweb'].with_context(lang='es_MX')._render(
    'l10n_mx_hr_payroll_account_edi.cfdiv40_nomina', cv))
```

   Qué mirar en el XML: `nomina12:Emisor/@RegistroPatronal` (si al contrato
   se le puso `Y6087828106`, debe salir ese y no el de la compañía);
   `nomina12:Receptor/@SalarioDiarioIntegrado` con el SDI y
   `@SalarioBaseCotApor` el mismo topado a 25 UMA (Genaro, recibo 4358:
   889.43 en los dos, que es lo que NOI le timbra; 517.13 es el salario
   diario simple, o sea el bug sin parchar); `@ClaveEntFed="MEX"` y
   `@NumEmpleado` con el número del empleado.

   Y en el diccionario, antes de renderizar, lo mismo ya corregido:

```python
print(cv['qb_nomina'])                       # lo que calcula el módulo
for k, v in cv.items():                      # las llaves del módulo de Odoo, ya parchadas
    if isinstance(v, dict) and 'salario_diario_integrado' in v:
        print(k, {j: v[j] for j in ('salario_diario_integrado', 'salario_base_cot_apor', 'clave_ent_fed', 'num_empleado') if j in v})
```
5. **El nodo HorasExtra.** En el log de la instalación debe aparecer
   `herencia HorasExtra activa (variable del t-foreach: …)`. En el
   diccionario del recibo 4358, `percepcion_list` trae **una sola**
   percepción 019 con `importe_gravado = 581.77` e `importe_exento = 581.77`
   (antes salían dos, P19_2 exenta y P19 gravada), y
   `cv['qb_horas_extra_por_indice']` trae `{<índice>: [{'dias': 3,
   'tipo_horas': '01', 'horas_extra': 9, 'importe_pagado': '1163.54'}]}`. En
   el XML: `<nomina12:HorasExtra Dias="3" TipoHoras="01" HorasExtra="9"
   ImportePagado="1163.54"/>` dentro de la 019. En el recibo **4501**
   (Ricardo Salgado, quincena 18 de CDMX, 3 horas): con una entrada
   `HE_DIAS = 1` sale `dias: 1` (lo que timbra NOI) y sin ella `dias: 3`
   (estimado). `num_empleado` sale la referencia con prefijo (`C-32`); sin
   referencia `_qb_nomina_cfdi_values()` levanta `UserError`. Ojo: el diccionario sólo se arma con el recibo `paid` y su
   asiento `posted`; en borrador truena con `'bool' object has no attribute
   'rpartition'` y validado sin pagar con `... 'isoformat'`. Un recibo sin horas extra no
   cambia en nada. Un recibo quincenal con horas extra emite `Dias="6"`. Los
   conceptos salen en español aunque el shell esté en `en_US`.
6. **El cálculo.** Con el parámetro `quimibond_nomina.isr_mensual_incluye_borrador = 1`
   y las corridas 122 (quincena 18) y 121 (quincena 19) recalculadas en ese
   orden, la 121 debe quedar dentro de 2 pesos de NOI salvo los 7 casos de
   datos de la sección 8: 244 → 6,622.08; 345 → 6,104.34; 11 → 11,908.72;
   464 → 9,707.31. La corrida 117 (semana 38) no es última del mes y no se
   mueve: neto 302,757.31.
7. **Tests** (no corren en el CI porque dependen de Enterprise; sí en cada
   build de desarrollo de Odoo.sh). Sólo los de este módulo, desde el shell
   del build: `odoo-bin -c ~/.config/odoo/odoo.conf -d <base del build>
   --test-tags /quimibond_nomina --stop-after-init --no-http`.

   Al armar recibos a mano en una prueba: en Odoo 19
   `hr.payslip.line.total` es un campo almacenado **sin cómputo** (lo escribe
   `compute_sheet`), así que la línea se crea con `total` explícito; con sólo
   `amount` queda en 0 y el módulo la lee como «sin línea» (19.0.1.7.1: por
   eso fallaban 5 de 27 en cada build y Odoo cortaba la suite completa al
   quinto fallo). En producción las líneas sí traen `total` y el CFDI no se
   veía afectado.

## Datos que cuesta trabajo redescubrir

**Corridas piloto en producción** (todas en borrador, ninguna validada):

| id | Qué | Recibos | Neto Odoo | Neto NOI |
|---|---|---|---|---|
| 119 | Semana 39 (14–20 sep) | 89 | 284,892.47 | 284,891.88 |
| 118 | Quincena 18 Toluca | 49 | 407,646.58 | 407,648.16 |
| 117 | Semana 38 | 87 | 302,757.31 | 302,757.28 |
| 116 | Semana 37 | 86 | — | superada, no usar |

- **Estructura** `struct_id = 4` («Paga regular»), `code = 'MX_REGULAR'`.
- **Diario** id 26 («Nominas»), cuenta por defecto `501.06.27 DIFERENCIAS DE
  REDONDEO DE NOMINA`, que funciona como alarma: mientras ahí sólo caigan
  centavos, el modelo está sano.
- **Tipos de incidencia** (`hr.payslip.input.type`): 21 faltas (días), 22
  incapacidad (días), 16 horas extra dobles, 17 triples, 13 prima dominical
  (horas), 18 horas sencillas, 15 premio de puntualidad (importe), 14 logro de
  objetivos (importe), 20 prima vacacional (importe), 32 vales, 29 préstamo,
  33 retroactivo.
- **Crear recibos en lote:** crear `hr.payslip` directo falla; hay que escribir
  sobre el lote (`hr.payslip.run`, `slip_ids` con `[0, 0, {...}]`) en tandas de
  15 a 20. Si truena con `'>' not supported between instances of 'bool' and
  'datetime.date'`, a alguien le falta `contract_date_start` en su versión:
  partir la tanda a la mitad para encontrarlo.
- **Criterio de faltas de NOI** (pendiente de confirmar con el contador): paga
  el sueldo semanal en proporción a las horas trabajadas sobre 48, no
  descontando días completos. La fórmula que lo reproduce al centavo es
  `faltas (días) = (48 − horas trabajadas) ÷ 48 × 6`. La incapacidad sí va por
  días completos, y una semana entera se paga en cero porque la cubre el IMSS.
- Una tarea programada diaria («Nómina Quimibond — corrida paralela en Odoo»)
  arma la corrida semanal sola a partir del correo de RH.

## Lo que sigue

- Timbrado de prueba con el PAC en ambiente de pruebas.
- Nómina de aguinaldo contra la de diciembre; un finiquito real contra su CFDI;
  quincena 19 (cierra el 30 de septiembre) para cumplir dos periodos seguidos
  también en la quincenal.
- **Datos que hay que corregir en Odoo antes de timbrar** (no es código):
  `TipoJornada` sale `01` (Diurna) y NOI manda `03` (Mixta): es el campo *Tipo
  de jornada* del contrato (`l10n_mx_shift_type`), hay que ponerlo en los
  contratos de planta. `CuentaBancaria`: Odoo trae `11323066620` y NOI manda
  la CLABE `012180011323066628`; con CLABE de 18 dígitos el SAT no exige el
  atributo `Banco`, y es la que el SAT ya aceptó, así que en la cuenta
  bancaria del empleado debe ir la CLABE (la de Odoo parece una captura
  trunca: le falta el `0` inicial y le sobra un `0` final). `NumEmpleado`:
  la *Referencia de empleado* con prefijo de nómina (`S-1`, `Q-14`, `C-26`),
  capturada en producción el 22-sep-2026; sin ella el módulo detiene el CFDI
  (`UserError`), porque el atributo es requerido. **`HE_DIAS`:** capturar en
  cada recibo con tiempo extra los días en que se generó (mientras falte,
  `Dias` se estima). `Antigüedad`:
  Odoo manda `P1365W` y NOI `P1367W`, dos semanas de diferencia por la fecha
  de corte que usa cada uno; definir con RH cuál es la fecha de ingreso buena.
- Pendientes de terceros: RFC, CURP y NSS de un empleado; la cuenta archivada `201.01.02 Reembolso empleados`
  que usan las reglas *Gastos* y *Reembolso*; el 41% de prima vacacional de
  cinco personas contra IDSE.
- La app de Ausencias fallaba al aprobar («Debe configurar al menos una cuenta
  analítica»): el proyecto «Interno» de la empresa 1 (`res.company.internal_project_id`,
  donde Odoo registra el tiempo de cada ausencia) no tenía cuenta analítica. Se le
  puso «Interno» (plan Proyectos) el 2026-10-20 en producción; no es código.
  Ese día se agregaron los tipos «Vacaciones (F-P-A01-15)» (entrada `LEAVE120`, la
  que lee `HOLIDAYS_ON_TIME`) y «Permiso sin goce de sueldo (F-P-A01-16)» (`LEAVE90`,
  la que descuenta `DIS_ABSENCE`), junto al «Permiso con goce» que ya existía.
  **Ojo con el doble descuento:** «Paga regular» descuenta las ausencias de Odoo
  (`DIS_ABSENCE` por `LEAVE90`, `IMSS_DISABLE` por `LEAVE1200`) y también las
  incidencias `FALTAS`/`INCAP` de la lista de RH (`DESC_FALTAS`). Una incapacidad o un
  permiso sin goce capturado en Ausencias no debe ir además en la lista.
- Horario de planta semanal (2026-10-20, en producción): «Planta — 48 horas, lunes a
  jueves 10 y viernes 8» (`resource.calendar` 37; 7:00–17:00 y viernes 7:00–15:00, la
  comida dentro de la jornada como en el contrato sindicalizado) en los 102 contratos
  que tenían «lunes a sábado 8–16» (32, archivado). Es el patrón de la lista F-P-A01-49,
  también para los de turno de 12 h. El neto del recibo no cambia (se paga por días);
  verificado en el recibo piloto 5071 de la semana 43. El horario por defecto de la
  empresa es el de oficina: a un ingreso de planta hay que ponerle el 37 a mano.

### 36. SDI del finiquito en el XML (1.39.1, en producción como 1.40.1)

La estructura de finiquito (11) no tiene la regla `INT_DAY_WAGE_BASE`, así que
el XML del finiquito mandaba `SalarioDiarioIntegrado` y `SalarioBaseCotApor`
iguales al salario diario simple (recibos de prueba 5827 y 5828 de Ivi Zavala:
379.80 en lugar de 394.61). Ahora, cuando el recibo no trae la línea, el SDI
sale como lo calcula esa regla en «Paga regular»: el SDI declarado ante el IMSS
en el contrato (`sdi_imss`) y, si no hay, factor de integración × salario
diario. `SalarioBaseCotApor` es ese SDI topado a 25 UMA. Las reglas no cambian.

### 37. Sin horas triples: el excedente de 9 va sencillo (1.40.0)

Jose, 3-dic-2026: en Quimibond no hay horas triples en el recibo. Se regresa a
como estaba antes de 1.39.0 (y como NOI): de las «HE autorizadas» de la semana,
las primeras 9 son **dobles** (`HE_DOBLE`) y el resto va como **horas sencillas**
(`H_SENCILLA`, P017 OTRAS PERCEPCIONES en NOI), junto con las «Sencillas a mano»
(bono rama, pendientes). Se quitan la columna «HE triples» y la entrada
`HE_TRIPLE` de «Pasar a recibos». Da igual si RH captura el excedente en «HE
autorizadas» o en «Sencillas a mano»: las dos se pagan al 100 %.

### 38. Lista de incidencias por lote, para la quincenal (1.41.0)

La lista semanal (sección 13) sale del checador y solo toma la nómina semanal.
Las quincenales de Toluca y CDMX no tenían cómo sacar sus incidencias (pedido
de Jose, 8-dic-2026). El asistente de reportes trae un tercer reporte, **Lista
de incidencias**, en Nómina → Reportes NOI → Lista de incidencias o desde el lote (Acción →
Reportes de nómina (NOI)). Por lote o por periodo, PDF o Excel; solo lee.
El campo **Nómina** (Todas, Semanal, Quincenal Toluca, Quincenal CDMX, Otra)
deja solo esos recibos, por el prefijo de la referencia (`S-`, `Q-`, `C-`) o,
sin prefijo, la periodicidad del contrato; sirve también para los otros dos
reportes. El Excel trae columnas **Periodicidad** (Semanal, Quincenal, Otra) y
**Sede** (Toluca, México, Otra) con filtro.

Un renglón por recibo con:

* **Días** pagados por tipo de entrada de trabajo (`worked_days_line_ids`).
* **Ausencias aprobadas** de la app Vacaciones que caen en el periodo del
  recibo, en cuatro columnas: vacaciones, incapacidad (`LEAVE1000/1100/1200`),
  permiso con goce y permiso sin goce (`LEAVE90` o tipo sin goce), igual que la
  lista semanal. Completa dentro del periodo cuenta sus días de Odoo; si cruza
  el corte, los días naturales que caen dentro (`dias_en_periodo`).
* **Entradas del recibo**: primero las incidencias (`FALTAS`, `HE_DOBLE`,
  `H_SENCILLA`, `DOM`, `FESTIVO`, `HE_DIAS`) y luego las demás por nombre
  (préstamos, vales, prima vacacional…), con el valor capturado.

El Excel trae además la hoja **Ausencias** con cada ausencia (fechas, días,
días en el periodo y estado; las que están por aprobar salen marcadas «no
suma»). El PDF muestra solo las columnas que tienen algo. Los retardos salen
del checador y solo están en la lista semanal.

### 39. Revisión de contratos contra la ley (1.42.0)

Nómina → Reportes NOI → **Revisión de contratos**. Se escoge una fecha (y, si
se quiere, qué revisiones correr) y la pantalla lista cada contrato que no
cumple, con lo que tiene, lo que debería tener y un botón **Abrir contrato**.
**No cambia ningún contrato**: RH revisa y, si procede, crea una versión nueva
del contrato con la fecha del cambio.

Revisiones de hoy (`models/revision_contratos.py`):

| Revisión | Contra qué |
|---|---|
| Salario debajo del mínimo | `l10n_mx_daily_min_wage` (Mexico: Daily Minimum Wage) vigente a la fecha; proporcional si la tasa de tiempo es menor a 1 |
| SDI menor al que corresponde | salario diario (o el mínimo) × factor de integración del año de servicio |
| Jornada arriba del máximo legal | horas por semana del horario contra `quimibond_nomina.jornada_max_semanal` (48 por omisión) |
| Contrato vencido | fin de contrato anterior a la fecha |
| Datos para timbrar | tipo de contrato con clave SAT, régimen, jornada, registro patronal, NSS, CURP, RFC, referencia |

Para un cambio de ley: primero se carga el parámetro nuevo con su fecha
(Nómina → Configuración → Parámetros de reglas, p. ej. el salario mínimo 2027
desde el 1-ene) o se cambia el parámetro del sistema (jornada máxima), y luego
se revisa a esa fecha. Si la ley trae algo que no se revisa hoy, se agrega una
función con `@revision(...)` en ese archivo y aparece sola en la pantalla.

### 40. Créditos Infonavit y FONACOT en la versión nueva del contrato (1.44.0)

En Odoo 19 los créditos cuelgan de la **versión** del contrato (`hr.version`)
y un aumento de sueldo es una versión nueva: Odoo la crea copiando la vigente
con `copy_data()`, que no copiaba los créditos. La versión nueva nacía sin
Infonavit ni FONACOT y el recibo dejaba de retener (pregunta de Jose,
8-dic-2026). Desde 1.44.0 (`models/creditos.py`) la copia lleva los créditos
**en progreso**, con todos sus datos (cuota, inicio y fin del descuento); los
cerrados se quedan en la versión vieja. Cada versión tiene su propia ficha:
la vieja conserva su historial y cerrar el crédito en la nueva no la toca.

**Terminar un crédito** (ya pagado, o aviso de suspensión): no se borra, se
pone **Estado = Cerrado** en la ficha del crédito (pestaña de nómina del
empleado). Deja de retener desde el siguiente recibo que se calcule. En
Infonavit también se puede poner **Fin del descuento** (1.44.0): los recibos
que empiezan después de esa fecha ya no lo cobran. Sirve para un cambio de
cuota con fecha: la ficha vieja con fin al último día y la nueva con inicio al
día siguiente.

### 41. «Cómo checa»: solo entrada y no checa (1.45.0, con qb_checador 1.10.0)

Jose, 8-dic-2026: los vendedores de Ciruelos solo checan entrada y hay quien no
checa nunca (Verónica Luna). La ficha del empleado trae **Cómo checa** (de
`qb_checador`). En la lista de incidencias: con **Solo entrada** cuenta su
primera checada de cada día más una salida al cumplir su jornada, así el día
cuenta trabajado y el que no checó es falta, pero sin salidas antes ni tiempo
extra; con **No checa** se paga su horario, sin faltas, retardos ni extra por
checador (las faltas van como ausencias). Hoy esas personas son quincenales
(C-), que no entran a la lista semanal; la regla queda lista para quien sí.

### 42. Turnos editables (1.45.0)

Jose, 8-dic-2026: el turno 7 de Ciruelos estaba mal (09:00 a 16:00; es de 08:00
a 18:30, lunes a viernes) y quiere editar los turnos él. Nuevo catálogo
**Nómina → Incidencias → Turnos** (`qb.nomina.turno`, `models/turno_catalogo.py`):
número, descripción y un renglón por día (entrada y horas, la comida dentro;
la salida se calcula), más las reglas que antes eran constantes del código:
días que le tocan (turno 3: 4 de 5), HE fijas (turno 4: 6 si completa el
jueves), prima dominical solo con el domingo completo (5 y 6) y «solo si RH lo
asigna» (7). Los siete de fábrica se crean con `data/turnos.xml` (`noupdate`,
el 7 ya corregido). Los campos de turno (ficha, cuadrilla, renglón de la
lista) toman sus opciones del catálogo, así que un turno nuevo se puede
asignar sin versión nueva. La lista carga el catálogo antes de calcular
(`incidencias_calculo.usar_turnos`); el cambio cuenta desde la siguiente vez
que se genere.

### 43. Lista de incidencias quincenal en el mismo menú (1.45.0)

Jose (8-dic-2026) quiere la quincenal igual que la semanal, no solo un reporte.
La lista (`qb.nomina.incidencias`) trae el campo **Nómina**: Semanal, Quincenal
Toluca o Quincenal CDMX. Menú Nómina → Incidencias → Listas (semanal y
quincenal); el menú «Lista quincenal (por lote)» de 1.41.0 se quitó (el reporte
sigue en Reportes NOI).

* **Periodo**: semanal de lunes a domingo; quincenal del 1 al 15 o del 16 a fin
  de mes (la fecha se ajusta sola). La quincenal no tiene corte de miércoles
  ni pendientes del periodo anterior: el corte por omisión es el último día. Desde 1.53.0 las incidencias van desfasadas (sección 50).
* **Quién**: la versión vigente al último día del periodo, no semanal y con la
  nómina de su referencia (`Q-` Toluca, `C-` CDMX; sin prefijo, la periodicidad).
* **Cálculo** (`_calcular_periodo`): las mismas reglas del checador
  (`calcular_semana`, con «Cómo checa» y los turnos editables), semana por
  semana de las que tocan el periodo, con el contrato recortado a las fechas
  del periodo, y sumadas. Los topes (9 HE dobles, 12 h de prima dominical) son
  por semana; una semana partida entre dos quincenas los aplica a cada parte.
  En lugar de las columnas Lu–Do, el renglón trae **Días con incidencia**
  (`13 falta, 20 F, 24 I`).
* **Pasar a recibos** igual que la semanal; si la lista no tiene corrida, la
  crea quincenal (`bi-weekly`).
* **Por persona**: cada renglón trae Nómina, Periodicidad (semanal o
  quincenal) y Sede (Toluca o México, `C-`), con filtros y agrupar por.
  El premio de asistencia del mes sigue leyendo solo las listas semanales.

### 44. Préstamos internos a los trabajadores (1.46.0)

Pedido de Jose (8-dic-2026): llevar en Odoo los préstamos de la empresa a los
trabajadores, por acumulación de monto. Nómina → Incidencias → **Préstamos a
trabajadores** (`qb.nomina.prestamo`, `models/prestamos.py`). Por préstamo:
trabajador, monto, **descuento por nómina**, **cada cuánto** (cada nómina,
cada N nóminas, primera o última nómina del mes) y **descontar desde**. El
préstamo cuelga del trabajador, no de la versión del contrato, así que un
aumento no lo toca.

* La regla `PRESTAMO` (id 493 en «Paga regular») debe llamar a
  `result = -payslip._qb_prestamo_retencion()`. Si el recibo trae la entrada
  `PRESTAMO`, manda esa (aunque sea 0, para saltar una nómina). Si no, se suma
  el descuento de las propiedades del contrato (`prestamo_por_periodo`, el
  control viejo) más lo que toca de cada préstamo activo, sin pasarse del saldo.
* Cuando el recibo pasa a **Validado o Pagado**, lo retenido en `PRESTAMO` se
  registra como **abono** del préstamo (del más viejo al más nuevo). Al llegar
  al monto, el préstamo queda **Cerrado** solo y ya no se descuenta. Si el
  recibo vuelve a borrador o se cancela, su abono se borra y el préstamo se
  reabre. Los recibos en borrador (corridas piloto) no bajan el saldo.
* Abonos a mano (pago en efectivo) en la pestaña Abonos. **Pausar** detiene el
  descuento; **Cerrar** lo termina aunque tenga saldo. Un préstamo con abonos
  no se borra: se cierra o se archiva.
* Lógica de periodos con pytest puro en `tests_puros/nomina/test_prestamos.py`.

### 45. Salario diario en el contrato y «Fondo de ahorros» oculto (1.47.0; en producción como 1.40.2)

Pedido de Jose (8-dic-2026). El contrato muestra **Salario diario**
(`qb_salario_diario`, calculado, no se guarda) junto al sueldo, con los mismos
divisores que las reglas BASIC y DESC_FALTAS: semanal sueldo ÷ 7, quincenal
sueldo ÷ 15.2083 a 2 decimales (como NOI). Ninguna regla lo lee.

El campo «Fondo de ahorros» de la localización (`l10n_mx_savings_fund`, monto
fijo mensual) se oculta en la ficha del empleado y en la plantilla de
contrato: lo leen solo las reglas estándar `SAVINGS_FUND_*`, que corren si es
mayor que cero. El fondo de Quimibond lo calculan FAP/FAE/FA_EMPRESA (6.5 %
planta semanal, tipo de estructura 10; 5 % los demás; sin fondo con la
etiqueta «SIN FONDO DE AHORRO»). Capturarlo pagaría el fondo dos veces.

El campo de Studio «SD» (`x_studio_sd`, del empleado) es captura manual y no
coincide con el sueldo en varios casos; no lo usa la nómina.


### 46. Prima vacacional en el aniversario, también para la planta (1.48.0)

Hasta 1.47.0 las reglas `PVAC_EXEMPT` (467) y `PVAC_TAX` (468) pagaban la
prima sola en la quincena del aniversario de ingreso **solo a los
quincenales**; a la planta semanal RH la capturaba a mano (entrada «Prima
vacacional», `PRIMA_VAC`, importe). Jose, 8-dic-2026: en planta también se
paga por aniversario. Desde 1.48.0 (`models/prima_vacacional.py`) el cálculo
vive en `payslip._qb_prima_vac_monto()` y sirve a las dos nóminas:

- **Capturada manda.** Si el recibo trae la entrada «Prima vacacional», se
  paga lo capturado; si se captura en **0**, no se paga (caso especial).
- **Automática** en el periodo (semana o quincena) que contiene el
  aniversario: días de vacaciones de la LFT por los años cumplidos
  (`dias_vacaciones_lft`: 12, 14, 16, 18, 20, luego 22 + 2 cada 5 años) ×
  salario diario (sueldo / 7 la semanal, / 15.2083 la quincenal) × tasa de
  prima del contrato (`l10n_mx_holiday_bonus_rate`, 41 % planta y 25 %
  quincenales; en pantalla dice «Tasa de Aguinaldo»). La semana que cruza el
  año revisa el aniversario en los dos años.
- **Sin doble pago.** No se paga sola si el trabajador ya tiene prima en un
  recibo validado o pagado de los 300 días anteriores (RH la adelantó).

Reglas de la base (bajo el centinela: aceptar el cambio después de editarlas).

`PVAC_EXEMPT` (467), condición:

```python
result = payslip._qb_prima_vac_monto() > 0
```

Fórmula:

```python
# Prima vacacional: exenta hasta 15 UMA (LISR art. 93 fracc. XIV).
# Monto (quimibond_nomina 1.48.0, README seccion 46): la entrada PRIMA_VAC capturada manda
# (en 0 no se paga); si no hay, automatica en el periodo del aniversario de ingreso, planta y
# quincenales: dias LFT x salario diario x tasa del contrato (41% / 25%).
tope = 15 * payslip._rule_parameter('l10n_mx_uma')['daily']
result = min(payslip._qb_prima_vac_monto(), tope)
```

`PVAC_TAX` (468), condición igual; fórmula:

```python
# Excedente GRAVADO de la prima vacacional: lo que rebasa 15 UMA (LISR art. 93 fracc. XIV).
# Mismo monto que PVAC_EXEMPT (quimibond_nomina 1.48.0, README seccion 46).
# El ISR de este excedente va por el art. 174 del reglamento, como NOI (regla ISR, 1.15.0).
tope = 15 * payslip._rule_parameter('l10n_mx_uma')['daily']
result = max(payslip._qb_prima_vac_monto() - tope, 0)
```

### 47. Salario diario editable (1.49.0)

Pedido de Jose (8-dic-2026): se captura el salario diario y el sueldo del
periodo se calcula solo: semanal SD × 7, quincenal SD × 15.2083 a 2 decimales
(así guarda NOI la quincena). También al revés: si se captura el sueldo, el
salario diario se calcula (sección 45). La ida y vuelta es exacta al centavo.
En la ficha del empleado el campo se calcula del sueldo del empleado (no es
relacionado) para que el sueldo cambie en pantalla al capturarlo. Un aumento
sigue siendo una versión nueva del contrato.

### 48. SDI del bimestre automático y con excedentes (1.50.0)

Pregunta de Jose (8-dic-2026): cómo se actualiza el SDI cada bimestre y si se
calcula solo. «SDI del bimestre» (sección 10) ya calculaba, pero había que
abrirlo a mano, se perdía al cerrarlo y no cuadraba con la hoja de RH. Desde
1.50.0:

* **Se guarda y se calcula solo.** `qb.nomina.imss.sdi.bimestre` es un
  registro con historial y actividades (Nómina → IMSS → SDI del bimestre). La
  tarea «SDI del bimestre (calcular y avisar a RH)» corre a diario y el día 5
  o después de enero, marzo, mayo, julio, septiembre y noviembre calcula el
  bimestre que cerró (en enero, el 6.º del año anterior) si no existe, y le
  deja una actividad a los usuarios de
  `quimibond_nomina.sdi_bimestre_responsables` (ids separados por coma; vacío:
  los administradores de Nómina). **No aplica**: RH revisa, desmarca lo que no
  proceda y oprime «Aplicar», que escribe el SDI y crea las modificaciones 07.
* **Igual que la hoja de RH** «MOD SALARIAL VARIABLES 5o BIMESTRE 2026»
  (pruebas en `tests_puros/nomina/test_sdi_bimestral.py`, al centavo con
  Genaro Gerónimo S-1 772.59, Daniel Ramírez S-3 608.12 con incapacidad y
  Flores Vázquez Q-4 536.26):
  * SD como NOI (quincenal ÷ 15.2083; antes ÷ 15, también en la Revisión de
    contratos).
  * Factor **por contrato y sin redondear**: días de aguinaldo del tipo de
    estructura (25 planta semanal, 16 quincenales) y prima vacacional del
    contrato (41 % / 25 %). Antes era 16 días y 25 % para todos, lo que daba
    el SDI de la planta semanal bajo.
  * Recibos con más de la mitad de sus días en el bimestre (la semana del
    31-ago al 6-sep cuenta en septiembre-octubre).
  * Días naturales del bimestre dentro del contrato menos incapacidades del
    IMSS (antes, la suma de `DIAS_IMSS`).
  * Variables por omisión: además, `H_SENC` (otras percepciones: horas
    sencillas arriba de 9) y `RETRO_SUELDO`.
* **Excedentes (LSS art. 27).** Premios de asistencia y puntualidad
  (`quimibond_nomina.sdi_premios_codigos`, `PA,PP`) arriba del 10 % del SDI
  vigente por los días del bimestre, cada uno por separado, y despensa
  (`quimibond_nomina.sdi_despensa_codigos`, `TAX_MEAL_VOUCH,NO_TAX_MEAL_VOUCHER`)
  arriba del 40 % de la UMA diaria por día. Salen en columnas propias.

**1.50.1:** el campo `name` del SDI del bimestre se llama «Periodo» (tenía la misma etiqueta «Bimestre» que el campo `bimestre` y Odoo lo marcaba en el registro).

**1.50.2 (primera corrida en producción, 8-dic):** el SDI del bimestre toma un recibo por periodo y
estructura (el más reciente): en las pilotos la Quincena 18 Toluca está en dos lotes y duplicaba
variables y premios (con eso Flores Vázquez Q-4 queda en 536.26 como RH). La Revisión de contratos
usa el factor sin redondear (los avisos de 1 a 5 centavos eran del redondeo a 4 decimales) y topa el
SDI esperado a 25 UMA.

### 49. Bajas y finiquitos (1.51.0)

Pedido de Jose (8-dic-2026): un lugar en Nómina para las bajas de personal y las negociaciones
de salida que calcule todo solo. **Nómina → Incidencias → Bajas y finiquitos**
(`qb.nomina.baja`, `models/baja.py`; cálculo puro en `models/baja_calculo.py`, pruebas en
`tests_puros/nomina/test_baja_calculo.py` con el finiquito de Oscar González de RH).

* **La baja** lleva trabajador, contrato, fecha de baja y causa (renuncia, mutuo
  consentimiento, despido sin causa, despido justificado, fin de contrato, fallecimiento).
  Propone, editables: días de sueldo pendientes (del día siguiente al último recibo normal;
  en la quincenal 15.2083 − días no trabajados, como NOI), vacaciones del año de servicio en
  curso (días LFT × días desde el aniversario ÷ 365) menos las tomadas (ausencias `LEAVE120`
  aprobadas desde el aniversario), prima sobre los días completos (la de las tomadas no se ha
  pagado), aguinaldo proporcional con los días del grupo, prima de antigüedad (12 días por año
  topados a 2 salarios mínimos; en renuncia y mutuo acuerdo solo con 15 años), indemnización
  legal (despido sin causa: 90 días + 20 por año proporcionales, apagable) a salario integrado
  con premios o al SDI del IMSS, fondo de ahorro acumulado (FAP + FAE de los recibos normales
  del año; lo de NOI hay que corregirlo a mano) y préstamos internos con saldo.
* **«Calcular»** crea (o reusa) el recibo de la estructura «Finiquito y liquidación» en
  **borrador** y lo calcula tres veces: irrenunciable, legal completo y, si se capturó el
  **neto acordado**, negociado (busca por secante el importe de `FIN_INDEM` que da ese neto,
  con el ISR de separación de la regla `ISR_SEP`). Guarda percepciones, deducciones y neto de
  cada escenario, el desglose por concepto y el % del negociado contra lo legal; el recibo queda
  con el escenario elegido. Si el neto acordado es menor que el irrenunciable, avisa y no
  calcula. **Nunca valida ni timbra.**
* **Estructura de finiquito.** Al instalar/actualizar (y antes de calcular) se agregan a la
  estructura 11 solo las piezas que faltan: entrada `FIN_FONDO`, copias de `PA`, `PP`, `FAP`,
  `FAE` y `FA_EMPRESA` de «Paga regular» (premios y fondo sobre el sueldo pendiente, como el
  finiquito de NOI) y la regla `FONDO_FIN` (copia de `FAP` con fórmula nueva: `FIN_FONDO` + FAP
  + FAE del recibo, exenta). No cambia ninguna regla que ya exista. Las reglas 480/481 pagan la
  prima al 25 %; con otra tasa (planta, 41 %) la baja ajusta los días de `FIN_PVAC`.
* **Convenio** (PDF): renuncia voluntaria con recibo de finiquito, o convenio de terminación
  por mutuo consentimiento (arts. 33 y 53-I LFT) para ratificar ante el Centro de Conciliación,
  con el desglose del escenario del recibo. Es un borrador para revisión.
* **Pendientes**: fecha límite del aviso de baja al IMSS (5 días hábiles, LSS art. 15),
  «Capturar baja en el contrato» (fin del contrato = fecha de baja, de ahí la toman IMSS,
  Infonavit y SUA/IDSE, y deja una actividad para el IDSE), convenio ratificado y «Marcar
  pagado» (solo con el recibo ya validado: abona a los préstamos lo que descontó el finiquito
  y se cierran solos).

**1.51.1:** si a la base le falta alguna entrada `FIN_*` del finiquito (en `main` faltaba `FIN_PVAC`, que
solo existía en producción), se crea al actualizar en lugar de detener la baja con «Faltan tipos de entrada».
Prueba en main (recibo 5832, Oscar con baja 11-dic): sueldo, premios, vacaciones, aguinaldo y fondo de
ahorro a 1–3 centavos del finiquito de RH.

**1.57.0 (9-dic-2026, respuesta de Lorena y OK de Jose):**
* El pago adicional de una salida negociada va por default como **gratificación** (entrada
  `FIN_GRATIF`, regla `GRATIF_FIN` de la estructura 11: prestación gravada, concepto P038 «Otros
  ingresos por salarios», cuenta 501.06.28), por recomendación del abogado y como lo paga NOI.
  El campo «Pago adicional como» permite volver a indemnización (exenta hasta 90 UMA por año y con
  ISR de separación). La indemnización legal (despido sin causa) sigue en `FIN_INDEM`. La regla se
  crea solo si falta (en producción se creó a mano el 9-dic, id 541).
* El aviso de baja al IMSS vence a los 5 días hábiles **contando el día de la baja** (baja viernes
  11-dic → jueves 17-dic), como lo cuenta RH.
* Regla `ISR` (487) de la estructura 11, editada en producción el 9-dic con OK de Jose: sin recibo
  normal en el periodo, el finiquito hace siempre el ajuste mensual (es la última nómina del mes del
  trabajador) y el aguinaldo y la prima gravados entran al gravable del mes, como NOI. Oscar: ISR
  10,155.19 contra 10,155.23 de NOI, neto 64,634.67 contra 64,634.74; Reyes e Ivi sin cambio.
  Respaldo de la fórmula anterior en los archivos del proyecto (`nomina/reglas/`).

### 50. Quincenal con incidencias desfasadas (1.53.0)

RH (10-dic-2026): en NOI la quincenal también va desfasada, como la semanal con su corte
de miércoles. La quincena se paga completa (del 1 al 15 o del 16 a fin de mes) y las
incidencias del checador (faltas, retardos, tiempo extra, prima dominical, festivos) se
cuentan **del 23 del mes anterior al 7** (quincena del 1 al 15) y **del 8 al 22** (quincena
del 16). Pago del 15 de diciembre de 2026: del 23 de noviembre al 7 de diciembre.

* Campo **Incidencias desde** (`desde`) y el **Corte** (último día) en la lista quincenal,
  editables en borrador. Por omisión salen del parámetro
  `quimibond_nomina.incidencias_corte_quincenal` (día de corte de la primera quincena, 7 si
  no está; la segunda es 15 días después). Con 15 no hay desfase.
* `_calcular_periodo` corre las reglas semana por semana de «Incidencias desde» al corte; la
  columna «Días con incidencia» lleva el mes (`25/11 falta, 03/12 I`).
* Si se genera antes de que termine el corte, los días que faltan salen proyectados sin
  faltas y el mensaje del chatter pide volver a generarla.
* Quién sale en la lista y la corrida siguen siendo los del periodo de pago (1–15 / 16–fin).
  Las ausencias de la app Vacaciones (incapacidad, vacaciones, sin goce) las sigue
  descontando el recibo por sus fechas; a la lista solo pasan FALTAS, HE, DOM y FESTIVO.
* `migrations/19.0.1.53.0`: las listas existentes reciben su «Incidencias desde» y las
  quincenales no pasadas a recibos, el corte nuevo.

**1.53.1:** la migración escribe por SQL. En producción la del 1.53.0 falló (10-dic-2026): hay listas
semanales viejas con el corte fuera de su semana y el `write` de «Incidencias desde» disparaba la
validación del corte.

### 51. Vales de despensa a varios trabajadores y Referencia por número (1.54.0)

Lorena (10-dic-2026, semana 51): en NOI los vales se cargan en «Movimientos a la nómina»
(«Per/Ded a varios trabajadores» o importando su plantilla); en Odoo solo se podían
capturar recibo por recibo.

* Columna **Vales de despensa** (`vales`) en el renglón de la lista de incidencias, editable
  hasta que se pasa a recibos. «Pasar a recibos» la escribe en la entrada `VALES` del recibo
  (la suma la regla `MEAL_VOUCHER_PERIOD`). En cero, la lista no toca los vales que ya tenga el
  recibo (se siguen pudiendo capturar ahí). Volver a generar desde el checador no la borra.
* Botón **Vales de despensa** en la lista (`qb.nomina.incidencias.importar`): importa la
  plantilla de NOI tal cual (.xls, .xlsx o CSV; «Clave trabajador» sin prefijo, `P` 14, «Monto
  o fórmula»; el prefijo S-/Q-/C- lo pone la nómina de la lista) o pone el mismo importe a
  todos. Una clave que no está en la lista detiene la carga sin cambiar nada; otros conceptos
  distintos de P014 se anotan en el chatter y no se cargan. Lectura en `models/movimientos_noi.py`
  (Python puro, pruebas en `tests_puros/nomina/test_movimientos_noi.py`).
* La lista se ordena por **Referencia numérica** (S-1, S-2… y no S-1, S-111, S-12): campo
  guardado `registro_orden` (`S-000002`) y `_order_field_to_sql` que lo usa también al dar clic
  en la columna «Referencia» de «Por persona». Dentro de la ficha de la lista el orden inicial es
  el numérico; el clic en el encabezado de esa tabla lo ordena el navegador por texto.

### 52. Asistencias capturadas a mano y «Turno fijo» en la lista de incidencias (1.56.0)

Dos casos de RH en la quincenal de Toluca del 23-nov al 7-dic de 2026 (Jose, 11-dic):

* **Asistencias capturadas a mano.** La lista solo leía las checadas del reloj (`qb.checada`). Si alguien
  olvidaba checar y RH le capturaba la asistencia en Asistencias, seguía saliendo con falta (Q-126, lunes 23).
  Ahora `_marcas` suma la entrada de las asistencias que no abrió el checador (`in_mode != 'checador'`) y la
  salida que no cerró el checador ni el cierre en cero (`out_mode` fuera de `checador`/`technical`, más de un
  minuto después de la entrada). Una hora a menos de 2 minutos de una checada no se repite.
* **«Turno fijo» manda el turno de RH.** El checador reconoce el turno de cada semana y ganaba aunque RH
  tuviera a la persona en otro. Q-91 checó dos jornadas de 12 h esa semana, se midió en el turno 3 (4 de 5
  días) y de sus dos faltas solo contaba una. Con «Turno fijo» en la ficha la semana se mide con el turno de
  RH y queda la nota «el checador lo veía en el …». Sin la casilla todo sigue igual.
