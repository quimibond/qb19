# qb_cierre_anual — póliza de cierre fuera del estado de resultados

**Qué hace.** El estado de resultados, el balance general y el resumen ejecutivo
de Odoo (`account_reports`) dejan fuera las pólizas marcadas «Asiento de cierre
para el Mes 13» (`l10n_mx_closing_move`) **fechadas en el ejercicio que muestra
cada columna**. Las de ejercicios anteriores se quedan: ya pasaron ese resultado
a capital (304).

Es la misma regla con la que la localización mexicana arma la balanza de
comprobación (`l10n_mx_reports_closing`): la balanza normal no trae la póliza de
cierre del año y la balanza del «Mes 13» trae solo esa póliza en Debe y Haber.
El módulo no toca renglones ni fórmulas de los reportes: agrega la regla al
`forced_domain` de cada columna en `get_options` (`models/account_report.py`;
la regla, sin Odoo, en `models/regla.py`).

| Columna | Fecha que decide el ejercicio |
|---|---|
| Rango (estado de resultados, resumen ejecutivo) | inicio del rango: de 2024 a 2025 quedan fuera los dos cierres |
| Saldo a una fecha (balance general) | el corte |

## Por qué

- Quimibond cierra cada año con una póliza en el diario MES13 que cancela todas
  las cuentas de resultados contra 305.02.001 y la marca para el mes 13. Así lo
  espera la balanza del mes 13 de Odoo México.
- El estado de resultados nativo no conoce esa marca: con la póliza, la utilidad
  del año sale en cero (probado en `main` el 3-dic-2026: 2024 y 2025 en 0).
- El arreglo que había (el 4-may-2026) fue escribir
  `move_id.l10n_mx_closing_move = False` a mano en las seis fórmulas del estado
  de resultados. Una actualización de `account_reports` reescribe esas fórmulas
  (sus registros no son `noupdate`) y el filtro se pierde sin aviso.

## Comprobación (base `main`, 3-dic-2026)

Con la regla de este módulo aplicada a mano en las opciones del reporte:

| | 2024 | 2025 |
|---|---:|---:|
| Utilidad neta del estado de resultados | 1,502,317.62 | −3,442,250.36 |
| Ganancias del año en el balance general | 1,502,317.62 | −3,442,250.36 |
| Ganancias netas del resumen ejecutivo | 1,502,317.62 | −3,442,250.36 |
| Total de capital | 86,598,376.16 | 83,156,125.80 |

Las mismas cifras que producción con el filtro a mano.

## Instalación (solo con aprobación de Jose)

1. Instalar el módulo.
2. `odoo-update account_reports` para regresar las seis fórmulas a nativo (quita
   el filtro a mano; ya no hace falta).
3. Verificar el estado de resultados de 2024 y 2025 contra la tabla de arriba.

Pruebas: puras en `tests_puros/cierre_anual` (corren en CI); de Odoo con
`--test-tags qb_cierre_anual` en el shell de Odoo.sh (Enterprise: el CI no las
corre).

## Regla de operación

Solo la póliza que **cancela** resultados lleva la marca del mes 13. Un ajuste
real de cierre (provisión de ISR, PTU, ajuste de inventario) va sin marca y con
fecha 31 de diciembre: si lleva la marca, este módulo lo saca del estado de
resultados.
