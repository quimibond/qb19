<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `quality.point`

Modelo de otra app que el SGI extiende.

Archivos: `addons/quimibond_sgi/models/sgi_control_plan.py`.

## Campos (19)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `sgi_characteristic` | Char | Característica | Característica de la Master Spec del cliente. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:37` |
| `sgi_control_plan_id` | Many2one | Plan de control | Plan de control al que pertenece este punto de control de calidad. |  | `sgi.control.plan` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:11` |
| `sgi_cp_char_type` | Selection | Característica de producto o proceso | En el formato AIAG la característica va en la columna Producto o en la columna Proceso. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:71` |
| `sgi_cp_control_method` | Char | Método de control | Registro con el que se controla (p. ej. «Libro de Inspección, carta X-R»). |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:91` |
| `sgi_cp_frequency` | Char | Frecuencia de muestreo | Cada cuánto se mide (p. ej. «rollo 1 y luego cada 2 rollos»). Vacío: se imprime la frecuencia de control del punto. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:87` |
| `sgi_cp_machine` | Char | Máquina, dispositivo o herramental | Máquina, dispositivo, plantilla o herramienta de manufactura. Vacío: se imprime el centro de trabajo del paso. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:67` |
| `sgi_cp_operation` | Char | Nombre del proceso u operación | Descripción de la operación (AIAG: Process Name/Operation Description). Vacío: se imprime el paso de la ruta o el tipo de operación del punto. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:63` |
| `sgi_cp_operation_no` | Char | Núm. de parte o proceso | Número de la operación en el diagrama de flujo (AIAG: Part/Process Number). Ordena el plan. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:60` |
| `sgi_cp_reaction_owner` | Char | Responsable de la reacción | Puesto que ejecuta el plan de reacción. Vacío: se imprime el responsable del punto. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:94` |
| `sgi_cp_sample_size` | Char | Tamaño de muestra | Cuántas piezas o rollos se miden (p. ej. «1 m por rollo»). Vacío: con frecuencia «Todos» se imprime 100 %, con «Aleatoria» el porcentaje. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:83` |
| `sgi_cp_spec` | Char | Especificación y tolerancia | Especificación de producto o proceso con su tolerancia, como la da el cliente o la ficha. Vacío: se imprimen la norma y las tolerancias del punto. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:76` |
| `sgi_cp_technique` | Char | Técnica de evaluación o medición | Cómo se mide. Vacío: se imprime el equipo de medición o el tipo de prueba. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:80` |
| `sgi_cpk_target` | Float | Cpk objetivo | Cpk objetivo sugerido: 1.33 para F, 1.67 para R/S. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:48` |
| `sgi_criticality` | Selection | Criticidad (F/R/S) | Esquema de criticidad tipo Continental: F=Función, R=Regulación, S=Seguridad. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:39` |
| `sgi_equipment_id` | Many2one | Equipo de medición | Instrumento con el que se mide esta característica. Su calibración se verifica al registrar la inspección (IATF 7.1.5.2.1). |  | `maintenance.equipment` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:51` |
| `sgi_in_coa` | Boolean | Aparece en el Certificado de Calidad | Si está marcado, esta característica se imprime en el Certificado de Conformidad (CoA) del lote. |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:45` |
| `sgi_reaction_plan` | Text | Plan de reacción |  |  |  |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:50` |
| `sgi_replaced_document_count` | Integer | # Formatos sustituidos |  |  |  | compute `_compute_sgi_replaced_document_count`, sin guardar |  | `addons/quimibond_sgi/models/sgi_control_plan.py:20` |
| `sgi_replaced_document_ids` | One2many | Formatos que sustituye |  |  | `documents.document` |  |  | `addons/quimibond_sgi/models/sgi_control_plan.py:17` |

## Métodos públicos (1)

| Método | Qué hace (docstring) |
|---|---|
| `action_sgi_open_replaced_documents` | — |
