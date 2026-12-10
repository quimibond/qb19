<!-- Generado por tools/sgi_docs.py a partir del código. No editar a mano: correr `python3 tools/sgi_docs.py`. -->

# `sgi.cron.failure`

**Falla de un proceso automático del SGI** (Model). Hereda de: `mail.activity.mixin`, `mail.thread`.

Falla de un proceso automático del SGI: qué proceso, sobre qué registro, con qué error, cuántas veces y desde cuándo. La escribe el motor de crons; se archiva sola cuando el proceso vuelve a correr bien.

Orden: `last_seen desc, id desc`.

Archivos: `addons/quimibond_sgi/models/sgi_cron_failure.py`.

## Campos (11)

| Campo | Tipo | Etiqueta | Ayuda | Req. | Relación | Cálculo | Grupos | Dónde |
|---|---|---|---|---|---|---|---|---|
| `active` | Boolean | Abierta | Se archiva sola cuando el proceso deja de fallar. Si vuelve a fallar, se abre otra vez. |  |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:69` |
| `count` | Integer | Veces | Cuántas veces se ha repetido la falla. |  |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:63` |
| `detail` | Text | Detalle técnico | Traza del último error, para quien lo corrige. |  |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:61` |
| `error` | Char | Error | Tipo y mensaje del último error. |  |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:59` |
| `first_seen` | Datetime | Primera vez | Cuándo falló por primera vez. |  |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:65` |
| `key` | Char | Clave | Identifica la falla: proceso, registro y tipo de error. Una falla que se repite suma a la misma fila. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:50` |
| `last_seen` | Datetime | Última vez | Cuándo falló por última vez. |  |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:67` |
| `name` | Char | Proceso automático | Paso del proceso automático que falló. | sí |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:48` |
| `record_name` | Char | Registro | Nombre del registro con el que falló el proceso. |  |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:57` |
| `res_id` | Integer | Id del registro | Id del registro con el que falló el proceso, si lo hay. |  |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:55` |
| `res_model` | Char | Modelo del registro | Modelo del registro con el que falló el proceso, si lo hay. |  |  |  |  | `addons/quimibond_sgi/models/sgi_cron_failure.py:53` |

## Métodos públicos (2)

| Método | Qué hace (docstring) |
|---|---|
| `action_open_record` | Abre el registro con el que falló el proceso. |
| `cron_failures` | Cron diario: revisa las referencias guardadas, archiva las fallas que ya no se repiten y avisa al Administrador del SGI si queda alguna abierta. |
