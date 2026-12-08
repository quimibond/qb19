# Cotizar desde el CRM (`qb_crm_cotizacion`)

En la oportunidad, **Nueva cotización** ya no abre un pedido de venta. Abre un
asistente que pregunta qué se cotiza:

| Respuesta | Lleva a |
|---|---|
| **Producto de línea** (ya existe en Odoo) | Cotizador (`qb_cotizador`), formulario nuevo con cliente, producto y vendedor de la oportunidad |
| **Producto nuevo (desarrollo)** | Proyectos: crea el proyecto desde la plantilla elegida (Diseño y Desarrollo Entretelas o TAC) y lo abre |

- Si la oportunidad no tiene cliente, el asistente lo pide y se lo pone.
- Con el SGI instalado el proyecto nace como desarrollo de producto (C1):
  origen cliente, producto pedido, fecha de solicitud, equipo, vendedor y
  contacto. Si solo hay una plantilla de desarrollo, se propone sola.
- La oportunidad muestra **Cotizaciones** (del cotizador) y **Desarrollos**
  en botones inteligentes; el contador nativo de pedidos en borrador solo
  aparece si hay alguno.
- La cotización y el proyecto muestran su oportunidad. Al ganar una
  cotización, el pedido queda en la oportunidad (botón nativo «Órdenes»).

Depende de `sale_crm`, `project` y `qb_cotizador` (todo Community: corre en el CI).
