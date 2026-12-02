# Remedición del costo 2025 (solo lectura)

`remedir_2025.py` se corre en el Shell de Odoo.sh de producción:

    odoo-bin shell --no-http < remedir_2025.py

Lee movimientos, facturas y el módulo de costeo, imprime el costo remedido de 2025 y termina con `env.cr.rollback()`. No escribe nada.
