# -*- coding: utf-8 -*-
from . import calidad_defecto_tela
from . import mrp_inspeccion_restriccion
from . import mrp_tara_producto
from . import mrp_rollo_metraje  # 3.34.0: metraje y empalmes por cliente (tablas P-I01-07 / P-I01-08)
from . import mrp_rollo_bitacora
from . import mrp_rollo_final  # 3.1.0: después de la bitácora (la extiende)
from . import mrp_rollo_tramo  # 3.22.0: tramos quitados a los rollos (los junta un rollo final)
from . import mrp_rollo_acceso  # 3.26.0: empleados con acceso por botón
from . import hr_employee
from . import stock_lot
from . import stock_move  # 3.3.1: la orden de saldos no lanza abastecimiento
from . import mrp_desperdicio_bolsa  # 3.27.0
from . import mrp_production
from . import mrp_production_inspeccion  # 3.1.0: después de mrp_production (llama a su cierre)
from . import mrp_production_liberacion  # 3.20.0: después de la inspección (extiende su cierre y CLASIFICAR)
from . import mrp_operacion_permiso  # 3.35.0: permisos para iniciar, pausar y terminar operaciones
from . import mrp_workorder
from . import res_config_settings
from . import stock_picking  # 3.33.0: escaneo y validación de los traslados de rollos de acabado
