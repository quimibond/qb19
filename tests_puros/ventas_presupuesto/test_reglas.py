# -*- coding: utf-8 -*-
"""Reglas después del release (Jose, 19-nov-2026): semanas congeladas, embarques cada N semanas y
redondeo a rollos. Datos inventados."""
import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(__file__))
from release_loader import load  # noqa: E402

reglas = load('reglas')
HOY = date(2026, 11, 16)  # lunes


def w(n):
    return HOY + timedelta(weeks=n)


def test_sin_reglas_queda_como_lo_pide_el_cliente():
    pide = {w(0): 100.0, w(1): 200.0}
    result, notes = reglas.aplicar_reglas(pide, {}, HOY)
    assert result == pide
    assert notes == {}


def test_aumento_en_congeladas_pasa_a_la_semana_4():
    pide = {w(0): 100.0, w(1): 300.0, w(2): 100.0, w(3): 50.0, w(4): 80.0}
    prog = {w(0): 100.0, w(1): 200.0, w(2): 100.0}
    result, notes = reglas.aplicar_reglas(pide, prog, HOY, congeladas=3)
    assert [result[w(i)] for i in range(5)] == [100.0, 200.0, 100.0, 150.0, 80.0]
    assert "Recibe +100" in notes[w(3)]
    assert "Congelada" in notes[w(1)]


def test_baja_en_congeladas_se_resta_de_la_4_y_la_5():
    pide = {w(0): 0.0, w(1): 0.0, w(2): 100.0, w(3): 50.0, w(4): 200.0}
    prog = {w(0): 100.0, w(1): 100.0, w(2): 100.0}
    result, _notes = reglas.aplicar_reglas(pide, prog, HOY, congeladas=3)
    assert [result[w(i)] for i in range(5)] == [100.0, 100.0, 100.0, 0.0, 50.0]


def test_baja_sin_de_donde_descontar_no_queda_negativa():
    pide = {w(3): 10.0}
    prog = {w(0): 100.0}
    result, notes = reglas.aplicar_reglas(pide, prog, HOY, congeladas=3)
    assert result[w(0)] == 100.0
    assert result[w(3)] == 0.0
    assert "Quedan 90" in notes[w(3)]


def test_congelada_sin_programa_pasa_todo_a_la_4():
    result, _notes = reglas.aplicar_reglas({w(1): 70.0}, {}, HOY, congeladas=3)
    assert result[w(1)] == 0.0
    assert result[w(3)] == 70.0


def test_lo_anterior_a_la_semana_en_curso_no_se_toca():
    result, _notes = reglas.aplicar_reglas({w(-1): 40.0}, {w(-1): 10.0}, HOY, congeladas=3,
                                           redondear=lambda q: reglas.redondear_arriba(q, 500))
    assert result[w(-1)] == 40.0


def test_embarques_cada_4_semanas_desde_una_fecha_fija():
    pide = {w(i): 10.0 for i in range(3, 12)}
    result, notes = reglas.aplicar_reglas(pide, {}, HOY, congeladas=3, agrupar=4, inicio_bloques=w(3))
    assert result[w(3)] == 40.0 and result[w(7)] == 40.0 and result[w(11)] == 10.0
    assert all(result[w(i)] == 0.0 for i in (4, 5, 6, 8, 9, 10))
    assert "Junta" in notes[w(3)]
    # La semana siguiente los bloques no se recorren: siguen anclados en la misma fecha.
    later, _ = reglas.aplicar_reglas(pide, {}, HOY + timedelta(weeks=1), agrupar=4, inicio_bloques=w(3))
    assert later[w(7)] == 40.0


def test_redondeo_hacia_arriba_a_rollos():
    up = lambda q: reglas.redondear_arriba(q, 500)  # noqa: E731
    result, notes = reglas.aplicar_reglas({w(0): 505.0, w(1): 1000.0, w(2): 0.0}, {}, HOY, redondear=up)
    assert result == {w(0): 1000.0, w(1): 1000.0, w(2): 0.0}
    assert "Redondeado de 505 a 1000" in notes[w(0)]


def test_redondear_arriba_tolera_decimales():
    assert reglas.redondear_arriba(1000.0000001, 500) == 1000
    assert reglas.redondear_arriba(1.0, 1000) == 1000
    assert reglas.redondear_arriba(250.0, 0) == 250.0


def test_las_congeladas_no_se_redondean():
    up = lambda q: reglas.redondear_arriba(q, 500)  # noqa: E731
    result, _notes = reglas.aplicar_reglas({w(0): 120.0, w(3): 600.0}, {w(0): 120.0}, HOY, congeladas=3,
                                           redondear=up)
    assert result[w(0)] == 120.0
    assert result[w(3)] == 1000.0


def test_dias_habiles_sin_fines_de_semana():
    # Lunes 23-nov menos 5 hábiles = lunes 16-nov; jueves 26 = jueves 19.
    assert reglas.restar_dias_habiles(date(2026, 11, 23), 5) == date(2026, 11, 16)
    assert reglas.restar_dias_habiles(date(2026, 11, 26), 5) == date(2026, 11, 19)
    # Domingo 22-nov: se cuenta desde el viernes 20 → viernes 13.
    assert reglas.restar_dias_habiles(date(2026, 11, 22), 5) == date(2026, 11, 13)
    # Miércoles 25 menos 2 = lunes 23; menos 3 = viernes 20 (salta el fin de semana).
    assert reglas.restar_dias_habiles(date(2026, 11, 25), 2) == date(2026, 11, 23)
    assert reglas.restar_dias_habiles(date(2026, 11, 25), 3) == date(2026, 11, 20)
    assert reglas.restar_dias_habiles(date(2026, 11, 21), 0) == date(2026, 11, 20)


def test_congelada_con_pedido_se_marca():
    """3.28.0: el programado de una congelada con pedido es lo pedido (lo pone el modelo); la nota lo dice."""
    pide = {w(0): 100.0, w(1): 250.0, w(2): 300.0, w(3): 400.0}
    prog = {w(0): 100.0, w(1): 400.0, w(2): 300.0}
    result, notes = reglas.aplicar_reglas(pide, prog, HOY, congeladas=3, con_pedido={w(1)})
    assert [result[w(i)] for i in range(4)] == [100.0, 400.0, 300.0, 250.0]
    assert notes[w(1)].startswith("Congelada con pedido")


def test_semana_con_pedido_despues_de_las_congeladas():
    """3.29.0: una semana con pedido se queda con lo pedido y la diferencia pasa a la siguiente sin pedido."""
    pide = {w(0): 100.0, w(1): 100.0, w(2): 100.0, w(3): 300.0, w(4): 50.0, w(5): 80.0}
    prog = {w(0): 100.0, w(1): 100.0, w(2): 100.0}
    result, notes = reglas.aplicar_reglas(pide, prog, HOY, congeladas=3, fijas={w(3): 200.0, w(4): 50.0})
    assert [result[w(i)] for i in range(6)] == [100.0, 100.0, 100.0, 200.0, 50.0, 180.0]
    assert "Con pedido" in notes[w(3)]
    assert "Recibe +100" in notes[w(5)]


def test_baja_en_semana_con_pedido_se_descuenta_de_las_siguientes():
    pide = {w(0): 300.0, w(1): 100.0}
    result, notes = reglas.aplicar_reglas(pide, {}, HOY, fijas={w(0): 400.0})
    assert [result[w(0)], result[w(1)]] == [400.0, 0.0]
    assert "Descuenta 100" in notes[w(1)]


# --- Embarques por mes calendario: 3.39.0 (Jose, 1-dic-2026) y la regla de 3.40.0 (7-dic), FXI Juárez ------------

def _ship(fecha):
    """Embarque con 5 días hábiles de adelanto, como FXI Juárez."""
    return reglas.restar_dias_habiles(fecha, 5)


def test_primer_lunes_y_entrega_del_mes():
    assert reglas.primer_lunes(date(2027, 5, 20)) == date(2027, 5, 3)
    assert reglas.primer_lunes(date(2027, 3, 9)) == date(2027, 3, 1)
    assert reglas.entrega_del_mes(date(2027, 5, 1), 1) == date(2027, 4, 26), "último lunes de abril"
    assert reglas.entrega_del_mes(date(2027, 6, 1), 1) == date(2027, 5, 31), "último lunes de mayo"
    assert reglas.entrega_del_mes(date(2027, 3, 1), 1) == date(2027, 2, 22)


def _release_21536(cliente):
    pide = {d - timedelta(weeks=1): float(q) for d, q in cliente.items()}
    fecha = {d - timedelta(weeks=1): d for d in cliente}
    return pide, fecha


def test_caso_real_21536_nt163_mayo_2027():
    """Release 21536 (4-dic), IWD038Q46JNT163 en yardas, fechas de entrega del cliente (lunes). Mayo suma 9,545 yd:
    10,000 yd con rollos de 1,000, entrega el 26 abr y embarque la semana del 19 abr."""
    cliente = {date(2027, 4, 19): 2822, date(2027, 4, 26): 1993, date(2027, 5, 3): 2644, date(2027, 5, 10): 1756,
               date(2027, 5, 17): 1158, date(2027, 5, 24): 1797, date(2027, 5, 31): 2190, date(2027, 6, 7): 1143}
    pide, fecha = _release_21536(cliente)
    entregas = {}
    result, notes = reglas.aplicar_reglas(
        pide, {}, date(2026, 12, 7), congeladas=3, por_mes=1, fecha_cliente=fecha, entregas=entregas,
        embarque=_ship, redondear=lambda q: reglas.redondear_arriba(q, 1000))
    abr19 = date(2027, 4, 19)
    assert result[abr19] == 10000.0
    assert "Redondeado de 9545 a 10000" in notes[abr19]
    assert entregas[abr19] == (date(2027, 4, 26), date(2027, 5, 1))
    # Abril (19 y 26 abr): entrega el 29 mar, embarque el 22 mar. Junio: entrega el 31 may, embarque el 24 may.
    assert result[date(2027, 3, 22)] == 5000.0
    assert result[date(2027, 5, 24)] == 2000.0
    for week in (date(2027, 4, 12), date(2027, 4, 26), date(2027, 5, 3), date(2027, 5, 10), date(2027, 5, 17),
                 date(2027, 5, 31)):
        assert result.get(week, 0.0) == 0.0


def test_caso_real_21536_ng163_junio_2027():
    """IWD038Q46JNG163: junio 2027 pide 16,114 yd (solo el 21 jun): 16,500 yd con rollos de 500, entrega el 31 may
    y embarque la semana del 24 may (antes Odoo la ponía el 21 jun)."""
    cliente = {date(2027, 4, 26): 7196, date(2027, 5, 24): 8180, date(2027, 6, 21): 16114}
    pide, fecha = _release_21536(cliente)
    entregas = {}
    result, _ = reglas.aplicar_reglas(
        pide, {}, date(2026, 12, 7), congeladas=3, por_mes=1, fecha_cliente=fecha, entregas=entregas,
        embarque=_ship, redondear=lambda q: reglas.redondear_arriba(q, 500))
    may24 = date(2027, 5, 24)
    assert result[may24] == 16500.0
    assert entregas[may24] == (date(2027, 5, 31), date(2027, 6, 1))
    assert result[date(2027, 4, 19)] == 8500.0, "mayo (8,180) sale el 19 abr"
    assert result[date(2027, 3, 22)] == 7500.0, "abril (7,196 del 26 abr) sale el 22 mar"
    assert result[date(2027, 6, 14)] == 0.0


def test_el_mes_es_el_de_la_fecha_del_cliente():
    """Una fecha del cliente del 1 de junio en la semana del lunes 31 de mayo es de junio."""
    pide = {date(2027, 5, 24): 10.0}
    fecha = {date(2027, 5, 24): date(2027, 6, 1)}
    entregas = {}
    result, _ = reglas.aplicar_reglas(pide, {}, date(2026, 12, 7), por_mes=1, fecha_cliente=fecha,
                                      entregas=entregas, embarque=_ship)
    assert entregas == {date(2027, 5, 24): (date(2027, 5, 31), date(2027, 6, 1))}
    assert result[date(2027, 5, 24)] == 10.0


def test_por_mes_no_embarca_antes_de_las_congeladas():
    hoy = date(2026, 11, 30)
    pide = {date(2026, 12, 21): 100.0, date(2026, 12, 28): 50.0}
    fecha = {w_: w_ + timedelta(weeks=1) for w_ in pide}  # 28-dic y 4-ene
    result, _ = reglas.aplicar_reglas(pide, {}, hoy, congeladas=3, por_mes=1, fecha_cliente=fecha, embarque=_ship)
    # Diciembre saldría el 16-nov y enero (entrega 28-dic) el 21-dic.
    assert result == {date(2026, 12, 21): 150.0, date(2026, 12, 28): 0.0}


def test_por_mes_sin_fecha_del_cliente_usa_la_diferencia_comun():
    pide = {date(2027, 4, 26): 10.0, date(2027, 5, 3): 20.0, date(2027, 5, 10): 30.0}
    fecha = {date(2027, 4, 26): date(2027, 5, 3), date(2027, 5, 3): date(2027, 5, 10)}
    result, _ = reglas.aplicar_reglas(pide, {}, date(2026, 11, 30), por_mes=1, fecha_cliente=fecha, embarque=_ship)
    assert result[date(2027, 4, 19)] == 60.0
