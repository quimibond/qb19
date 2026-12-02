# Remedicion del costo de 2025 desde cero. SOLO LECTURA: no escribe nada (rollback al inicio y al final).
# Cada entrada y salida de 2025 en orden de fecha, costo promedio por producto:
#   compras a precio de factura; produccion = consumo + gasto real de fabrica del mes de su centro (todo el gasto,
#   repartido por kg producido); subproductos a su precio de venta; salidas al promedio.
env.cr.rollback()
import builtins, collections, datetime
def print(*a):
    builtins.print(' '.join(str(x) for x in a))
cr = env.cr
Y0, Y1 = datetime.datetime(2025, 1, 1, 6), datetime.datetime(2026, 1, 1, 6)
def mes(d):
    return (d - datetime.timedelta(hours=6)).month
def f(x):
    return '{:,.0f}'.format(x)

# ---------- productos ----------
# Fuera tambien refacciones (se cargan a gasto al comprarse: estan en el gasto de fabrica) y activo fijo (va a 153);
# el empaque si se queda (se compraba a inventario).
# Solo productos almacenables: los no almacenables (agua, mano de obra, energeticos, mantenimiento, refacciones
# de gasto) se cargan a gasto al comprarse y su costo ya esta en el gasto de fabrica del mes.
cr.execute("""SELECT pp.id, pp.default_code, pt.uom_id, COALESCE(pc.complete_name, ''), COALESCE(pt.weight, 0), COALESCE(pt.is_storable, false)
              FROM product_product pp JOIN product_template pt ON pt.id = pp.product_tmpl_id
              LEFT JOIN product_category pc ON pc.id = pt.categ_id""")
P = {}; NOALM = set()
for pid, code, uom, cat, w, alm in cr.fetchall():
    gasto = (cat.startswith('Refacciones y Consumibles') and '/ Empaque' not in cat) or cat.startswith('Activo Fijo')
    if alm and not gasto:
        P[pid] = dict(code=code or str(pid), uom=uom, cat=cat, w=w)
    else:
        NOALM.add(pid)
cr.execute("SELECT id, COALESCE(name->>'es_MX', name->>'en_US') FROM uom_uom")
UN = {i: (n or '').strip().lower() for i, n in cr.fetchall()}
FC = {}; FCX = []
def factor(a, b):
    if a == b or not a or not b:
        return 1.0
    if (a, b) not in FC:
        try:
            FC[(a, b)] = env['uom.uom'].browse(a)._compute_quantity(1.0, env['uom.uom'].browse(b), round=False)
        except Exception:
            FC[(a, b)] = 1.0
            FCX.append((UN.get(a), UN.get(b)))
    return FC[(a, b)]
STD = {}
for p in env['product.product'].with_company(1).with_context(active_test=False).search_read([], ['standard_price']):
    STD[p['id']] = p['standard_price'] or 0.0
cr.execute("SELECT product_id, MAX(kg_por_unidad) FROM qb_costo_unitario WHERE kg_por_unidad > 0 GROUP BY product_id")
KGU = dict(cr.fetchall())
def kgf(p):
    if UN.get(P[p]['uom']) in ('kg', 'kgs', 'kilogramo', 'kilogramos'):
        return 1.0
    if KGU.get(p):
        return KGU[p]
    if P[p]['w']:
        return P[p]['w']
    return None
def es_sub(p):
    return 'Subproducto' in P[p]['cat']
def linea(p):
    c = P[p]['cat']
    for k in ('Tejido Circular / Industrial', 'Tejido Circular / Confección', 'Importado', 'No Tejido', 'Subproducto'):
        if k in c:
            return k
    return c.split(' / ')[0] if c else 'Sin categoria'

# ---------- ubicaciones y tipos ----------
cr.execute("SELECT id, usage, company_id, COALESCE(complete_name, '') FROM stock_location")
LU, LN = {}, {}
for i, u, c, n in cr.fetchall():
    LU[i] = 'internal' if (u == 'internal' and c in (1, None)) else ('x' if u == 'internal' else u)
    LN[i] = n
# ---------- movimientos ----------
cr.execute("""SELECT id, product_id, product_qty, date, location_id, location_dest_id, picking_type_id, picking_id,
                     production_id, raw_material_production_id, purchase_line_id, COALESCE(price_unit, 0),
                     COALESCE(quantity, 0), product_uom
              FROM stock_move WHERE state = 'done' AND company_id = 1 AND date >= %s ORDER BY date, id""", (Y0,))
MV = []
SINQ = 0
for r in cr.fetchall():
    # cantidad realmente hecha (quantity) en la unidad del producto; product_qty es la demanda y vale 0
    # en consumos agregados de mas (ej. TL/ACA/04060-001: demanda 0, consumido 1,199.28 kg)
    q = (r[12] or 0.0) * factor(r[13], P.get(r[1], {}).get('uom'))
    if abs(q - float(r[2] or 0.0)) > 1e-6:
        SINQ += 1
    MV.append((r[0], r[1], float(q or 0.0)) + tuple(r[3:12]))
print('movimientos donde lo hecho difiere de la demanda (se usa lo hecho):', SINQ)
print('movimientos desde 2025:', len(MV))

# ---------- cantidades al 1-ene-2025 = existencias de hoy - movimientos desde 2025 ----------
cr.execute("""SELECT q.product_id, SUM(q.quantity) FROM stock_quant q JOIN stock_location l ON l.id = q.location_id
              WHERE l.usage = 'internal' AND COALESCE(l.company_id, 1) = 1 GROUP BY 1""")
Q0 = collections.defaultdict(float, [(a, float(b or 0.0)) for a, b in cr.fetchall() if a in P])
for (mid, p, q, d, ls, ld, pt, pk, prod, raw, pol, pu) in MV:
    if p not in P:
        continue
    si, di = LU.get(ls) == 'internal', LU.get(ld) == 'internal'
    if si and not di:
        Q0[p] += q
    elif di and not si:
        Q0[p] -= q

import base64 as _b, gzip as _g, json as _j
CONT = _j.loads(_g.decompress(_b.b64decode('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')).decode())
# ===== VALUACION DEL INVENTARIO INICIAL Y FINAL CON VARIAS BASES (solo lectura) =====
STD = {}
for p in env['product.product'].with_company(1).with_context(active_test=False).search_read([], ['standard_price']):
    STD[p['id']] = p['standard_price'] or 0.0
def ultima(a, b):
    cr.execute("""SELECT DISTINCT ON (m.product_id) m.product_id, m.value, m.quantity, m.product_uom FROM stock_move m
                  JOIN stock_location ls ON ls.id = m.location_id JOIN stock_location ld ON ld.id = m.location_dest_id
                  WHERE m.state = 'done' AND m.company_id = 1 AND m.date >= %s AND m.date < %s
                    AND ls.usage IN ('supplier', 'production') AND ld.usage = 'internal' AND m.value > 0 AND m.quantity > 0
                  ORDER BY m.product_id, m.date DESC, m.id DESC""", (a, b))
    r = {}
    for p, v, qm, um in cr.fetchall():
        if p in P:
            u = v / (qm * factor(um, P[p]['uom'])); ref = STD.get(p, 0.0)
            if ref <= 0 or ref / 20 < u < 20 * ref:
                r[p] = u
    return r
U24 = ultima('2024-01-01 06:00:00', '2025-01-01 06:00:00'); U25 = ultima('2025-01-01 06:00:00', '2026-01-01 06:00:00')
QB = collections.defaultdict(dict)
for r in env['qb.costo.unitario'].search_read([('company_id', '=', 1), ('period', 'in', ['2025-01-01', '2025-11-01', '2025-12-01'])], ['product_id', 'period', 'costo_produccion', 'mp_unit', 'fabricacion_unit', 'energia_unit']):
    if r['product_id'] and (r['costo_produccion'] or 0) > 0:
        QB[str(r['period'])[:7]][r['product_id'][0]] = (r['costo_produccion'], r['mp_unit'] or 0, (r['fabricacion_unit'] or 0) + (r['energia_unit'] or 0))
def grp(p):
    l = linea(p)
    if l == 'Materia Prima': return 'MP'
    if l == 'Producto en Proceso': return 'PEP'
    if l in ('Refacciones y Consumibles', 'Servicios y Gastos', 'Sin categoria'): return 'REF/OTRO'
    return 'PT'
PORCOD = collections.defaultdict(list)
for p in P: PORCOD[P[p]['code']].append(p)
def valuar(items, bases):
    G = collections.defaultdict(lambda: collections.defaultdict(float)); FU = collections.defaultdict(lambda: collections.Counter()); T = []
    for p, x in items:
        g = grp(p); row = {}
        for nb, fn in bases:
            u, src = fn(p)
            G[g][nb] += x * u; FU[nb][src] += x * u; row[nb] = u
        T.append((p, x, row))
    return G, FU, T
def b_ult(U):
    return lambda p: (U[p], 'ultima entrada') if p in U else ((STD.get(p, 0.0), 'costo hoy'))
def b_qb(per, U):
    return lambda p: (QB[per][p][0], 'qb_costeo') if p in QB[per] else ((U[p], 'ultima entrada') if p in U else (STD.get(p, 0.0), 'costo hoy'))
def show(titulo, items, bases):
    G, FU, T = valuar(items, bases)
    print('===', titulo, '===')
    print('grupo |', ' | '.join(nb for nb, _ in bases))
    for g in sorted(G): print(g, '|', ' | '.join(f(G[g][nb]) for nb, _ in bases))
    print('TOTAL |', ' | '.join(f(sum(G[g][nb] for g in G)) for nb, _ in bases))
    for nb, _ in bases: print('  origen del costo', nb, ':', {k: f(v) for k, v in FU[nb].items()})
    return T
ini = [(p, x) for p, x in Q0.items() if x > 0 and p in P]
T0 = show('INICIAL 1-ENE-2025 (cantidades de Odoo)', ini, [('ultima entrada 2024', b_ult(U24)), ('qb_costeo ene-2025', b_qb('2025-01', U24)), ('costo hoy', lambda p: (STD.get(p, 0.0), 'costo hoy'))])
fin = []
for code, qc in CONT.items():
    ps = PORCOD.get(code)
    if ps and code != 'PET15X51MMRELLENO':
        fin.append((ps[0], qc))
T1 = show('CONTEO 31-DIC-2025 sin Acretex', fin, [('ultima entrada 2025', b_ult(U25)), ('qb_costeo nov-2025', b_qb('2025-11', U25)), ('qb_costeo dic-2025', b_qb('2025-12', U25)), ('costo hoy', lambda p: (STD.get(p, 0.0), 'costo hoy'))])
print('top 30 conteo, qb nov-2025 contra ultima entrada 2025: codigo | grupo | cant | ultima entrada | qb nov | mp qb | fab qb | qb dic | dif valor')
rows = []
for p, x, r in T1:
    rows.append((P[p]['code'], grp(p), x, r['ultima entrada 2025'], r['qb_costeo nov-2025'], QB['2025-11'].get(p, (0, 0, 0))[1], QB['2025-11'].get(p, (0, 0, 0))[2], r['qb_costeo dic-2025'], x * (r['qb_costeo nov-2025'] - r['ultima entrada 2025'])))
for t in sorted(rows, key=lambda t: -abs(t[8]))[:30]:
    print(' ', t[0], '|', t[1], '|', '{:.0f}'.format(t[2]), '|', ' | '.join('{:.2f}'.format(z) for z in t[3:8]), '|', f(t[8]))
env.cr.rollback()
print('FIN')
