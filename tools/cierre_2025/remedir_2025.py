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
PT = {r['id']: (r['name'] or '') for r in env['stock.picking.type'].with_context(lang='es_MX', active_test=False).search_read([], ['name'])}
def centro_pt(n):
    n = n.lower()
    if 'cocina' in n:
        return None
    if 'tintor' in n:
        return 'tint'
    if 'tejido' in n:
        return 'tej'
    if any(k in n for k in ('acabado', 'termofij', 'estiramiento', 'encogimiento', 'reproceso')):
        return 'acab'
    if any(k in n for k in ('carda', 'corte', 'perfor', 'v10', 'v18', 'espolvore', 'impregn', 'tramado', 'entretela')):
        return 'entr'
    return None
cr.execute("SELECT id, product_id, picking_type_id FROM mrp_production WHERE company_id = 1")
MO = {i: (p, t) for i, p, t in cr.fetchall()}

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

# ---------- precios de factura de proveedor ----------
cr.execute("""SELECT l.purchase_line_id, l.product_id, l.product_uom_id, am.date,
                     COALESCE(l.quantity, 0) * CASE WHEN am.move_type = 'in_refund' THEN -1 ELSE 1 END, COALESCE(l.balance, 0)
              FROM account_move_line l JOIN account_move am ON am.id = l.move_id
              WHERE am.state = 'posted' AND am.company_id = 1 AND am.move_type IN ('in_invoice', 'in_refund')
                AND l.display_type = 'product' AND l.product_id IS NOT NULL""")
POL = collections.defaultdict(lambda: [0.0, 0.0]); PRD = collections.defaultdict(lambda: [0.0, 0.0]); PRE = {}
for pol, p, u, d, q, b in cr.fetchall():
    if p not in P:
        continue
    qp = q * factor(u, P[p]['uom'])
    if pol:
        POL[pol][0] += qp; POL[pol][1] += b
    if datetime.date(2024, 1, 1) <= d <= datetime.date(2025, 12, 31):
        PRD[p][0] += qp; PRD[p][1] += b
    if d < datetime.date(2025, 1, 1) and qp > 0:
        PRE[p] = b / qp
RARO = {}
def precio_compra(p, pol, pu):
    u, src = None, None
    if pol and POL[pol][0] > 0 and POL[pol][1] > 0:
        u, src = POL[pol][1] / POL[pol][0], 'factura'
    elif PRD[p][0] > 0 and PRD[p][1] > 0:
        u, src = PRD[p][1] / PRD[p][0], 'factura prom'
    if u is not None:
        ref = pu if pu > 0 else STD.get(p, 0.0)
        if ref > 0 and (u > 20 * ref or u < ref / 20):
            # unidad de la factura distinta a la del producto (ej. millar contra pieza): se usa el precio de la recepcion
            RARO[p] = (u, ref)
            return ref, 'factura con unidad distinta -> recepcion'
        return u, src
    if pu > 0:
        return pu, 'precio recepcion'
    return STD.get(p, 0.0), 'costo odoo'

# ---------- ventas, costo de Odoo y precio de venta ----------
cr.execute("""SELECT l.product_id, EXTRACT(MONTH FROM am.date)::int, l.product_uom_id,
                     CASE WHEN aa.code_store->>'1' LIKE '40%%' THEN 'v' ELSE 'c' END, COALESCE(l.quantity, 0), COALESCE(l.balance, 0), am.move_type
              FROM account_move_line l JOIN account_move am ON am.id = l.move_id JOIN account_account aa ON aa.id = l.account_id
              WHERE am.state = 'posted' AND am.company_id = 1 AND am.date BETWEEN '2025-01-01' AND '2025-12-31'
                AND l.product_id IS NOT NULL AND am.move_type IN ('out_invoice', 'out_refund')
                AND (aa.code_store->>'1' LIKE '40%%' OR aa.code_store->>'1' = '501.01.01')""")
VEN = collections.defaultdict(float); VQ = collections.defaultdict(float); OC = collections.defaultdict(float); VM = collections.defaultdict(float)
for p, m, u, k, q, b, mt in cr.fetchall():
    if k == 'v':
        VEN[p] += -b; VM[m] += -b
        if p in P:
            VQ[p] += q * factor(u, P[p]['uom']) * (-1 if mt == 'out_refund' else 1)
    else:
        OC[p] += b
def precio_venta(p):
    return VEN[p] / VQ[p] if VQ[p] > 0 and VEN[p] > 0 else 0.0

# ---------- gasto de fabrica del mes por centro (modulo de costeo, gasto real sin promediar) ----------
POOL = collections.defaultdict(float)
for t in env['qb.tarifa'].search_read([('period', '>=', '2025-01-01'), ('period', '<=', '2025-12-31'), ('periodo_id.company_id', '=', 1)],
                                      ['period', 'centro_id', 'pool_fijo', 'pool_variable']):
    n = (t['centro_id'][1] if t['centro_id'] else '').lower()
    c = 'tej' if 'tejido' in n else 'tint' if 'tintor' in n else 'acab' if 'acabado' in n else 'entr' if 'entretela' in n else 'insp' if 'inspecc' in n else 'otro'
    POOL[(c, t['period'].month)] += (t['pool_fijo'] or 0) + (t['pool_variable'] or 0)
cr.execute("""SELECT EXTRACT(MONTH FROM l.date)::int, SUM(l.balance) FROM account_move_line l JOIN account_account aa ON aa.id = l.account_id
              JOIN account_move am ON am.id = l.move_id
              WHERE l.parent_state = 'posted' AND l.company_id = 1 AND l.date BETWEEN '2025-01-01' AND '2025-12-31'
                AND (aa.code_store->>'1' LIKE '501.06%%' OR aa.code_store->>'1' LIKE '504%%') AND aa.code_store->>'1' <> '504.01.0099'
                AND am.name <> 'Dr/2025/12/32' GROUP BY 1""")
MAYOR = dict(cr.fetchall())

# ---------- eventos de 2025 ----------
G = collections.OrderedDict(); EV = []
for r in MV:
    (mid, p, q, d, ls, ld, pt, pk, prod, raw, pol, pu) = r
    if d >= Y1 or p not in P or q == 0:
        continue
    us, ud = LU.get(ls), LU.get(ld)
    si, di = us == 'internal', ud == 'internal'
    if si == di:
        continue
    if us == 'production' or ud == 'production':
        k = ('MO', raw or prod) if (raw or prod) else (('CV', pk) if pk else ('S', mid))
        if k not in G:
            G[k] = []
        G[k].append(r)
    else:
        EV.append((d, mid, 'M', r))
for k, rs in G.items():
    EV.append((max(x[3] for x in rs), rs[-1][0], k, rs))
EV.sort(key=lambda e: (e[0], e[1]))

# kg producidos por centro y mes (para la tarifa)
def kg_salida(k, rs):
    mo = MO.get(k[1]) if k[0] == 'MO' else None
    main = mo[0] if mo else None
    kgraw = sum(x[2] for x in rs if LU.get(x[4]) == 'internal' and kgf(x[1]) == 1.0)
    outs = [x for x in rs if LU.get(x[5]) == 'internal' and (main is None or x[1] == main)]
    qo = sum(x[2] for x in outs)
    kg = 0.0
    for x in outs:
        g = kgf(x[1])
        if g is None and qo > 0 and kgraw > 0:
            g = kgraw / qo
        kg += x[2] * (g or 0)
    return kg, outs
KGC = collections.defaultdict(float); CEN = {}
for e in EV:
    k = e[2]
    if not (isinstance(k, tuple) and k[0] == 'MO'):
        continue
    mo = MO.get(k[1])
    c = centro_pt(PT.get(mo[1], '')) if mo else None
    CEN[k] = c
    if c:
        KGC[(c, mes(e[0]))] += kg_salida(k, e[3])[0]
RATE = {}; SINABS = collections.defaultdict(float)
for m in range(1, 13):
    tot = sum(KGC[(c, m)] for c in ('tej', 'tint', 'acab', 'entr'))
    fin = KGC[('acab', m)] + KGC[('entr', m)]
    for c in ('tej', 'tint', 'acab', 'entr'):
        pool = POOL[(c, m)]
        if c in ('acab', 'entr') and fin > 0:
            pool += POOL[('insp', m)] * KGC[(c, m)] / fin
        if tot > 0:
            pool += POOL[('otro', m)] * KGC[(c, m)] / tot
        if KGC[(c, m)] > 0:
            RATE[(c, m)] = pool / KGC[(c, m)]
        else:
            SINABS[m] += pool
    if fin == 0:
        SINABS[m] += POOL[('insp', m)]
    if tot == 0:
        SINABS[m] += POOL[('otro', m)]

AJE = collections.defaultdict(float); COMPRA_U = {}
DL = collections.defaultdict(float); DP = collections.defaultdict(lambda: [0.0, 0.0, 0.0]); DR = collections.defaultdict(float)
SP = collections.defaultdict(lambda: [0.0, 0.0, 0.0]); SM = collections.defaultdict(float); SMV = collections.defaultdict(float)
ENTR = collections.defaultdict(lambda: collections.defaultdict(lambda: [0.0, 0.0])); SALR = collections.defaultdict(lambda: collections.defaultdict(lambda: [0.0, 0.0]))
def correr(costo_ini):
    q = collections.defaultdict(float); a = {}
    for p, x in Q0.items():
        if x > 0:
            q[p] = x; a[p] = costo_ini(p)
    ini = collections.defaultdict(float)
    for p in q:
        ini[linea(p)] += q[p] * a[p]
    R = collections.defaultdict(lambda: collections.defaultdict(float))
    AJE.clear(); COMPRA_U.clear(); DL.clear(); DP.clear(); DR.clear(); SP.clear(); SM.clear(); SMV.clear(); ENTR.clear(); SALR.clear()
    CP = collections.defaultdict(float); CQ = collections.defaultdict(float); PRIM = {}; FUENTE = collections.Counter(); FL = collections.Counter()
    def avg(p):
        if p not in a:
            a[p] = costo_ini(p)
        return a[p]
    def ent(p, qty, val, prim=True, src='otro'):
        if qty <= 0:
            return
        _e = ENTR[p][src]; _e[0] += qty; _e[1] += val
        u = val / qty
        if q[p] <= 1e-9:
            a[p] = u
        else:
            a[p] = (q[p] * avg(p) + val) / (q[p] + qty)
        q[p] += qty
        if prim and p not in PRIM:
            PRIM[p] = u
    def sal(p, qty, src='otro'):
        c = qty * avg(p); q[p] -= qty
        _e = SALR[p][src]; _e[0] += qty; _e[1] += c
        return c
    for d, mid, k, r in EV:
        m = mes(d)
        if k == 'M':
            (mid, p, qty, d, ls, ld, pt, pk, prod, raw, pol, pu) = r
            us, ud = LU.get(ls), LU.get(ld)
            if us == 'supplier' and ud == 'internal':
                u, src = precio_compra(p, pol, pu); FUENTE[src] += qty * u
                ent(p, qty, qty * u, src='compra'); R[m]['compras'] += qty * u
                if STD.get(p, 0) > 0 and u > 20 * STD[p]:
                    COMPRA_U[p] = max(COMPRA_U.get(p, 0), u)
            elif us == 'internal' and ud == 'supplier':
                R[m]['devol_prov'] += sal(p, qty, 'devol_prov')
            elif us == 'internal' and ud == 'customer':
                c = sal(p, qty, 'venta'); R[m]['costo_venta'] += c; CP[p] += c; CQ[p] += qty
            elif us == 'customer' and ud == 'internal':
                c = qty * avg(p); ent(p, qty, c, False, 'devol_cliente'); R[m]['costo_venta'] -= c; CP[p] -= c; CQ[p] -= qty
            elif us == 'internal' and ud == 'inventory':
                n = (LN.get(ld, '') + ' ' + PT.get(pt, '')).lower()
                key = 'destruccion' if 'destruc' in n else 'siniestro' if 'siniestro' in n else 'scrap' if 'scrap' in n else 'ajuste_salida'
                _u = avg(p); _v = sal(p, qty, key); R[m][key] += _v
                if key == 'scrap':
                    _s = SP[p]; _s[0] += qty; _s[1] += _v; _s[2] += qty * STD.get(p, 0.0); SM[(m, linea(p))] += _v
                if key == 'destruccion':
                    _o = 'Centro' if 'Centro' in LN.get(ls, '') else 'Toluca'
                    DL[(LN.get(ld, '') + ' id ' + str(ld), _o, m)] += _v
                    _d = DP[p]; _d[0] += qty; _d[1] += _v; _d[2] += qty * STD.get(p, 0.0)
            elif us == 'inventory' and ud == 'internal':
                if 'destruc' in LN.get(ls, '').lower():
                    DR[p] += qty * avg(p)
                u = precio_venta(p) if es_sub(p) else avg(p)
                ent(p, qty, qty * u, False, 'ajuste_entrada'); R[m]['ajuste_entrada'] += qty * u; AJE[p] += qty * u
            continue
        rs = r
        if k[0] == 'MO':
            mo = MO.get(k[1]); main = mo[0] if mo else None
            rawv = 0.0
            for x in rs:
                if LU.get(x[4]) == 'internal':
                    rawv += sal(x[1], x[2], 'consumo_orden')
            for x in rs:
                if LU.get(x[5]) == 'internal' and x[9]:
                    c = x[2] * avg(x[1]); ent(x[1], x[2], c, False, 'regreso_consumo'); rawv -= c
            kg, outs = kg_salida(k, rs)
            c = CEN.get(k)
            conv = kg * RATE.get((c, m), 0.0) if c else 0.0
            byv = 0.0
            for x in rs:
                if LU.get(x[5]) == 'internal' and not x[9] and main is not None and x[1] != main:
                    u = precio_venta(x[1]); ent(x[1], x[2], x[2] * u, src='subproducto'); byv += x[2] * u
            qo = sum(x[2] for x in outs if not x[9])
            if qo <= 0:
                R[m]['proceso_sin_terminar'] += rawv
                continue
            tot = rawv + conv - byv
            if tot < 0:
                R[m]['ajuste_subproducto'] += tot; tot = 0.0
            if rawv == 0:
                FL['salida sin consumo en 2025'] += 1
            if not c:
                FL['orden sin centro: ' + PT.get(mo[1], '?') if mo else 'orden sin tipo'] += 1
            for x in outs:
                if not x[9]:
                    ent(x[1], x[2], tot * x[2] / qo, src='produccion')
            R[m]['conversion'] += conv; R[m]['subproductos'] += byv
        else:
            ins = [x for x in rs if LU.get(x[5]) == 'internal']; outs = [x for x in rs if LU.get(x[4]) == 'internal']
            cons = sum(sal(x[1], x[2], 'transformacion' if ins else 'consumo_sin_orden') for x in outs)
            if not ins:
                R[m]['consumo_sin_orden'] += cons
                continue
            if not outs:
                for x in ins:
                    u = precio_venta(x[1]) if es_sub(x[1]) else avg(x[1])
                    ent(x[1], x[2], x[2] * u, False, 'alta_sin_consumo'); R[m]['alta_sin_consumo'] += x[2] * u
                continue
            w = [(x, x[2] * max(avg(x[1]), 0.0001)) for x in ins]
            tw = sum(y for _, y in w)
            for x, y in w:
                ent(x[1], x[2], cons * y / tw, False, 'transformacion')
    fin = collections.defaultdict(float); finq = {}
    for p in q:
        if abs(q[p]) > 1e-6:
            fin[linea(p)] += q[p] * avg(p); finq[p] = (q[p], q[p] * avg(p))
    return R, CP, CQ, PRIM, ini, fin, finq, FUENTE, FL

def ini1(p):
    return PRE.get(p) or STD.get(p, 0.0)
R, CP, CQ, PRIM, ini, fin, finq, FU, FL = correr(ini1)
def ini2(p):
    return PRIM.get(p) or PRE.get(p) or STD.get(p, 0.0)
RARO.clear()
R, CP, CQ, PRIM2, ini, fin, finq, FU, FL = correr(ini2)
_ini2_tot = sum(ini.values()); _fin2_tot = sum(fin.values()); _cv2 = sum(R[m]['costo_venta'] for m in R)
# costo al 31-dic-2024: costo unitario de la ultima entrada de 2024 (compra o produccion) con valor, value / cantidad.
# product_value NO sirve: los registros migrados traen el valor total del movimiento o importes que no coinciden con su descripcion.
cr.execute("""SELECT DISTINCT ON (m.product_id) m.product_id, m.value, m.quantity, m.product_uom FROM stock_move m
              JOIN stock_location ls ON ls.id = m.location_id JOIN stock_location ld ON ld.id = m.location_dest_id
              WHERE m.state = 'done' AND m.company_id = 1 AND m.date >= '2024-01-01 06:00:00' AND m.date < '2025-01-01 06:00:00'
                AND ls.usage IN ('supplier', 'production') AND ld.usage = 'internal' AND m.value > 0 AND m.quantity > 0
              ORDER BY m.product_id, m.date DESC, m.id DESC""")
PV0 = {}; PV0_DESC = collections.Counter()
for p, v, qm, um in cr.fetchall():
    if p not in P:
        continue
    u = v / (qm * factor(um, P[p]['uom']))
    ref = PRIM.get(p) or PRE.get(p) or STD.get(p, 0.0)
    if ref <= 0 or u > 20 * ref or u < ref / 20:
        PV0_DESC['descartado: mas de 20 veces o menos de 1/20 del primer costo 2025 / factura / hoy'] += 1
        continue
    PV0[p] = u; PV0_DESC['usado'] += 1
print('costo al 31-dic-2024 (ultima entrada 2024):', dict(PV0_DESC))
FUENTE_INI = collections.Counter()
def ini3(p):
    if p in PV0:
        FUENTE_INI['ultima entrada 2024'] += Q0.get(p, 0) * PV0[p]; return PV0[p]
    u = PRIM.get(p) or PRE.get(p) or STD.get(p, 0.0)
    FUENTE_INI['sin entrada 2024 -> primer costo 2025 / factura / hoy'] += Q0.get(p, 0) * u
    return u
RARO.clear()
R, CP, CQ, PRIM3, ini, fin, finq, FU, FL = correr(ini3)
if sum(ini.values()) > 1.5 * _ini2_tot or sum(fin.values()) > 1.5 * _fin2_tot:
    print('!!! CONTROL FALLO: inicial', f(sum(ini.values())), 'final', f(sum(fin.values())), '-> se regresa a la corrida anterior (v4)')
    RARO.clear(); R, CP, CQ, PRIM3, ini, fin, finq, FU, FL = correr(ini2)
print('=== INVENTARIO INICIAL: costo de la corrida anterior (primer costo 2025 o costo de hoy) contra costo Odoo al 31-dic-2024 ===')
print('inicial anterior:', f(_ini2_tot), '| inicial con costo al 31-dic-2024:', f(sum(ini.values())), '| final anterior:', f(_fin2_tot), '| final ahora:', f(sum(fin.values())))
print('costo de lo vendido anterior:', f(_cv2), '| ahora:', f(sum(R[m]['costo_venta'] for m in R)))
print('valor inicial por fuente del costo:', {k: f(v) for k, v in FUENTE_INI.items() if v})

print('=== CONTROLES ===')
print('productos con existencia negativa al 1-ene-2025 (se toman en 0):', sum(1 for p, x in Q0.items() if x < -1e-6))
print('compras por fuente de precio:', {k: f(v) for k, v in FU.items()})
print('avisos:', dict(FL.most_common(15)))
print('productos no almacenables excluidos (su costo esta en el gasto de fabrica):', len(NOALM))
print('conversiones de unidad que fallaron (se tomo 1):', collections.Counter(FCX).most_common(10))
print('compras con precio > 20 veces el costo de Odoo:', [(P[p]['code'], round(u, 2), round(STD[p], 2)) for p, u in sorted(COMPRA_U.items(), key=lambda t: -t[1] / STD[t[0]]) if p][:20])
print('ajuste de entrada mayor (top 15):', [(P[p]['code'], f(v)) for p, v in sorted(AJE.items(), key=lambda t: -abs(t[1]))[:15]])
print('costo unitario al 31-dic mas alejado del de Odoo hoy (top 25): codigo | cant | unit remedido | unit Odoo')
_r = [(p, x, v / x) for p, (x, v) in finq.items() if x > 1e-6 and STD.get(p, 0) > 0]
for p, x, u in sorted(_r, key=lambda t: -max(t[2] / STD[t[0]], STD[t[0]] / t[2] if t[2] > 0 else 1e9))[:25]:
    print(' ', P[p]['code'], '|', '{:.1f}'.format(x), '|', '{:.2f}'.format(u), '|', '{:.2f}'.format(STD[p]))
print('facturas con unidad distinta (precio factura vs recepcion), top 20:', [(P[p]['code'], round(a, 2), round(b, 2)) for p, (a, b) in sorted(RARO.items(), key=lambda t: -t[1][0] * max(finq.get(t[0], (0, 0))[0], 1))][:20])
# ---------- contra el conteo fisico del 31-dic-2025 (archivo del almacen 5-ene-2026) ----------
import base64 as _b, gzip as _g, json as _j
CONT = _j.loads(_g.decompress(_b.b64decode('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')).decode())
PORCOD = collections.defaultdict(list)
for p in P:
    PORCOD[P[p]['code']].append(p)
CL = collections.defaultdict(lambda: [0.0, 0.0, 0.0]); SINCOD = 0.0; DIF = []
def unit_fin(p):
    x, v = finq.get(p, (0.0, 0.0))
    if abs(x) > 1e-6 and v / x > 0:
        return v / x
    return PRIM2.get(p) or PRE.get(p) or STD.get(p, 0.0)
usados = set()
for code, qc in CONT.items():
    ps = PORCOD.get(code)
    if not ps:
        SINCOD += 1
        continue
    p = max(ps, key=lambda z: abs(finq.get(z, (0, 0))[0]))
    usados.add(p)
    x, v = finq.get(p, (0.0, 0.0))
    u = unit_fin(p)
    l = CL[linea(p)]; l[0] += v; l[1] += qc * u; l[2] += (x - qc) * u
    DIF.append((P[p]['code'], x, qc, u, (x - qc) * u))
for p, (x, v) in finq.items():
    if p not in usados:
        l = CL[linea(p)]; l[0] += v; l[2] += v
        DIF.append((P[p]['code'], x, 0.0, v / x if x else 0, v))
print('=== 31-DIC-2025: existencia remedida contra el conteo fisico (conteo valuado al costo remedido) ===')
print('codigos del conteo que no existen en Odoo como almacenables:', SINCOD)
print('linea | remedido | conteo al costo remedido | diferencia (de mas en Odoo)')
for k in sorted(CL):
    print(k, '|', ' | '.join(f(z) for z in CL[k]))
print('TOTAL |', ' | '.join(f(sum(CL[k][i] for k in CL)) for i in range(3)))
print('diferencias mayores (top 40): codigo | cant Odoo remedida | cant conteo | unit remedido | valor diferencia')
for t in sorted(DIF, key=lambda t: -abs(t[4]))[:40]:
    print(' ', t[0], '|', '{:.1f}'.format(t[1]), '|', '{:.1f}'.format(t[2]), '|', '{:.2f}'.format(t[3]), '|', f(t[4]))
print('=== DESTRUCCION: por ubicacion destino, origen y mes (costo remedido) ===')
for k, v in sorted(DL.items()):
    print(' ', k[0], '|', k[1], '| mes', k[2], '|', f(v))
print('total destruccion remedida:', f(sum(DL.values())), '| mismo producto al costo de Odoo hoy:', f(sum(d[2] for d in DP.values())))
print('regresos desde destruccion a almacen (valor):', f(sum(DR.values())), [(P[p]['code'], f(v)) for p, v in DR.items()])
print('destruccion por producto (top 40): codigo | cant | unit remedido | valor remedido | unit Odoo hoy | valor Odoo hoy | origen del unit')
for p, (x, v, vs) in sorted(DP.items(), key=lambda t: -t[1][1])[:40]:
    org = 'ultima entrada 2024' if p in PV0 else 'primer costo 2025' if p in PRIM else ('factura 2024' if p in PRE else 'costo Odoo hoy')
    print(' ', P[p]['code'], '|', '{:.1f}'.format(x), '|', '{:.2f}'.format(v / x if x else 0), '|', f(v), '|', '{:.2f}'.format(STD.get(p, 0)), '|', f(vs), '|', org)
cr.execute("""SELECT m.product_id, EXTRACT(MONTH FROM m.date)::int, SUM(COALESCE(m.value, 0)), COUNT(*)
              FROM stock_move m JOIN stock_location ls ON ls.id = m.location_id JOIN stock_location ld ON ld.id = m.location_dest_id
              WHERE m.state = 'done' AND m.company_id = 1 AND m.date >= '2025-01-01' AND m.date < '2026-01-01'
                AND ls.usage = 'internal' AND ld.usage = 'inventory' AND ld.name::text ILIKE '%%scrap%%' GROUP BY 1, 2""")
SOV = collections.defaultdict(float); SOM = collections.defaultdict(float)
for _p, _m, _v, _c in cr.fetchall():
    SOV[_p] += _v or 0.0; SOM[_m] += _v or 0.0
print('=== SCRAP: por mes, remedido contra el valor que Odoo le puso al movimiento ===')
for _m in range(1, 13):
    print(' ', _m, '| remedido', f(sum(v for (mm, l), v in SM.items() if mm == _m)), '| Odoo', f(SOM[_m]))
print('total scrap remedido:', f(sum(SM.values())), '| Odoo (valor del movimiento):', f(sum(SOM.values())), '| remedido al costo Odoo hoy:', f(sum(s[2] for s in SP.values())))
print('scrap por linea (remedido):', {l: f(sum(v for (mm, ll), v in SM.items() if ll == l)) for l in sorted(set(l for _, l in SM))})
print('scrap por producto (top 40): codigo | categoria | cant | unit remedido | valor remedido | valor Odoo | unit Odoo hoy')
for p, (x, v, vs) in sorted(SP.items(), key=lambda t: -t[1][1])[:40]:
    print(' ', P[p]['code'], '|', P[p]['cat'], '|', '{:.1f}'.format(x), '|', '{:.2f}'.format(v / x if x else 0), '|', f(v), '|', f(SOV.get(p, 0)), '|', '{:.2f}'.format(STD.get(p, 0)))
print('=== ENTRADAS Y SALIDAS 2025 DE LOS 15 PRODUCTOS CON MAS SCRAP (cant | valor por tipo) ===')
for p, _ in sorted(SP.items(), key=lambda t: -t[1][1])[:15]:
    print(' ', P[p]['code'], '| ENTRA:', {k: ('{:.0f}'.format(a), f(b)) for k, (a, b) in ENTR[p].items()}, '| SALE:', {k: ('{:.0f}'.format(a), f(b)) for k, (a, b) in SALR[p].items()}, '| queda 31-dic:', finq.get(p, (0, 0))[0])
for _code in ('LIMPIEZA MAQUINA CARDA', 'PET15X51MMRELLENO'):
    for p in [z for z in P if P[z]['code'] == _code]:
        _ent = sum(b for a, b in ENTR[p].values()); _sal = sum(b for a, b in SALR[p].values())
        print(' ', _code, '| entra', f(_ent), '| sale', f(_sal), '| detalle sale', {k: ('{:.0f}'.format(a), f(b)) for k, (a, b) in SALR[p].items()})
print('=== INVENTARIO 1-ENE-2025 Y 31-DIC-2025 (remedido) por linea ===')
for k in sorted(set(ini) | set(fin)):
    print(k, '|', f(ini[k]), '|', f(fin[k]))
print('TOTAL |', f(sum(ini.values())), '|', f(sum(fin.values())))
print('=== POR MES: ventas | compras | gasto fabrica modulo | mayor 501.06+504 | conversion absorbida | sin absorber | costo venta | ajuste sal | ajuste ent | destruccion | siniestro | scrap | subproductos | consumo sin orden | alta sin consumo | proceso sin terminar | devol prov | ajuste subprod ===')
T = collections.defaultdict(float)
for m in range(1, 13):
    pool = sum(POOL[(c, m)] for c in ('tej', 'tint', 'acab', 'entr', 'insp', 'otro'))
    vals = [VM[m], R[m]['compras'], pool, MAYOR.get(m, 0), R[m]['conversion'], SINABS[m], R[m]['costo_venta'], R[m]['ajuste_salida'], R[m]['ajuste_entrada'],
            R[m]['destruccion'], R[m]['siniestro'], R[m]['scrap'], R[m]['subproductos'], R[m]['consumo_sin_orden'], R[m]['alta_sin_consumo'],
            R[m]['proceso_sin_terminar'], R[m]['devol_prov'], R[m]['ajuste_subproducto']]
    for i, v in enumerate(vals):
        T[i] += v
    print(m, '|', ' | '.join(f(v) for v in vals))
print('ANO |', ' | '.join(f(T[i]) for i in range(18)))
print('=== POR LINEA: ventas | costo remedido | costo Odoo ===')
L = collections.defaultdict(lambda: [0.0, 0.0, 0.0])
for p in set(VEN) | set(CP) | set(OC):
    l = L[linea(p) if p in P else 'No almacenables (servicios, maquila, otros)']; l[0] += VEN[p]; l[1] += CP[p]; l[2] += OC[p]
for k, v in sorted(L.items(), key=lambda x: -x[1][0]):
    print(k, '|', ' | '.join(f(x) for x in v))
print('=== PRODUCTOS (top 70 por venta): codigo | cant vendida | ventas | costo remedido | unit | costo Odoo ===')
for p in sorted(VEN, key=lambda x: -VEN[x])[:70]:
    if p in P:
        print(P[p]['code'], '|', f(CQ[p]), '|', f(VEN[p]), '|', f(CP[p]), '|', '{:.2f}'.format(CP[p] / CQ[p] if CQ[p] else 0), '|', f(OC[p]))
print('=== EXISTENCIA REMEDIDA 31-DIC-2025 (valor >= 100,000): codigo | cant | valor ===')
for p, (x, v) in sorted(finq.items(), key=lambda t: -abs(t[1][1])):
    if abs(v) >= 100000:
        print(P[p]['code'], '|', '{:.1f}'.format(x), '|', f(v))
# ================= BUSQUEDA DE ANOMALIAS 2025 (solo lectura) =================
print('=== A1. ORDENES 2025: consumo real contra la lista de materiales por lo producido (exceso > 30 % y > 20,000 a costo Odoo) ===')
cr.execute("""WITH mo AS (SELECT p.id, p.name, p.bom_id, p.product_id FROM mrp_production p WHERE p.company_id = 1 AND p.state = 'done'
                          AND p.date_finished >= '2025-01-01 06:00:00' AND p.date_finished < '2026-01-01 06:00:00' AND p.bom_id IS NOT NULL),
              hecho AS (SELECT m.production_id mo, SUM(m.quantity) q FROM stock_move m JOIN mo ON mo.id = m.production_id
                        WHERE m.state = 'done' AND m.product_id = mo.product_id GROUP BY 1),
              cons AS (SELECT m.raw_material_production_id mo, m.product_id, SUM(m.quantity) q, SUM(COALESCE(m.value, 0)) v, MIN(m.product_uom) u
                       FROM stock_move m JOIN mo ON mo.id = m.raw_material_production_id WHERE m.state = 'done' GROUP BY 1, 2)
              SELECT mo.name, c.product_id, c.q, c.v, c.u, h.q, b.product_qty, bl.product_qty, bl.product_uom_id
              FROM mo JOIN cons c ON c.mo = mo.id LEFT JOIN hecho h ON h.mo = mo.id JOIN mrp_bom b ON b.id = mo.bom_id
              LEFT JOIN mrp_bom_line bl ON bl.bom_id = mo.bom_id AND bl.product_id = c.product_id""")
A1 = []; A1n = collections.Counter()
for name, p, qc, v, u, qh, bq, blq, blu in cr.fetchall():
    if p not in P:
        continue
    qc = (qc or 0) * factor(u, P[p]['uom'])
    std = STD.get(p, 0.0)
    if blq is None:
        if qc * std > 20000:
            A1.append((qc * std, name, P[p]['code'], qc, 0.0, qh or 0, v, 'no esta en la lista'))
        A1n['fuera de lista'] += 1
        continue
    esp = (blq / (bq or 1.0)) * (qh or 0.0) * factor(blu, P[p]['uom'])
    exc = qc - esp
    if exc > 0.3 * max(esp, 1e-9) and exc * std > 20000:
        A1.append((exc * std, name, P[p]['code'], qc, esp, qh or 0, v, 'exceso'))
        A1n['exceso'] += 1
print('casos:', dict(A1n), '| orden | producto | consumido | esperado por lo producido | producido | valor Odoo del consumo | exceso a costo Odoo | tipo')
for t in sorted(A1, key=lambda t: -t[0])[:50]:
    print(' ', t[1], '|', t[2], '|', '{:.1f}'.format(t[3]), '|', '{:.1f}'.format(t[4]), '|', '{:.1f}'.format(t[5]), '|', f(t[6] or 0), '|', f(t[0]), '|', t[7])
print('=== A2. MOVIMIENTOS 2025 CON VALOR Y CANTIDAD 0 (solo valor) ===')
cr.execute("""SELECT m.reference, pp.default_code, ls.complete_name, ld.complete_name, m.value, m.date FROM stock_move m
              JOIN product_product pp ON pp.id = m.product_id JOIN stock_location ls ON ls.id = m.location_id JOIN stock_location ld ON ld.id = m.location_dest_id
              WHERE m.state = 'done' AND m.company_id = 1 AND m.date >= '2025-01-01 06:00:00' AND m.date < '2026-01-01 06:00:00'
                AND COALESCE(m.quantity, 0) = 0 AND ABS(COALESCE(m.value, 0)) > 1000 ORDER BY ABS(m.value) DESC LIMIT 40""")
_r = cr.fetchall(); print('casos (top 40):', len(_r), '| total:', f(sum(abs(x[4]) for x in _r)))
for x in _r:
    print(' ', x[5].date(), '|', x[0], '|', x[1], '|', x[2], '->', x[3], '|', f(x[4]))
print('=== A3. CONSUMOS 2025 CON VALOR 0 DE PRODUCTOS CON COSTO (por orden, > 20,000 a costo Odoo) ===')
cr.execute("""SELECT COALESCE(p.name, m.reference), m.product_id, SUM(m.quantity), MIN(m.product_uom) FROM stock_move m
              LEFT JOIN mrp_production p ON p.id = m.raw_material_production_id JOIN stock_location ls ON ls.id = m.location_id
              JOIN stock_location ld ON ld.id = m.location_dest_id
              WHERE m.state = 'done' AND m.company_id = 1 AND m.date >= '2025-01-01 06:00:00' AND m.date < '2026-01-01 06:00:00'
                AND ls.usage = 'internal' AND ld.usage <> 'internal' AND COALESCE(m.value, 0) = 0 AND m.quantity > 0 GROUP BY 1, 2""")
A3 = []
for ref, p, q, u in cr.fetchall():
    if p in P:
        q = q * factor(u, P[p]['uom']); w = q * STD.get(p, 0.0)
        if w > 20000:
            A3.append((w, ref, P[p]['code'], q))
print('casos:', len(A3), '| total a costo Odoo:', f(sum(t[0] for t in A3)))
for t in sorted(A3, key=lambda t: -t[0])[:30]:
    print(' ', t[1], '|', t[2], '|', '{:.1f}'.format(t[3]), '|', f(t[0]))
print('=== A4. ORDENES DESHECHAS 2025 ===')
try:
    cr.execute("""SELECT u.name, pp.default_code, u.product_qty, mp.name, u.write_date FROM mrp_unbuild u JOIN product_product pp ON pp.id = u.product_id
                  LEFT JOIN mrp_production mp ON mp.id = u.mo_id WHERE u.company_id = 1 AND u.state = 'done'
                    AND u.write_date >= '2025-01-01' AND u.write_date < '2026-01-01' ORDER BY u.write_date""")
    for x in cr.fetchall():
        print(' ', x[4].date(), '|', x[0], '|', x[1], '|', x[2], '| orden', x[3])
except Exception as e:
    env.cr.rollback(); print('sin tabla de desarmes:', e)
print('=== A5. MOVIMIENTOS 2025 ENTRE UBICACIONES VIRTUALES CON VALOR (top 20) ===')
cr.execute("""SELECT ls.complete_name, ld.complete_name, COUNT(*), SUM(m.quantity), SUM(COALESCE(m.value, 0)) FROM stock_move m
              JOIN stock_location ls ON ls.id = m.location_id JOIN stock_location ld ON ld.id = m.location_dest_id
              WHERE m.state = 'done' AND m.company_id = 1 AND m.date >= '2025-01-01 06:00:00' AND m.date < '2026-01-01 06:00:00'
                AND ls.usage NOT IN ('internal', 'transit') AND ld.usage NOT IN ('internal', 'transit') GROUP BY 1, 2 ORDER BY 5 DESC LIMIT 20""")
for x in cr.fetchall():
    print(' ', x[0], '->', x[1], '| mov', x[2], '| cant', '{:.0f}'.format(x[3] or 0), '| valor', f(x[4]))
print('=== A6. PRODUCTOS CON DIFERENCIA ODOO CONTRA CONTEO > 50,000 (cantidad) ===')
for t in sorted(DIF, key=lambda t: -abs(t[4])):
    if abs(t[4]) > 50000:
        print(' ', t[0], '| Odoo', '{:.1f}'.format(t[1]), '| conteo', '{:.1f}'.format(t[2]), '| dif kg/u', '{:.1f}'.format(t[1] - t[2]), '| valor', f(t[4]))
# ================= v7: CRUCES (solo lectura) =================
ACX = set(PORCOD.get('PET15X51MMRELLENO', []))
def u0(p):
    return PV0[p] if p in PV0 else (PRIM.get(p) or PRE.get(p) or STD.get(p, 0.0))
def grp(p):
    l = linea(p)
    if l == 'Materia Prima': return 'MP'
    if l == 'Producto en Proceso': return 'PEP'
    if l in ('Refacciones y Consumibles', 'Servicios y Gastos', 'Sin categoria'): return 'REF/OTRO'
    return 'PT'
# costo Odoo de la ultima entrada de 2025 (value/qty)
cr.execute("""SELECT DISTINCT ON (m.product_id) m.product_id, m.value, m.quantity, m.product_uom FROM stock_move m
              JOIN stock_location ls ON ls.id = m.location_id JOIN stock_location ld ON ld.id = m.location_dest_id
              WHERE m.state = 'done' AND m.company_id = 1 AND m.date >= '2025-01-01 06:00:00' AND m.date < '2026-01-01 06:00:00'
                AND ls.usage IN ('supplier', 'production') AND ld.usage = 'internal' AND m.value > 0 AND m.quantity > 0
              ORDER BY m.product_id, m.date DESC, m.id DESC""")
PV1 = {}
for p, v, qm, um in cr.fetchall():
    if p in P:
        u = v / (qm * factor(um, P[p]['uom']))
        ref = STD.get(p, 0.0) or PRIM.get(p) or 0.0
        if ref > 0 and ref / 20 < u < 20 * ref:
            PV1[p] = u
print('=== C1. CONTEO 31-DIC-2025 VALUADO DE TRES FORMAS (sin Acretex) ===')
print('grupo | cantidad remedida a costo remedido | conteo a costo remedido | conteo a ultima entrada Odoo 2025 | conteo a costo Odoo hoy')
C1 = collections.defaultdict(lambda: [0.0, 0.0, 0.0, 0.0]); C1T = []
for code, qc in CONT.items():
    ps = PORCOD.get(code)
    if not ps: continue
    p = max(ps, key=lambda z: abs(finq.get(z, (0, 0))[0]))
    if p in ACX: continue
    ur = unit_fin(p); u1 = PV1.get(p) or STD.get(p, 0.0); us = STD.get(p, 0.0)
    g = C1[grp(p)]; g[0] += finq.get(p, (0, 0))[1]; g[1] += qc * ur; g[2] += qc * u1; g[3] += qc * us
    C1T.append((P[p]['code'], qc, ur, u1, us, qc * (ur - u1)))
for k in sorted(C1): print(k, '|', ' | '.join(f(z) for z in C1[k]))
print('TOTAL |', ' | '.join(f(sum(C1[k][i] for k in C1)) for i in range(4)))
print('Acretex en conteo:', [(P[p]['code'], CONT.get(P[p]['code']), f((CONT.get(P[p]['code']) or 0) * unit_fin(p))) for p in ACX])
print('mayor diferencia de unitario remedido contra Odoo (top 30): codigo | cant conteo | unit remedido | unit ultima entrada Odoo 2025 | unit Odoo hoy | dif valor (remedido - Odoo)')
for t in sorted(C1T, key=lambda t: -abs(t[5]))[:30]:
    print(' ', t[0], '|', '{:.1f}'.format(t[1]), '|', '{:.2f}'.format(t[2]), '|', '{:.2f}'.format(t[3]), '|', '{:.2f}'.format(t[4]), '|', f(t[5]))
print('=== C2. INICIAL 1-ENE-2025: remedido por grupo contra libros 31-dic-2024 ===')
cr.execute("""SELECT aa.code_store->>'1', SUM(l.balance) FROM account_move_line l JOIN account_move am ON am.id = l.move_id JOIN account_account aa ON aa.id = l.account_id
              WHERE am.state = 'posted' AND l.company_id = 1 AND l.date <= '2024-12-31' AND aa.code_store->>'1' LIKE '115%%' GROUP BY 1 ORDER BY 1""")
print('libros:', [(a, f(b)) for a, b in cr.fetchall()])
C2 = collections.defaultdict(lambda: [0.0, 0.0]); C2T = []
for p, x in Q0.items():
    if x <= 0 or p not in P: continue
    u = u0(p); g = C2[grp(p)]; g[0] += x * u; g[1] += x * STD.get(p, 0.0)
    C2T.append((P[p]['code'], x, u, STD.get(p, 0.0), 'ult. entrada 2024' if p in PV0 else ('primer costo 2025' if PRIM.get(p) else ('factura 2024' if PRE.get(p) else 'costo hoy')), x * u))
print('grupo | inicial remedido | mismas cantidades a costo Odoo hoy')
for k in sorted(C2): print(k, '|', ' | '.join(f(z) for z in C2[k]))
print('top 30 inicial: codigo | cant | unit usado | unit Odoo hoy | fuente | valor')
for t in sorted(C2T, key=lambda t: -t[5])[:30]:
    print(' ', t[0], '|', '{:.1f}'.format(t[1]), '|', '{:.2f}'.format(t[2]), '|', '{:.2f}'.format(t[3]), '|', t[4], '|', f(t[5]))
print('=== C3. COMPRAS 2025 A TRES VIAS: factura | recepcion (valor Odoo) | remedido ===')
cr.execute("""SELECT l.product_id, l.product_uom_id, COALESCE(l.quantity, 0) * CASE WHEN am.move_type = 'in_refund' THEN -1 ELSE 1 END, l.balance, aa.code_store->>'1'
              FROM account_move_line l JOIN account_move am ON am.id = l.move_id JOIN account_account aa ON aa.id = l.account_id
              WHERE am.state = 'posted' AND am.company_id = 1 AND am.move_type IN ('in_invoice', 'in_refund') AND l.display_type = 'product'
                AND l.date >= '2025-01-01' AND l.date <= '2025-12-31' AND l.product_id IS NOT NULL""")
FI = collections.defaultdict(lambda: [0.0, 0.0]); FCTA = collections.defaultdict(float)
for p, um, q, b, cta in cr.fetchall():
    if p not in P: continue
    FI[p][0] += q * factor(um, P[p]['uom']); FI[p][1] += b or 0; FCTA[(cta or '')[:6]] += b or 0
cr.execute("""SELECT m.product_id, SUM(CASE WHEN ls.usage = 'supplier' THEN m.quantity ELSE -m.quantity END), SUM(CASE WHEN ls.usage = 'supplier' THEN COALESCE(m.value, 0) ELSE -COALESCE(m.value, 0) END)
              FROM stock_move m JOIN stock_location ls ON ls.id = m.location_id JOIN stock_location ld ON ld.id = m.location_dest_id
              WHERE m.state = 'done' AND m.company_id = 1 AND m.date >= '2025-01-01 06:00:00' AND m.date < '2026-01-01 06:00:00'
                AND ((ls.usage = 'supplier' AND ld.usage = 'internal') OR (ls.usage = 'internal' AND ld.usage = 'supplier')) GROUP BY 1""")
RC = {p: (q or 0, v or 0) for p, q, v in cr.fetchall() if p in P}
print('facturas por cuenta (6 digitos):', [(k, f(v)) for k, v in sorted(FCTA.items(), key=lambda t: -abs(t[1]))[:12]])
C3 = collections.defaultdict(lambda: [0.0, 0.0, 0.0]); C3T = []
for p in set(FI) | set(RC) | set(k for k in ENTR if 'compra' in ENTR[k]):
    if p not in P: continue
    fv = FI[p][1] if p in FI else 0.0; rv = RC.get(p, (0, 0))[1]
    mv = ENTR[p]['compra'][1] if 'compra' in ENTR[p] else 0.0
    mv -= SALR[p]['devol_prov'][1] if 'devol_prov' in SALR[p] else 0.0
    g = C3[grp(p)]; g[0] += fv; g[1] += rv; g[2] += mv
    C3T.append((P[p]['code'], FI[p][0] if p in FI else 0, RC.get(p, (0, 0))[0], fv, rv, mv))
print('grupo | facturado (lineas de producto) | recibido (valor movimiento) | remedido neto de devoluciones')
for k in sorted(C3): print(k, '|', ' | '.join(f(z) for z in C3[k]))
print('TOTAL |', ' | '.join(f(sum(C3[k][i] for k in C3)) for i in range(3)))
print('top 25 facturado - recibido: codigo | cant fact | cant recib | facturado | recibido | remedido')
for t in sorted(C3T, key=lambda t: -abs(t[3] - t[4]))[:25]:
    print(' ', t[0], '|', '{:.0f}'.format(t[1]), '|', '{:.0f}'.format(t[2]), '|', f(t[3]), '|', f(t[4]), '|', f(t[5]))
print('=== C4. VENTAS 2025: entregado | facturado | costo remedido | costo Odoo en movimiento | costo de venta en factura ===')
cr.execute("""SELECT m.product_id, SUM(CASE WHEN ld.usage = 'customer' THEN m.quantity ELSE -m.quantity END), SUM(CASE WHEN ld.usage = 'customer' THEN COALESCE(m.value, 0) ELSE -COALESCE(m.value, 0) END)
              FROM stock_move m JOIN stock_location ls ON ls.id = m.location_id JOIN stock_location ld ON ld.id = m.location_dest_id
              WHERE m.state = 'done' AND m.company_id = 1 AND m.date >= '2025-01-01 06:00:00' AND m.date < '2026-01-01 06:00:00'
                AND ((ls.usage = 'internal' AND ld.usage = 'customer') OR (ls.usage = 'customer' AND ld.usage = 'internal')) GROUP BY 1""")
EN = {p: (q or 0, v or 0) for p, q, v in cr.fetchall() if p in P}
cr.execute("""SELECT l.product_id, l.product_uom_id, COALESCE(l.quantity, 0) * CASE WHEN am.move_type = 'out_refund' THEN -1 ELSE 1 END, -l.balance
              FROM account_move_line l JOIN account_move am ON am.id = l.move_id
              WHERE am.state = 'posted' AND am.company_id = 1 AND am.move_type IN ('out_invoice', 'out_refund') AND l.display_type = 'product'
                AND l.date >= '2025-01-01' AND l.date <= '2025-12-31' AND l.product_id IS NOT NULL""")
FV = collections.defaultdict(lambda: [0.0, 0.0])
for p, um, q, b in cr.fetchall():
    if p in P: FV[p][0] += q * factor(um, P[p]['uom']); FV[p][1] += b or 0
cr.execute("""SELECT l.product_id, SUM(l.balance) FROM account_move_line l JOIN account_move am ON am.id = l.move_id JOIN account_account aa ON aa.id = l.account_id
              WHERE am.state = 'posted' AND am.company_id = 1 AND am.move_type IN ('out_invoice', 'out_refund') AND l.display_type = 'cogs'
                AND l.date >= '2025-01-01' AND l.date <= '2025-12-31' AND l.balance > 0 GROUP BY 1""")
CG = {p: v or 0 for p, v in cr.fetchall()}
C4 = collections.defaultdict(lambda: [0.0, 0.0, 0.0, 0.0, 0.0]); C4T = []
for p in set(EN) | set(FV) | set(CP):
    if p not in P: continue
    eq, ev = EN.get(p, (0, 0)); fq, fv = FV[p] if p in FV else (0, 0)
    u = (CP[p] / CQ[p]) if CQ.get(p) else STD.get(p, 0.0)
    g = C4[grp(p) if not es_sub(p) else 'SUBPROD']; g[0] += fv; g[1] += CP.get(p, 0); g[2] += ev; g[3] += CG.get(p, 0); g[4] += (eq - fq) * u
    C4T.append((P[p]['code'], eq, fq, u, (eq - fq) * u, CP.get(p, 0), ev, CG.get(p, 0)))
print('grupo | venta facturada | costo remedido | costo Odoo movimiento | costo de venta en facturas | (entregado - facturado) a costo remedido')
for k in sorted(C4): print(k, '|', ' | '.join(f(z) for z in C4[k]))
print('TOTAL |', ' | '.join(f(sum(C4[k][i] for k in C4)) for i in range(5)))
print('top 25 entregado distinto de facturado: codigo | entregado | facturado | unit | valor dif | costo remedido | costo mov Odoo | costo en factura')
for t in sorted(C4T, key=lambda t: -abs(t[4]))[:25]:
    print(' ', t[0], '|', '{:.0f}'.format(t[1]), '|', '{:.0f}'.format(t[2]), '|', '{:.2f}'.format(t[3]), '|', f(t[4]), '|', f(t[5]), '|', f(t[6]), '|', f(t[7]))
print('top 15 costo de venta en factura - costo remedido:', [(t[0], f(t[7] - t[5])) for t in sorted(C4T, key=lambda t: -abs(t[7] - t[5]))[:15]])
print('=== C6. SUBPRODUCTO 2025: entradas y salidas por origen (costo remedido) ===')
SE = collections.defaultdict(lambda: [0.0, 0.0]); SS = collections.defaultdict(lambda: [0.0, 0.0])
for p in ENTR:
    if es_sub(p):
        for k, (a, b) in ENTR[p].items(): SE[k][0] += a; SE[k][1] += b
        for k, (a, b) in SALR[p].items(): SS[k][0] += a; SS[k][1] += b
print('entra:', {k: ('{:.0f}'.format(a), f(b)) for k, (a, b) in SE.items()})
print('sale:', {k: ('{:.0f}'.format(a), f(b)) for k, (a, b) in SS.items()})
print('=== C7. ENLACE 2026: existencia del conteo 31-dic-2025 dada de baja en 2026 con valor 0 (a costo remedido) ===')
cr.execute("""SELECT m.product_id, SUM(m.quantity), SUM(COALESCE(m.value, 0)), COUNT(*) FROM stock_move m
              JOIN stock_location ls ON ls.id = m.location_id JOIN stock_location ld ON ld.id = m.location_dest_id
              WHERE m.state = 'done' AND m.company_id = 1 AND m.date >= '2026-01-01 06:00:00'
                AND ls.usage = 'internal' AND ld.usage = 'inventory' AND COALESCE(m.value, 0) = 0 GROUP BY 1""")
C7 = []
for p, q, v, n in cr.fetchall():
    if p in P and q:
        C7.append((P[p]['code'], q, n, q * unit_fin(p), grp(p)))
print('total a costo remedido:', f(sum(t[3] for t in C7)), '| por grupo:', {g: f(sum(t[3] for t in C7 if t[4] == g)) for g in ('MP', 'PEP', 'PT', 'REF/OTRO')})
for t in sorted(C7, key=lambda t: -t[3])[:25]:
    print(' ', t[0], '| cant', '{:.0f}'.format(t[1]), '| mov', t[2], '|', f(t[3]))
env.cr.rollback()
print('FIN')
