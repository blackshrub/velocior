from geom import *
from word import wordmark, mark
import fox
PALS = dict(
 dusk=dict(ground='#fbc1cc', dog='#ee95a9', dog2='#d76f88', fur='#c6410f', dark='#8f2c0b', ink='#2a1210', paper='#fffaf4', word='#2a1210', lash='#2a1210', snout='#2a1210'),
 night=dict(ground='#1c1936', dog='#312d57', dog2='#474179', fur='#ea6a2c', dark='#ab471b', ink='#120f24', paper='#fffaf4', word='#fffaf4', lash='#a9a2e6', snout='#110e22'))
MSG = "THE QUICK BROWN FOX JUMPED OVER THE LAZY DOG'S BACK 1234567890 "
def dog(floor=262, awake=False):
    """The lazy dog, 830 wide, lies on y = floor. Parts carry a name where something moves: ear, lids, head."""
    tail = sweep((40, 236, 17), (-30, 247, 13), (-92, 236, 9), (-118, 208, 5))
    body = shape((44, 262, 1), (4, 232), (-4, 172), (26, 102), (98, 56), (190, 46), (286, 62), (372, 62), (446, 84), (512, 136), (560, 200), (640, 262, 1))
    head = shape((470, 160), (494, 116), (542, 102), (590, 117), (630, 148), (682, 158), (716, 176), (722, 208), (700, 236), (640, 246), (548, 250), (486, 226))
    fore = shape((560, 262, 1), (590, 234), (660, 228), (724, 230), (750, 246), (744, 262, 1)); haunch = shape((60, 262, 1), (44, 214), (74, 160), (134, 146), (190, 176), (206, 218), (246, 232), (276, 244), (280, 262, 1))
    ear = shape((500, 112, 1), (534, 122), (556, 168), (548, 224), (512, 246), (474, 226), (468, 172))
    lip = sweep((716, 206, 2.2), (690, 214, 2.8), (662, 210, 2.2))
    eye = sweep((592, 166, 2.8), (607, 175, 3.8), (624, 171, 2.8))
    flat = lambda s: s.intersection(box(-400, -300, 900, floor))
    H = [(head, 'dog'), (lip, 'dog2'), (ear, 'dog2'), (eye, 'lash'), (disc(709, 176, 15.5), 'snout')]; neck = []
    if awake:
        up = lambda s: place(affinity.rotate(s, -7, origin=(520, 200)), 6, -112)
        H = [(up(s), c) for s, c in H]; H[3] = (up(disc(607, 163, 9.5)), 'lash')
        neck = [(soft(unary_union([shape((400, 80, 1), (470, 40), (500, 0, 1), (600, 90, 1), (598, 170), (610, 262, 1), (420, 262, 1)), body]), 20), 'dog')]
    return [(flat(tail), 'dog2'), (flat(body), 'dog')] + neck + [(flat(haunch), 'dog2'), (flat(fore), 'dog2')] + H
class Line:
    def __init__(s, pts, n=40):
        s.S = spline(pts, n)[:, :2]; seg = np.linalg.norm(np.diff(s.S, axis=0), axis=1); s.L = np.concatenate([[0], np.cumsum(seg)]); s.len = s.L[-1]
    def at(s, d): return np.array([np.interp(d, s.L, s.S[:, 0]), np.interp(d, s.L, s.S[:, 1])])
    def nor(s, d): t = s.at(min(s.len, d+2))-s.at(max(0, d-2)); return np.array([-t[1], t[0]])/np.linalg.norm(t)
    def band(s, w, a=0, b=None, n=220):
        b = s.len if b is None else b; D = np.linspace(a, b, n); f = w if callable(w) else (lambda d: w)
        return Polygon([s.at(d)+s.nor(d)*f(d)/2 for d in D] + [s.at(d)-s.nor(d)*f(d)/2 for d in D[::-1]]).buffer(0)
    def pt(s, d, off): return tuple(s.at(d)+s.nor(d)*off)
def tail(line, w, msg, brush=96, root=34, teeth=3, depth=30, rows=None):
    """Tape from the start of the line, fur at its end; returns the parts and the holes (row, x, y, radius)."""
    L = line.len; e = lambda d: w if d < L-brush else root + (w-root)*(1-((d-L+brush)/brush)**1.7)
    paper = line.band(w, 0, L-brush+6)
    zig = [line.pt(L-brush+(0 if i % 2 else -depth), w*(-.5+i/(2*teeth))) for i in range(1, 2*teeth)]
    zig = [line.pt(L-brush, -w/2)] + zig + [line.pt(L-brush, w/2)]
    fur = unary_union([line.band(e, L-brush-.5), Polygon(zig + [line.pt(L-brush+4, w/2-1), line.pt(L-brush+4, -w/2+1)]).buffer(0)])
    u = w/6.3; R = ita2(msg); n = rows or int((L-brush)/u); pitch = (L-brush)/n; H = []
    for i in range(n+3):
        d = (i+.5)*pitch; c, m = line.at(d), line.nor(d)
        for t in R[i % len(R)] + 'f': q = c+m*TRACK[t]*u; H.append((i, q[0], q[1], u*(.17 if t == 'f' else .36)))
    H = [h for h in H if not fur.buffer(2).intersects(Point(h[1], h[2]))]
    return [(paper, 'paper'), (rnd(fur, 1.5), 'fur')], H
def svg_parts(parts, p, err=.18): return ''.join(f'<path d="{path(s, err)}" fill="{p.get(c, c)}"/>' for s, c in parts if not s.is_empty)
def holes(H, c, only=None):
    """Dots as lines without length and with round ends: two short paths for a whole tape."""
    out = []
    for r in sorted({h[3] for h in H}):
        x = y = 0; d = []
        for _, hx, hy, hr in H:
            if hr != r: continue
            X, Y = round(hx, 1), round(hy, 1); d.append(f'm{num(X-x)} {num(Y-y)}h0'); x, y = X, Y
        out.append(f'<path d="{"".join(d)}" stroke-width="{num(2*r)}"/>')
    return f'<g fill="none" stroke="{c}" stroke-linecap="round">' + ''.join(out) + '</g>'
def num(v, n=1): return (f'{v:.{n}f}'.rstrip('0').rstrip('.') if n else f'{v:.0f}') or '0'
def move(parts, *a, **k): return [(place(s, *a, **k), c) for s, c in parts]
def doc(w, h, body, extra=''): return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}"{extra}>{body}</svg>'
