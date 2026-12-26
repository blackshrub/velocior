from geom import *
H = 15
def slot(cx, cy, y1, y2, half):  # an opening to the right that starts at a hole
    return poly((cx, cy-half), (cx+90, cy+y1), (cx+90, cy+y2), (cx, cy+half))
def mark(notch=41, cheek=(8.5, 42), ear=(0, 1), eye=(30, 43), r=7.4):
    s = rnd(poly(ear, (50, notch), (100-ear[0], ear[1]), (100-cheek[0], cheek[1]), (50, 100), cheek), 1.6)
    return s.difference(disc(eye[0], eye[1], r)).difference(disc(100-eye[0], eye[1], r)), s.intersection(disc(50, 100, 17))
def letters():
    ring = disc(54, 50, 54)
    e = ring.difference(disc(54, 40, H)).difference(poly((54, 65), (150, 57), (150, 86), (54, 76)))
    c = ring.difference(disc(54, 50, H)).difference(slot(54, 50, -31, 31, 7))
    o = ring.difference(disc(54, 50, H))
    r = unary_union([box(0, 0, 36, 100), box(30, 0, 55, 46), disc(54, 54, 54).intersection(poly((54, -10), (140, -10), (140, 14), (54, 46)))])
    l, i = box(0, -46, 36, 100), unary_union([box(0, 8, 36, 100), disc(18, -23, 20.5)])
    m, n = mark(); k = 1.3; m, n = [place(s, 0, 104-100*k, k) for s in (m, n)]
    return m, n, e, c, o, r, l, i
def wordmark(gap=8):  # (shape, role), and the width; x-height 100, baseline 100
    m, n, e, c, o, r, l, i = letters(); x = 0; out = [(m, 'fur'), (n, 'ink')]; x = 121
    for s, w, kern in ((e, 108, 0), (l, 36, 0), (o, 108, 0), (c, 104, 0), (i, 36, 0), (o, 108, 0), (r, 90, 0)):
        out.append((place(s, x+kern), 'ink')); x += kern + w + gap
    return out, max(s.bounds[2] for s, _ in out)
