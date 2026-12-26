"""The fox. Every part is (shape, role); roles get their colour from a palette."""
from geom import *
def head(eye_open=True):
    # nose at 0,0, looking right; the same corners as the mark: brow, ear, notch, ruff, jaw
    sk = shape((3, -8, 1), (-58, -47), (-106, -74, 1), (-196, -156, 1), (-154, -34, 1), (-134, 0, 1), (-182, 82, 1), (-112, 66), (-52, 39), (0, 10, 1))
    ear2 = shape((-126, -92, 1), (-242, -134, 1), (-186, -8, 1), (-120, -20, 1))
    inner = shape((-122, -74, 1), (-177, -127, 1), (-149, -47, 1))
    cheek = shape((6, 1, 1), (-54, -5), (-94, 20), (-124, 45), (-190, 92, 1), (-112, 80), (-52, 50), (6, 14, 1))
    sk = rnd(sk, 3.5)
    eye = disc(-79, -26, 9.5) if eye_open else sweep((-94, -28, 2.6), (-80, -20, 3.6), (-64, -26, 2.6))
    return [(rnd(ear2, 3.5), 'dark')], [(sk, 'fur'), (rnd(inner, 3), 'dark'), (cheek.intersection(sk), 'paper'), (eye, 'ink'), (disc(-7, 1, 16.5), 'fur'), (disc(-6, 1, 13), 'ink')]
def leap(k=1.16):
    """Nose near 850,190; the tail begins at TAIL and leaves to the left."""
    near = shape((712, 172, 1), (650, 166), (566, 170), (480, 164), (404, 172), (342, 200), (300, 244, 1), (262, 296), (196, 330), (124, 342), (62, 352, 1), (54, 362), (60, 374, 1), (138, 374), (226, 368), (304, 344), (370, 304), (442, 284), (516, 298), (578, 332), (650, 376), (736, 398), (806, 404), (838, 402, 1), (846, 392), (838, 382, 1), (764, 370), (712, 338), (696, 300), (722, 254, 1))
    hind = shape((360, 220, 1), (290, 258), (226, 282), (150, 288), (84, 286, 1), (76, 296), (82, 308, 1), (150, 316), (232, 320), (330, 316, 1))
    front = shape((620, 250, 1), (700, 302), (772, 320), (842, 316), (878, 310, 1), (890, 319), (884, 332, 1), (778, 350), (690, 346), (590, 310, 1))
    belly = shape((740, 226, 1), (672, 262), (604, 284), (528, 278), (446, 268), (372, 298, 1), (440, 330, 1), (570, 380, 1), (622, 372, 1), (650, 330), (694, 304), (740, 256, 1))
    near = rnd(near, 5)
    back, front_ = head(); at = lambda P: [(place(s, 852, 190, k, -4), c) for s, c in P]
    return [(rnd(hind, 5), 'dark'), (rnd(front, 5), 'dark')] + at(back) + [(near, 'fur'), (belly.intersection(near), 'paper')] + at(front_)
TAIL = (352, 206)
def gather(k=1.16):
    """The other half of a gallop: back arched, all feet under the body. Same place and tail as in leap()."""
    b = shape((716, 176, 1), (650, 150), (566, 134), (478, 136), (398, 158), (344, 204), (338, 256), (372, 306, 1), (440, 306), (540, 300), (640, 318, 1), (712, 262, 1))
    hind = sweep((388, 236, 56), (426, 306, 34), (484, 352, 17), (556, 384, 11.5), (604, 388, 11))
    front = sweep((662, 246, 44), (640, 312, 25), (590, 366, 13.5), (528, 396, 11), (492, 398, 11))
    hind2 = sweep((400, 240, 50), (456, 306, 30), (530, 344, 15), (606, 362, 11), (650, 358, 10.5)); front2 = sweep((664, 256, 38), (616, 316, 22), (548, 352, 12.5), (478, 368, 10.5), (444, 362, 10))
    near = soft(unary_union([b, hind, front]), 14)
    belly = shape((740, 226, 1), (680, 262), (600, 282), (520, 278), (440, 280, 1), (470, 330, 1), (600, 330, 1), (660, 330, 1), (740, 270, 1))
    back, front_ = head(); at = lambda P: [(place(s, 852, 200, k, 3), c) for s, c in P]
    return [(hind2, 'dark'), (front2, 'dark')] + at(back) + [(near, 'fur'), (belly.intersection(rnd(b, 3)), 'paper')] + at(front_)

from word import mark
def face(k=1.0):  # the mark itself, 100 wide, with white cheeks and dark ears for large sizes
    s, n = mark(); full = unary_union([s, disc(30, 43, 7.6), disc(70, 43, 7.6)])
    cheeks = unary_union([shape((8.5, 42, 1), (24, 58), (42, 66), (50, 80), (50, 100, 1)), shape((91.5, 42, 1), (50, 100, 1), (50, 80), (58, 66), (76, 58))]).intersection(full)
    inner = unary_union([shape((8, 12, 1), (26, 32, 1), (14, 38, 1)), shape((92, 12, 1), (74, 32, 1), (86, 38, 1))])
    return [(full, 'fur'), (rnd(inner, 1.2), 'dark'), (cheeks, 'paper'), (disc(30, 43, 6.2), 'ink'), (disc(70, 43, 6.2), 'ink'), (n, 'ink')]
def sit():
    """Sits and looks at you. Feet on y = 0, about 340 high. Draw the tail between the two parts: it comes round to the front."""
    body = shape((-30, -210, 1), (-72, -160), (-108, -96), (-116, -40), (-96, 0, 1), (64, 0, 1), (70, -60), (66, -130), (40, -210, 1))
    haunch = shape((-96, 0, 1), (-116, -40), (-96, -88), (-54, -98), (-16, -70), (-2, -24), (0, 0, 1))
    far = shape((34, -120, 1), (52, -60), (54, 0, 1), (92, 0, 1), (88, -20), (82, -70), (66, -140, 1))
    near = shape((-2, -130, 1), (6, -64), (8, 0, 1), (46, 0, 1), (46, -24), (50, -80), (50, -140, 1))
    bib = shape((-34, -214, 1), (-24, -160), (0, -112), (26, -82), (54, -114), (62, -160), (56, -214, 1))
    H = [(place(s, -90, -352, 1.96), c) for s, c in face()]
    B = rnd(body, 5)
    return [(rnd(far, 5), 'dark'), (B, 'fur'), (rnd(near, 5), 'fur'), (rnd(haunch, 5), 'dark'), (rnd(bib, 3).intersection(unary_union([B, near])), 'paper')], H
def sleep():
    """Curled up, chin on the tail. The floor is y = 0, about 340 wide. Order: body, tail, head."""
    body = shape((-150, -10, 1), (-158, -70), (-122, -132), (-50, -166), (40, -166), (118, -128), (160, -66), (156, -6, 1))
    hip = shape((20, -8, 1), (20, -64), (58, -112), (112, -116), (152, -78), (160, -40), (156, -6, 1))
    b, f = head(eye_open=False)
    H = [(place(s, 44, -34, .92, 21), c) for s, c in b + f]
    return [(rnd(body, 4), 'fur'), (rnd(hip, 4), 'dark')], H
