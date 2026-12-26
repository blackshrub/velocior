from scene import *
def seated(p, x, y, k, msg='VELOCIOR ', flip=False):
    line = Line([(560, -26), (430, -20), (300, -24), (180, -20), (70, -22), (-30, -24), (-100, -34), (-124, -60)]); T, h = tail(line, 52, msg, brush=190, root=30, depth=22)
    B, H = fox.sit(); m = lambda P: move(P, x, y, k)
    return svg_parts(m(B), p) + f'<g transform="translate({x} {y}) scale({k})">{svg_parts(T[:1], p)}{holes(h, p["ground"])}{svg_parts(T[1:], p)}</g>' + svg_parts(m(H), p)
def asleep(p, x, y, k, msg='VELOCIOR '):
    line = Line([(-560, -20), (-420, -16), (-280, -20), (-160, -18), (-40, -20), (80, -22), (160, -30), (176, -74)]); T, h = tail(line, 44, msg, brush=150, root=34, depth=20)
    B, H = fox.sleep(); m = lambda P: move(P, x, y, k)
    return svg_parts(m(B), p) + f'<g transform="translate({x} {y}) scale({k})">{svg_parts(T[:1], p)}{holes(h, p["ground"])}{svg_parts(T[1:], p)}</g>' + svg_parts(m(H), p)
def sheet(p, W=1280, H=560):
    wm, ww = wordmark()
    return doc(W, H, f'<rect width="{W}" height="{H}" fill="{p["ground"]}"/>' + seated(p, 170, 480, 1) + asleep(p, 1000, 480, 1) + svg_parts(move(wm, 700, 70, .8), {**p, 'ink': p['word']}) + svg_parts(move(wm, 700, 200, .2), {**p, 'ink': p['word']}))
if __name__ == '__main__':
    for n, p in PALS.items(): open(f'try/poses-{n}.svg', 'w').write(sheet(p))
