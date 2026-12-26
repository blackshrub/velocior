"""Draws every picture of the brand from code. python3 build.py [FOLDER]"""
import pathlib, sys
from run import *
OUT = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else 'out'); ALT = 'velocior. A fox jumps over a sleeping dog. Its tail is a punched paper tape.'
def save(name, text): f = OUT/name; f.parent.mkdir(parents=True, exist_ok=True); f.write_text(text); print(f'{len(text):7} {name}')
def picture(w, h, css, body, alt=ALT, r=0):
    clip = f'<clipPath id="c"><rect width="{w}" height="{h}" rx="{r}"/></clipPath>' if r else ''
    return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="{alt}"><style>{css}</style>{clip}<g{" clip-path=" + chr(34) + "url(#c)" + chr(34) if r else ""}>{body}</g></svg>'
def word(p, x, y, width): wm, ww = wordmark(); return svg_parts(move(wm, x, y, width/ww), {**p, 'ink': p['word']})
def banner(p, r=24):
    W, H = 1280, 480; at = (772, 74); k, a = .5, -6
    line = Line([(-520, 330), (-300, 342), (-70, 366), (120, 390), (320, 396), (500, 366), (640, 280), (724, 186), (806, 138), (886, 146), root(*at, k, a)])
    css, body = scene(p, line, 76, k, a, at, dog_svg(p, 648, 264, .83))
    return picture(W, H, css, f'<rect width="{W}" height="{H}" fill="{p["ground"]}"/>' + body + word(p, 72, 124, 556), r=r)
def phone(p, r=24):
    W, H = 640, 540; at = (176, 204); k, a = .47, -6
    line = Line([(-520, 440), (-300, 450), (-120, 460), (-20, 440), (60, 362), (120, 288), (200, 254), (286, 260), root(*at, k, a)])
    css, body = scene(p, line, 70, k, a, at, dog_svg(p, 118, 364, .67), brush=80, root=32)
    return picture(W, H, css, f'<rect width="{W}" height="{H}" fill="{p["ground"]}"/>' + body + word(p, 44, 78, 552), r=r)
def social(p):
    W, H = 1280, 640; at = (742, 190); k, a = .54, -6
    line = Line([(-520, 470), (-300, 482), (-70, 506), (120, 530), (320, 536), (500, 506), (636, 410), (716, 316), (790, 270), (862, 274), root(*at, k, a)])
    css, body = scene(p, line, 82, k, a, at, dog_svg(p, 630, 409, .88))
    return picture(W, H, '', f'<rect width="{W}" height="{H}" fill="{p["ground"]}"/>' + body + word(p, 76, 150, 640))
def avatar(p, s=512, r=0): return doc(s, s, f'<rect width="{s}" height="{s}" rx="{r}" fill="{p["ground"]}"/>' + svg_parts(move(fox.face(), s*.14, s*.15, s*.0072), p))
def favicon():
    m, n = mark(); d = PALS['dusk']; return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="-2 -2 104 104"><style>.n{{fill:{d["ink"]}}}@media(prefers-color-scheme:dark){{.n{{fill:{PALS["night"]["paper"]}}}}}</style><path d="{path(m, .2)}" fill="#d9531e"/><path class="n" d="{path(n, .2)}"/></svg>'
def site(out):
    """The same pictures with colours that the page sets, for site/src/art."""
    global OUT; OUT = pathlib.Path(out); p = {c: f'var(--{c})' for c in ('ground', 'dog', 'dog2', 'fur', 'dark', 'ink', 'paper', 'word', 'lash', 'snout')}
    def part(name, w, h, body, css='', y=0, extra=''): save(name, f'<svg viewBox="0 {num(y)} {num(w)} {num(h)}" aria-hidden="true"{extra}>{"<style>"+css+"</style>" if css else ""}{body}</svg>')
    at, k, a = (892, 254), .56, -6
    line = Line([(78, 1300), (78, 1060), (78, 880), (84, 770), (128, 690), (230, 652), (360, 648), (510, 644), (668, 604), (796, 506), (894, 418), (984, 374), root(*at, k, a)])
    css, body = scene(p, line, 76, k, a, at, dog_svg(p, 688, 566, .9, 'w'), name='w', brush=104, root=36, wait=0, T=1.9, first=300); part('scene-wide.svg', 1440, 800, body, css, extra=' data-tape="76"')
    at, k, a = (92, 34), .3, -6
    line = Line([(26, 900), (26, 700), (26, 440), (27, 330), (38, 238), (72, 160), (122, 112), (164, 104), root(*at, k, a)])
    css, body = scene(p, line, 30, k, a, at, dog_svg(p, 90, 317, .39, 't'), name='t', brush=48, root=18, wait=0, T=1.5, first=330); part('scene-tall.svg', 390, 420, body, css, extra=' data-tape="30"')
    part('dog.svg', 880, 262, svg_parts(move(dog(), 124, 0), p)); part('dog-awake.svg', 880, 400, svg_parts(move(dog(awake=True), 124, 0), p), y=-138)
    B, H = fox.sit(); L = Line([(620, -26), (430, -20), (300, -24), (180, -20), (70, -22), (-30, -24), (-100, -34), (-124, -60)]); T_, h = tail(L, 52, 'READY ', brush=190, root=30, depth=22)
    part('fox-sit.svg', 780, 372, f'<g transform="translate(150 366)">{svg_parts(B, p)}{svg_parts(T_[:1], p)}{holes(h, p["ground"])}<path fill="{p["ground"]}" d="M624-56V6L602-26z"/>{svg_parts(T_[1:], p)}{svg_parts(H, p)}</g>')
    B, H = fox.sleep(); L = Line([(-570, -26), (-430, -20), (-300, -24), (-160, -20), (-40, -20), (80, -22), (160, -30), (176, -74)]); T_, h = tail(L, 52, 'READY ', brush=150, root=34, depth=22)
    part('fox-rest.svg', 780, 372, f'<g transform="translate(200 366) scale(-1 1)">{svg_parts(B, p)}{svg_parts(T_[:1], p)}{holes(h, p["ground"])}<path fill="{p["ground"]}" d="M-574-56V6L-552-26z"/>{svg_parts(T_[1:], p)}{svg_parts(H, p)}</g>')
    # The end of the page: the tape comes down the edge, turns, and is the tail of the sleeping fox.
    def foot(name, W, H, x, w, corner, X, floor):
        k = w/44; q = lambda X_, Y_: (X+X_*k, floor+Y_*k); y = floor-20*k; c = corner
        L = Line([(x, -c*2), (x, -c), (x, (y-c)*.5), (x, y-c), (x+c*.16, y-c*.42), (x+c*.5, y-c*.08), (x+c*1.1, y), (x+c*1.1+(X-160*k-x-c*1.1)*.5, y), q(-160, -18), q(-40, -20), q(80, -22), q(160, -30), q(176, -74)])
        T_, h = tail(L, w, MSG, brush=150*k, root=34*k, depth=20*k); B, F = fox.sleep()
        part(name, W, H, svg_parts(move(B, X, floor, k), p) + svg_parts(T_[:1], p) + holes(h, p['ground']) + svg_parts(T_[1:], p) + svg_parts(move(F, X, floor, k), p))
    foot('foot-wide.svg', 1440, 460, 78, 76, 150, 1080, 452); foot('foot-tall.svg', 390, 220, 26, 30, 56, 262, 214)
    wm, ww = wordmark(); save('word.svg', f'<svg viewBox="0 -48 {ww:.0f} 156" role="img" aria-label="velocior">{svg_parts(wm, {**p, "ink": p["word"]})}</svg>')
    # The tape as a tile with real holes: 63 rows, 12 units apart. Down for the edge of the page, across for the numbers.
    n = len(MSG); u = 12; rows = ita2(MSG); w = 76; dots = [(w/2+TRACK[t]*w/6.3, (i+.5)*u, w/6.3*(.17 if t == 'f' else .36)) for i, r in enumerate(rows) for t in r+'f']; m = len(rows)
    ring = lambda x, y, r: f'M{num(x-r)} {num(y)}a{num(r)} {num(r)} 0 1 0 {num(2*r)} 0a{num(r)} {num(r)} 0 1 0 {num(-2*r)} 0'
    tile = lambda W, H, D: f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}"><path fill="#fffaf4" fill-rule="evenodd" d="M0 0h{W}v{H}H0z{"".join(ring(*d) for d in D)}"/></svg>'
    save('../../public/tape-down.svg', tile(w, m*u, dots)); save('../../public/tape-across.svg', tile(m*u, w, [(y, x, r) for x, y, r in dots])); print('rows in the tile:', m)
if __name__ == '__main__':
    for n, p in (('day', PALS['dusk']), ('night', PALS['night'])):
        save(f'banner-{n}.svg', banner(p)); save(f'banner-phone-{n}.svg', phone(p)); save(f'social-{n}.svg', social(p)); save(f'avatar-{n}.svg', avatar(p))
        wm, ww = wordmark(); save(f'wordmark-{n}.svg', f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 -48 {ww:.0f} 156" role="img" aria-label="velocior">{svg_parts(wm, {**p, "ink": p["word"]})}</svg>')
    m, n = mark(); save('mark.svg', f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="-2 -2 104 104" role="img" aria-label="velocior">{svg_parts([(m, "fur"), (n, "ink")], PALS["dusk"])}</svg>'); save('favicon.svg', favicon())
    if len(sys.argv) > 2: site(sys.argv[2])
