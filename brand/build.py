"""Draws every picture of the brand from code. python3 build.py [FOLDER]"""
import pathlib, sys
from run import *
OUT = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else 'out'); ALT = 'velocior. A fox jumps over a sleeping dog. Its tail is a punched paper tape.'
def save(name, text): f = OUT/name; f.parent.mkdir(parents=True, exist_ok=True); f.write_text(text); print(f'{len(text):7} {name}')
def picture(w, h, css, body, alt=ALT, r=0):
    clip = f'<clipPath id="c"><rect width="{w}" height="{h}" rx="{r}"/></clipPath>' if r else ''
    return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="{alt}"><style>{css}</style>{clip}<g{" clip-path=" + chr(34) + "url(#c)" + chr(34) if r else ""}>{body}</g></svg>'
def word(p, x, y, width): wm, ww = wordmark(); return svg_parts(move(wm, x, y, width/ww), {**p, 'ink': p['word']})
def social(p):
    W, H = 1280, 640; at = (742, 190); k, a = .54, -6
    line = Line([(-520, 470), (-300, 482), (-70, 506), (120, 530), (320, 536), (500, 506), (636, 410), (716, 316), (790, 270), (862, 274), root(*at, k, a)])
    css, body = scene(p, line, 82, k, a, at, dog_svg(p, 630, 409, .88))
    return picture(W, H, '', f'<rect width="{W}" height="{H}" fill="{p["ground"]}"/>' + body + word(p, 76, 150, 640))
def avatar(p, s=512, r=0): return doc(s, s, f'<rect width="{s}" height="{s}" rx="{r}" fill="{p["ground"]}"/>' + svg_parts(move(fox.face(), s*.14, s*.15, s*.0072), p))
def favicon():
    m, n = mark(); d = PALS['dusk']; return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="-2 -2 104 104"><style>.n{{fill:{d["ink"]}}}@media(prefers-color-scheme:dark){{.n{{fill:{PALS["night"]["paper"]}}}}}</style><path d="{path(m, .2)}" fill="#d9531e"/><path class="n" d="{path(n, .2)}"/></svg>'
def site(out):
    """The word with colours that the page sets, for site/src/art, and the tape as a tile."""
    global OUT; OUT = pathlib.Path(out); p = {c: f'var(--{c})' for c in ('ground', 'dog', 'dog2', 'fur', 'dark', 'ink', 'paper', 'word', 'lash', 'snout')}
    wm, ww = wordmark(); save('word.svg', f'<svg viewBox="0 -48 {ww:.0f} 156" role="img" aria-label="velocior">{svg_parts(wm, {**p, "ink": p["word"]})}</svg>')
    # The tape as a tile with real holes: 66 rows, 12 units apart.
    u = 12; rows = ita2(MSG); w = 76; m = len(rows); dots = [((i+.5)*u, w/2+TRACK[t]*w/6.3, w/6.3*(.17 if t == 'f' else .36)) for i, r in enumerate(rows) for t in r+'f']
    ring = lambda x, y, r: f'M{num(x-r)} {num(y)}a{num(r)} {num(r)} 0 1 0 {num(2*r)} 0a{num(r)} {num(r)} 0 1 0 {num(-2*r)} 0'
    save('../../public/tape-across.svg', f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {m*u} {w}" width="{m*u}" height="{w}"><path fill="#fffaf4" fill-rule="evenodd" d="M0 0h{m*u}v{w}H0z{"".join(ring(*d) for d in dots)}"/></svg>'); print('rows in the tile:', m)
if __name__ == '__main__':
    for n, p in (('day', PALS['dusk']), ('night', PALS['night'])):
        save(f'social-{n}.svg', social(p)); save(f'avatar-{n}.svg', avatar(p))
        wm, ww = wordmark(); save(f'wordmark-{n}.svg', f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 -48 {ww:.0f} 156" role="img" aria-label="velocior">{svg_parts(wm, {**p, "ink": p["word"]})}</svg>')
    m, n = mark(); save('mark.svg', f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="-2 -2 104 104" role="img" aria-label="velocior">{svg_parts([(m, "fur"), (n, "ink")], PALS["dusk"])}</svg>'); save('favicon.svg', favicon())
    if len(sys.argv) > 2: site(sys.argv[2])
