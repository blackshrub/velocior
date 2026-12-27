"""Draws the logo, the icon and the avatars. python3 build.py [FOLDER]"""
import pathlib, sys
import fox
from geom import path, place
from word import mark, wordmark
PALS = dict(
 dusk=dict(ground='#fbc1cc', dog='#ee95a9', dog2='#d76f88', fur='#c6410f', dark='#8f2c0b', ink='#2a1210', paper='#fffaf4', word='#2a1210', lash='#2a1210', snout='#2a1210'),
 night=dict(ground='#1c1936', dog='#312d57', dog2='#474179', fur='#ea6a2c', dark='#ab471b', ink='#120f24', paper='#fffaf4', word='#fffaf4', lash='#a9a2e6', snout='#110e22'))
def svg_parts(parts, p, err=.18): return ''.join(f'<path d="{path(s, err)}" fill="{p.get(c, c)}"/>' for s, c in parts if not s.is_empty)
def move(parts, *a, **k): return [(place(s, *a, **k), c) for s, c in parts]
def doc(w, h, body, extra=''): return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}"{extra}>{body}</svg>'
OUT = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else 'out'); ALT = 'velocior'
def save(name, text): f = OUT/name; f.parent.mkdir(parents=True, exist_ok=True); f.write_text(text); print(f'{len(text):7} {name}')
def picture(w, h, css, body, alt=ALT, r=0):
    clip = f'<clipPath id="c"><rect width="{w}" height="{h}" rx="{r}"/></clipPath>' if r else ''
    return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="{alt}"><style>{css}</style>{clip}<g{" clip-path=" + chr(34) + "url(#c)" + chr(34) if r else ""}>{body}</g></svg>'
def word(p, x, y, width): wm, ww = wordmark(); return svg_parts(move(wm, x, y, width/ww), {**p, 'ink': p['word']})
def avatar(p, s=512, r=0): return doc(s, s, f'<rect width="{s}" height="{s}" rx="{r}" fill="{p["ground"]}"/>' + svg_parts(move(fox.face(), s*.14, s*.15, s*.0072), p))
def favicon():
    m, n = mark(); d = PALS['dusk']; return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="-2 -2 104 104"><style>.n{{fill:{d["ink"]}}}@media(prefers-color-scheme:dark){{.n{{fill:{PALS["night"]["paper"]}}}}}</style><path d="{path(m, .2)}" fill="#d9531e"/><path class="n" d="{path(n, .2)}"/></svg>'
def site(out):
    """The word with colours that the page sets, for site/src/art."""
    global OUT; OUT = pathlib.Path(out); p = {c: f'var(--{c})' for c in ('ground', 'dog', 'dog2', 'fur', 'dark', 'ink', 'paper', 'word', 'lash', 'snout')}
    wm, ww = wordmark(); save('word.svg', f'<svg viewBox="0 -48 {ww:.0f} 156" role="img" aria-label="velocior">{svg_parts(wm, {**p, "ink": p["word"]})}</svg>')
if __name__ == '__main__':
    for n, p in (('day', PALS['dusk']), ('night', PALS['night'])):
        save(f'avatar-{n}.svg', avatar(p))
        wm, ww = wordmark(); save(f'wordmark-{n}.svg', f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 -48 {ww:.0f} 156" role="img" aria-label="velocior">{svg_parts(wm, {**p, "ink": p["word"]})}</svg>')
    m, n = mark(); save('mark.svg', f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="-2 -2 104 104" role="img" aria-label="velocior">{svg_parts([(m, "fur"), (n, "ink")], PALS["dusk"])}</svg>'); save('favicon.svg', favicon())
    if len(sys.argv) > 2: site(sys.argv[2])
