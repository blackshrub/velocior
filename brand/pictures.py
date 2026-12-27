"""The pictures of the README: the tape that comes together, the chart of five servers, one log against many.

python3 brand/pictures.py [FOLDER]. Needs numpy, shapely, fonttools, brotli and uharfbuzz. Text becomes outlines, so it looks the same everywhere."""
import io, json, pathlib, sys
import uharfbuzz as hb
from fontTools.pens.basePen import BasePen
from fontTools.ttLib import TTFont
from geom import TRACK, ita2, path, place
from word import wordmark

HERE = pathlib.Path(__file__).resolve().parent
OUT = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / 'files'
MESSAGE = "THE QUICK BROWN FOX JUMPED OVER THE LAZY DOG'S BACK 1234567890 "
DEEP, FOX, CREAM, LILAC = '#120f24', '#ea6a2c', '#fffaf4', '#b9b3de'
DAY = dict(text='#1c1936', soft='#5d5784', other='#a19bc4', ours='#d2460f', line='#1c193622', paper='#e4e0f4', hole='#1c1936', wire='#a19bc4')
NIGHT = dict(text='#fffaf4', soft='#b9b3de', other='#6f68ab', ours='#ee7434', line='#fffaf426', paper='#d9d4f0', hole='#0d1117', wire='#6f68ab')


# --- text as outlines: every letter once, in the units of the font
class Pen(BasePen):
    def __init__(self): super().__init__(None); self.d = ''
    def _p(self, *points): return ' '.join(f'{a:.0f} {-b:.0f}' for a, b in points)
    def _moveTo(self, p): self.d += 'M' + self._p(p)
    def _lineTo(self, p): self.d += 'L' + self._p(p)
    def _curveToOne(self, a, b, c): self.d += 'C' + self._p(a, b, c)
    def _qCurveToOne(self, a, b): self.d += 'Q' + self._p(a, b)
    def _closePath(self): self.d += 'Z'


def num(v): return f'{v:.1f}'.rstrip('0').rstrip('.').replace('-0', '0') if abs(v) < .05 else f'{v:.1f}'.rstrip('0').rstrip('.')


def _face():
    font = TTFont(HERE.parent / 'site/public/fonts/gabarito.woff2'); font.flavor = None
    data = io.BytesIO(); font.save(data); return hb.Face(data.getvalue())


FACE, FONTS, LETTERS = _face(), {}, {}


def shaped(string, weight):
    if weight not in FONTS:
        FONTS[weight] = hb.Font(FACE); FONTS[weight].set_variations({'wght': weight})
    buf = hb.Buffer(); buf.add_str(string); buf.guess_segment_properties(); hb.shape(FONTS[weight], buf)
    return FONTS[weight], list(zip(buf.glyph_infos, buf.glyph_positions))


def width(string, size, weight=500, track=0): return sum(p.x_advance / 1000 * size + track for _, p in shaped(string, weight)[1])


def text(string, x, y, size, fill, weight=500, anchor='start', track=0, extra=''):
    font, glyphs = shaped(string, weight); s = size / 1000; at = 0; out = ''
    x -= {'start': 0, 'middle': .5, 'end': 1}[anchor] * width(string, size, weight, track)
    for info, position in glyphs:
        key = f'g{weight}-{info.codepoint}'
        if key not in LETTERS: pen = Pen(); font.draw_glyph_with_pen(info.codepoint, pen); LETTERS[key] = pen.d
        if LETTERS[key]: out += f'<use href="#{key}" x="{at + position.x_offset:.0f}"/>'
        at += position.x_advance + track / s
    return f'<g fill="{fill}"{extra} transform="translate({num(x)} {num(y)}) scale({s:g})">{out}</g>'


# --- the tape
def ring(x, y, r): return f'M{num(x - r)} {num(y)}a{num(r)} {num(r)} 0 1 0 {num(2 * r)} 0a{num(r)} {num(r)} 0 1 0 {num(-2 * r)} 0'


def tape(x, y, height, rows, fill, tail=0, extra=''):
    """A piece of tape with real holes. (x, y) is its upper left corner, `tail` the paper behind the last row."""
    u = height / 6.3; long = len(rows) * u + tail; d = f'M{num(x)} {num(y)}h{num(long)}v{num(height)}h{num(-long)}z'
    for i, row in enumerate(rows):
        for t in row + 'f': d += ring(x + (i + .5) * u, y + height / 2 + TRACK[t] * u, u * (.17 if t == 'f' else .36))
    return f'<path fill="{fill}" fill-rule="evenodd"{extra} d="{d}"/>'


def printed(x, y, height, rows, fill, ink):
    """The same tape in small, with dots for the holes."""
    u = height / 6.3; out = f'<path fill="{fill}" d="M{num(x)} {num(y)}h{num(len(rows) * u)}v{num(height)}h{num(-len(rows) * u)}z"/>'
    for r, small in ((.36, False), (.17, True)):
        a = b = 0; d = ''
        for i, row in enumerate(rows):
            for t in ('f' if small else row): X, Y = round(x + (i + .5) * u, 1), round(y + height / 2 + TRACK[t] * u, 1); d += f'm{num(X - a)} {num(Y - b)}h0'; a, b = X, Y
        out += f'<path fill="none" stroke="{ink}" stroke-linecap="round" stroke-width="{num(2 * r * u)}" d="{d}"/>'
    return out


def word(x, y, wide, letters):
    shapes, full = wordmark(); k = wide / full
    return ''.join(f'<path d="{path(place(s, x, y, k), .1)}" fill="{FOX if i == 0 else letters}"/>' for i, (s, _) in enumerate(shapes))


def picture(name, w, h, alt, body, css=''):
    style = f'<style>{css}</style>' if css else ''; used = ''.join(f'<path id="{k}" d="{d}"/>' for k, d in LETTERS.items() if f'"#{k}"' in body)
    out = f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="{alt}">{style}<defs>{used}</defs>{body}</svg>\n'
    OUT.mkdir(parents=True, exist_ok=True); (OUT / name).write_text(out); print(f'{len(out):7} {name}')


# --- 1. The log in pieces comes together
NAMES = ['orders-0', 'orders-1', 'orders-2', 'payments-0', 'payments-1', 'clicks-0', 'clicks-1', 'clicks-2', 'sensors-0']
APART = [(-14, -30, -7), (6, 40, 6), (-4, -36, 5), (10, 46, -7), (-6, -28, 8), (12, 42, 9), (-2, -38, -5), (12, 38, -8), (30, -24, 7)]


def hero(name, w, h, mark, lines, small, band, head, round_=20):
    y, height = band; u = height / 6.3; rows = ita2(MESSAGE); cut = [round(i * len(rows) / len(NAMES)) for i in range(len(NAMES) + 1)]; start = head - len(rows) * u
    css = ('.p{transform-box:fill-box;transform-origin:center;animation:p .85s cubic-bezier(.2,.85,.25,1) both}@keyframes p{from{transform:translate(var(--x),var(--y)) rotate(var(--r))}}'
           '.n{animation:n .4s 1s both}@keyframes n{from{opacity:1}}.g{animation:g 1.5s 3s cubic-bezier(.45,0,.2,1) both}'
           f'@keyframes g{{from{{transform:translateX({num(-head - height * 2.6)}px)}}}}.e{{animation:e .5s 2.6s both}}@keyframes e{{from{{opacity:0}}}}'
           + ''.join(f'.p{i}{{--x:{a}px;--y:{b}px;--r:{r}deg;animation-delay:{1 + i * .17:.2f}s}}' for i, (a, b, r) in enumerate(APART))
           + '@media(prefers-reduced-motion:reduce){.p,.n,.g,.e{animation:none}}')
    body = (f'<defs><radialGradient id="l"><stop stop-color="#ff9a5c"/><stop offset=".35" stop-color="{FOX}" stop-opacity=".8"/><stop offset="1" stop-color="{FOX}" stop-opacity="0"/></radialGradient>'
            f'<linearGradient id="t" x1="0" y1="0" x2="0" y2="1"><stop stop-color="#fffaf4"/><stop offset="1" stop-color="#ebe3df"/></linearGradient>'
            f'<clipPath id="c"><rect width="{w}" height="{h}" rx="{round_}"/></clipPath></defs><g clip-path="url(#c)"><rect width="{w}" height="{h}" fill="{DEEP}"/>')
    body += word(*mark, CREAM) + ''.join(text(*line) for line in lines + small)
    body += f'<g class="g"><ellipse cx="{num(head)}" cy="{num(y + height / 2)}" rx="{num(height * 2.3)}" ry="{num(height * 1.45)}" fill="url(#l)"/></g>'
    # Paper that waits for the next records, and then the nine pieces.
    body += f'<path class="e" fill="url(#t)" d="M{num(head - 1)} {num(y)}H{w + 9}V{num(y + height)}H{num(head - 1)}z"/>'
    for i in range(len(NAMES)):
        x = start + cut[i] * u; per = cut[i + 1] - cut[i]; piece = tape(x, y, height, rows[cut[i]:cut[i + 1]], 'url(#t)', tail=1 if i < len(NAMES) - 1 else 0)
        label = text(NAMES[i], x + per * u / 2, y - 14, 20, LILAC, 500, 'middle', extra=' class="n" opacity="0"')
        if x + per * u > -60: body += f'<g class="p p{i}">{label}{piece}</g>'
    body += f'<rect class="e" x="{num(head - 5)}" y="{num(y - 22)}" width="10" height="{num(height + 44)}" rx="5" fill="{FOX}"/></g>'
    picture(name, w, h, 'velocior. Kafka cut the log into pieces, velocior keeps it whole. Pieces of punched tape, one for each partition, come together to one tape.', body, css)


# --- 2. Five servers, the same stream
def chart(theme, name, phone):
    c = DAY if theme == 'day' else NIGHT; data = json.loads((HERE.parent / 'bench/results/2026-12-27.json').read_text())['steady']
    order = ['velocior', 'Kafka', 'Confluent', 'NATS', 'Redpanda']
    parts = [('Processor time', 'for 20 seconds of stream', 'processor', lambda v: f'{v:.1f} s'), ('Memory', 'at its highest', 'memory', lambda v: f'{v:,.0f} MB'), ('Longest wait', 'of 6 million records', 'longest', lambda v: f'{v:.2f} ms')]
    body = ''; bar = lambda x, y, w, h, f: f'<path fill="{f}" d="M{num(x)} {num(y)}h{num(max(w - 5, 0))}a5 5 0 0 1 5 5v{num(h - 10)}a5 5 0 0 1 -5 5h{num(-max(w - 5, 0))}z"/>'
    say = ' '.join(f'{t}: ' + ', '.join(f'{s} {f(data[s][k])}' for s in order) + '.' for t, _, k, f in parts)
    if not phone:
        w, left, col, gap, top, step, thick = 1280, 168, 336, 52, 96, 62, 30; h = top + step * 5 + 4
        for j, (title, sub, key, show) in enumerate(parts):
            x = left + j * (col + gap); most = max(data[s][key] for s in order); room = col - 112
            body += text(title, x, 30, 26, c['text'], 800) + text(sub, x, 58, 20, c['soft'])
            body += f'<path stroke="{c["line"]}" stroke-width="2" d="M{x} {top - 8}V{h - 6}"/>'
            for i, s in enumerate(order):
                y = top + i * step + (step - thick) / 2 - 4; long = max(6, data[s][key] / most * room); ours = s == 'velocior'
                body += bar(x + 1, y, long, thick, c['ours' if ours else 'other']) + text(show(data[s][key]), x + long + 13, y + 22, 23, c['text'], 800 if ours else 500)
        for i, s in enumerate(order): body += text(s, 0, top + i * step + step / 2 + 3, 25, c['text'], 800 if s == 'velocior' else 500)
    else:
        w, left, step, thick, block = 720, 190, 62, 34, 418; h = block * 3 - 26
        for j, (title, sub, key, show) in enumerate(parts):
            top = j * block; most = max(data[s][key] for s in order); room = w - left - 160
            body += text(title, 0, top + 32, 34, c['text'], 800) + text(sub, width(title, 34, 800) + 14, top + 32, 27, c['soft'])
            body += f'<path stroke="{c["line"]}" stroke-width="2" d="M{left} {top + 58}V{top + 58 + step * 5}"/>'
            for i, s in enumerate(order):
                y = top + 58 + i * step + (step - thick) / 2; long = max(6, data[s][key] / most * room); ours = s == 'velocior'
                body += bar(left + 1, y, long, thick, c['ours' if ours else 'other']) + text(show(data[s][key]), left + long + 14, y + 27, 29, c['text'], 800 if ours else 500)
                body += text(s, 0, y + 27, 31, c['text'], 800 if ours else 500)
    picture(name, w, h, f'300,000 records of 1 KB a second for 20 seconds. {say}', body)


# --- 3. A log for each partition, or one for all of them
def logs(theme, name, phone):
    c = DAY if theme == 'day' else NIGHT; rows = ita2(MESSAGE); names = NAMES[:2] + NAMES[3:5] + NAMES[5:7]; n = len(names); body = ''
    k = 1.36 if phone else 1; w, h = (720, 1128) if phone else (1280, 420); high, step = 34 * k, 50 * k; u = high / 6.3; label = 20 * k
    flush = lambda x, y, r: f'<circle cx="{num(x)}" cy="{num(y)}" r="{num(r)}" fill="none" stroke="{c["ours"]}" stroke-width="{num(3.2 * k)}"/><path fill="none" stroke="{c["ours"]}" stroke-width="{num(3.2 * k)}" stroke-linecap="round" stroke-linejoin="round" d="M{num(x - r * .42)} {num(y + r * .05)}l{num(r * .3)} {num(r * .32)}l{num(r * .56)} {num(-r * .66)}"/>'
    def side(x, y, wide, title, below, one):
        out = text(title, x, y + 26 * k, 27 * k, c['text'], 800); top = y + 62 * k; first = x + 118 * k
        for i, s in enumerate(names): out += text(s, x, top + i * step + high / 2 + label * .34, label, c['soft'])
        end = x + wide - 34 * k; tall = high * 1.7; middle = top + (n - 1) * step / 2 + (high - tall) / 2
        if one:
            start = first + 74 * k; count = int((end - start - 26 * k) / (tall / 6.3))
            for i in range(n):
                a = top + i * step + high / 2; b = middle + tall / 2 + (i - (n - 1) / 2) * tall / n * .84
                out += f'<path fill="none" stroke="{c["wire"]}" stroke-width="{num(2.4 * k)}" d="M{num(first)} {num(a)}C{num(first + 44 * k)} {num(a)} {num(start - 44 * k)} {num(b)} {num(start)} {num(b)}"/>'
            out += printed(start, middle, tall, rows[:count], c['paper'], c['hole']) + flush(end + 14 * k, middle + tall / 2, 14 * k)
        else:
            count = int((end - first - 26 * k) / u)
            for i in range(n): out += printed(first, top + i * step, high, [rows[(i + j * n) % len(rows)] for j in range(count)], c['paper'], c['hole']) + flush(end + 14 * k, top + i * step + high / 2, 14 * k)
        return out + text(below, x, top + n * step + 24 * k, 22 * k, c['text'], 500)
    if phone: body = side(0, 0, w, 'Kafka: a log for every partition', 'Six partitions, six files to flush', False) + side(0, 580, w, 'velocior: one log for all of them', 'Six partitions, one file to flush', True)
    else: body = side(0, 0, 590, 'Kafka: a log for every partition', 'Six partitions, six files to flush', False) + side(690, 0, 590, 'velocior: one log for all of them', 'Six partitions, one file to flush', True)
    picture(name, w, h, 'On the left Kafka: six partitions, each with a log of its own that has to be flushed. On the right velocior: the same six partitions in one log, flushed once.', body)


if __name__ == '__main__':
    big = lambda s, x, y, size, fill: (s, x, y, size, fill, 900, 'start', -size * .022)
    hero('hero.svg', 1280, 680, (72, 96, 292), [big('Kafka cut the log into pieces.', 70, 262, 82, LILAC), big('velocior keeps it whole.', 70, 346, 82, CREAM)],
         [('Event streaming in one program. It speaks Kafka’s protocol, so your clients stay as they are.', 73, 404, 25, LILAC)], (498, 112), 1150)
    hero('hero-phone.svg', 720, 980, (48, 84, 300), [big('Kafka cut the log', 46, 260, 78, LILAC), big('into pieces.', 46, 338, 78, LILAC), big('velocior keeps', 46, 416, 78, CREAM), big('it whole.', 46, 494, 78, CREAM)],
         [('Event streaming in one program. It speaks', 48, 562, 29, LILAC), ('Kafka’s protocol, so your clients stay as they are.', 48, 600, 29, LILAC)], (752, 120), 600)
    for theme in ('day', 'night'):
        chart(theme, f'five-{theme}.svg', False); chart(theme, f'five-phone-{theme}.svg', True)
        logs(theme, f'logs-{theme}.svg', False); logs(theme, f'logs-phone-{theme}.svg', True)
