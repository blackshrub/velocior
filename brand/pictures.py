"""The pictures of the README and the website: the chart of five servers, and one log against six.

python3 brand/pictures.py [FOLDER]. Needs fonttools, brotli and uharfbuzz. Text becomes outlines, so it looks the same everywhere."""
import io, json, pathlib, sys
import uharfbuzz as hb
from fontTools.pens.basePen import BasePen
from fontTools.ttLib import TTFont

HERE = pathlib.Path(__file__).resolve().parent
OUT = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / 'files'
DAY = dict(text='#1c1936', soft='#56516f', other='#a9a4c0', ours='#ea6a2c', line='#e3e0ea', on='#1c1936', onours='#1c1936')
NIGHT = dict(text='#f4f2fa', soft='#b3aecb', other='#6f6a8c', ours='#ee7434', line='#ffffff24', on='#ffffff', onours='#17142b')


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
    font = TTFont(HERE.parent / 'site/public/fonts/public-sans.woff2'); font.flavor = None
    data = io.BytesIO(); font.save(data); return hb.Face(data.getvalue())


FACE, FONTS, LETTERS = _face(), {}, {}
EM = FACE.upem


def shaped(string, weight):
    if weight not in FONTS:
        FONTS[weight] = hb.Font(FACE); FONTS[weight].set_variations({'wght': weight})
    buf = hb.Buffer(); buf.add_str(string); buf.guess_segment_properties(); hb.shape(FONTS[weight], buf)
    return FONTS[weight], list(zip(buf.glyph_infos, buf.glyph_positions))


def width(string, size, weight=500, track=0): return sum(p.x_advance / EM * size + track for _, p in shaped(string, weight)[1])


def text(string, x, y, size, fill, weight=500, anchor='start', track=0, extra=''):
    font, glyphs = shaped(string, weight); s = size / EM; at = 0; out = ''
    x -= {'start': 0, 'middle': .5, 'end': 1}[anchor] * width(string, size, weight, track)
    for info, position in glyphs:
        key = f'g{weight}-{info.codepoint}'
        if key not in LETTERS: pen = Pen(); font.draw_glyph_with_pen(info.codepoint, pen); LETTERS[key] = pen.d
        if LETTERS[key]: out += f'<use href="#{key}" x="{at + position.x_offset:.0f}"/>'
        at += position.x_advance + track / s
    return f'<g fill="{fill}"{extra} transform="translate({num(x)} {num(y)}) scale({s:g})">{out}</g>'


def picture(name, w, h, alt, body, css=''):
    style = f'<style>{css}</style>' if css else ''; used = ''.join(f'<path id="{k}" d="{d}"/>' for k, d in LETTERS.items() if f'"#{k}"' in body)
    out = f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-label="{alt}">{style}<defs>{used}</defs>{body}</svg>\n'
    OUT.mkdir(parents=True, exist_ok=True); (OUT / name).write_text(out); print(f'{len(out):7} {name}')


NAMES = ['orders-0', 'orders-1', 'payments-0', 'payments-1', 'clicks-0', 'clicks-1']


# --- 1. Five servers, the same load
def chart(theme, name, phone):
    c = DAY if theme == 'day' else NIGHT; data = json.loads((HERE.parent / 'bench/results/2026-12-27.json').read_text())['steady']
    order = ['velocior', 'Kafka', 'Confluent', 'NATS', 'Redpanda']
    parts = [('Processor time', 'seconds of one core', 'processor', lambda v: f'{v:.1f} s'), ('Peak memory', '', 'memory', lambda v: f'{v:,.0f} MB'), ('Longest confirmation', 'of 6 million records', 'longest', lambda v: f'{v:.2f} ms')]
    body = ''; bar = lambda x, y, w, h, f: f'<path fill="{f}" d="M{num(x)} {num(y)}h{num(max(w - 3, 0))}a3 3 0 0 1 3 3v{num(h - 6)}a3 3 0 0 1 -3 3h{num(-max(w - 3, 0))}z"/>'
    say = ' '.join(f'{t}: ' + ', '.join(f'{s} {f(data[s][k])}' for s in order) + '.' for t, _, k, f in parts)
    if not phone:
        w, left, col, gap, top, step, thick = 1280, 168, 336, 52, 96, 62, 30; h = top + step * 5 + 4
        for j, (title, sub, key, show) in enumerate(parts):
            x = left + j * (col + gap); most = max(data[s][key] for s in order); room = col - 112
            body += text(title, x, 30, 23, c['text'], 700) + text(sub or 'megabytes', x, 57, 18, c['soft'])
            body += f'<path stroke="{c["line"]}" stroke-width="2" d="M{x} {top - 8}V{h - 6}"/>'
            for i, s in enumerate(order):
                y = top + i * step + (step - thick) / 2 - 4; long = max(6, data[s][key] / most * room); ours = s == 'velocior'
                body += bar(x + 1, y, long, thick, c['ours' if ours else 'other']) + text(show(data[s][key]), x + long + 13, y + 22, 21, c['text'], 700 if ours else 500)
        for i, s in enumerate(order): body += text(s, 0, top + i * step + step / 2 + 3, 22, c['text'], 700 if s == 'velocior' else 500)
    else:
        w, left, step, thick, block = 720, 190, 62, 34, 418; h = block * 3 - 26
        for j, (title, sub, key, show) in enumerate(parts):
            top = j * block; most = max(data[s][key] for s in order); room = w - left - 160
            body += text(title, 0, top + 32, 31, c['text'], 700) + text(sub or 'megabytes', width(title, 31, 700) + 14, top + 32, 25, c['soft'])
            body += f'<path stroke="{c["line"]}" stroke-width="2" d="M{left} {top + 58}V{top + 58 + step * 5}"/>'
            for i, s in enumerate(order):
                y = top + 58 + i * step + (step - thick) / 2; long = max(6, data[s][key] / most * room); ours = s == 'velocior'
                body += bar(left + 1, y, long, thick, c['ours' if ours else 'other']) + text(show(data[s][key]), left + long + 14, y + 26, 27, c['text'], 700 if ours else 500)
                body += text(s, 0, y + 26, 28, c['text'], 700 if ours else 500)
    picture(name, w, h, f'300,000 records of 1 KB a second for 20 seconds. {say}', body)


# --- 2. One log for each partition, or one for all of them
ORDER = [0, 2, 4, 1, 3, 5, 2, 0, 4, 3, 1, 5]  # which partition each record belongs to


def logs(theme, name, phone):
    c = DAY if theme == 'day' else NIGHT; n = len(NAMES); w = 720 if phone else 1280; wide = 720 if phone else 600; k = 1.3 if phone else 1
    step, cell, gap = 40 * k, 26 * k, (5 if phone else 9) * k; first = 118 * k; size = 17 * k; body = ''
    box = lambda x, y, fill, label, ink, wd=cell: f'<rect x="{num(x)}" y="{num(y)}" width="{num(wd)}" height="{num(cell)}" rx="{num(3 * k)}" fill="{fill}"/>' + text(label, x + wd / 2, y + cell * .69, 14 * k, ink, 600, 'middle')
    def head(x, y, title, sub): return text(title, x, y + 24 * k, 23 * k, c['text'], 700) + text(sub, x, y + 50 * k, 17 * k, c['soft'])
    def rows(x, y): return ''.join(text(s, x, y + i * step + cell * .7, size, c['text'], 500) + f'<path stroke="{c["line"]}" stroke-width="1.5" d="M{num(x)} {num(y + i * step + cell + (step - cell) / 2)}H{num(x + wide)}"/>' for i, s in enumerate(NAMES))
    def apart(x, y):
        out = head(x, y, 'Kafka: one log per partition', 'Each partition has its own files and its own numbering'); top = y + 78 * k; out += rows(x, top)
        for i in range(n):
            for j in range(ORDER.count(i)): out += box(x + first + j * (cell + gap), top + i * step, c['other'], str(j), c['on'])
            out += text('Flush', x + first + 2 * (cell + gap) + 16 * k, top + i * step + cell * .7, size, c['soft'], 500)
        return out + text('6 partitions: 6 logs to flush, no common order', x, top + n * step + 40 * k, 18 * k, c['text'], 600)
    def one(x, y):
        out = head(x, y, 'velocior: one log for all partitions', 'Each record has one position in the common order'); top = y + 78 * k; out += rows(x, top); at = lambda j: x + first + j * (cell + gap)
        for j, i in enumerate(ORDER): out += box(at(j), top + i * step, c['ours'], str(j), c['onours'])
        low = top + n * step + 20 * k
        out += text('Log', x, low + cell * .7, size, c['text'], 700) + ''.join(box(at(j), low, c['ours'], str(j), c['onours'], cell + (gap - 1.5 if j < len(ORDER) - 1 else 0)) for j in range(len(ORDER))) + text('Flush', at(len(ORDER)) - gap + 16 * k, low + cell * .7, size, c['soft'], 500)
        return out + text('6 partitions: 1 log to flush, 1 order', x, low + cell + 38 * k, 18 * k, c['text'], 600)
    if phone: h = 1010; body = apart(0, 0) + one(0, 505)
    else: h = 426; body = apart(0, 0) + one(680, 0)
    picture(name, w, h, 'Kafka: six partitions, each with a log and a numbering of its own, so there are six logs to flush. velocior: the records of the same six partitions stand in one log, in one order, which is flushed once.', body)


if __name__ == '__main__':
    for theme in ('day', 'night'):
        chart(theme, f'five-{theme}.svg', False); chart(theme, f'five-phone-{theme}.svg', True)
        logs(theme, f'logs-{theme}.svg', False); logs(theme, f'logs-phone-{theme}.svg', True)
