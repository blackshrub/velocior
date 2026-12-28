"""The pictures of the README and the website: the chart of five servers, one log against six, once at a glance and once in detail, and the features with one small picture each.

python3 brand/pictures.py [FOLDER]. Needs fonttools, brotli and uharfbuzz. Text becomes outlines, so it looks the same everywhere."""
import io, json, pathlib, re, sys
import uharfbuzz as hb
from fontTools.pens.basePen import BasePen
from fontTools.ttLib import TTFont

HERE = pathlib.Path(__file__).resolve().parent
OUT = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / 'files'
DAY = dict(text='#1c1936', soft='#56516f', other='#8f89ab', ours='#ea6a2c', line='#e3e0ea', on='#1c1936', onours='#1c1936', back='#ffffff')
NIGHT = dict(text='#f4f2fa', soft='#b3aecb', other='#6f6a8c', ours='#ee7434', line='#ffffff24', on='#ffffff', onours='#17142b', back='#0d1117')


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
    parts = [('CPU time', 'CPU-seconds', 'processor', lambda v: f'{v:.1f} s'), ('Peak memory', '', 'memory', lambda v: f'{v:,.0f} MB'), ('Maximum latency', 'of 6 million records', 'longest', lambda v: f'{v:.2f} ms')]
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
        return out + text('6 partitions: 6 logs to flush', x, top + n * step + 40 * k, 18 * k, c['text'], 600)
    def one(x, y):
        out = head(x, y, 'velocior: one log for all partitions', 'Each record has one position in the common order'); top = y + 78 * k; out += rows(x, top); at = lambda j: x + first + j * (cell + gap)
        for j, i in enumerate(ORDER): out += box(at(j), top + i * step, c['ours'], str(j), c['onours'])
        low = top + n * step + 20 * k
        out += text('Log', x, low + cell * .7, size, c['text'], 700) + ''.join(box(at(j), low, c['ours'], str(j), c['onours'], cell + (gap - 1.5 if j < len(ORDER) - 1 else 0)) for j in range(len(ORDER))) + text('Flush', at(len(ORDER)) - gap + 16 * k, low + cell * .7, size, c['soft'], 500)
        return out + text('6 partitions: 1 log to flush', x, low + cell + 38 * k, 18 * k, c['text'], 600)
    if phone: h = 1010; body = apart(0, 0) + one(0, 505)
    else: h = 426; body = apart(0, 0) + one(680, 0)
    picture(name, w, h, 'Kafka: six partitions, each with a log and a numbering of its own, so there are six logs to flush. velocior: the records of the same six partitions stand in one log, in one order, which is flushed once.', body)


# --- 3. The idea in one look: the eight partitions of the load test, eight ways to the disk against one
def paths(theme, name, phone):
    c = DAY if theme == 'day' else NIGHT; wide, count, step, first, start = 600, 8, 26, 102, 118; middle = first + (count - 1) / 2 * step
    def drum(x, y, w, h, fill):
        r = w * .17
        return f'<path fill="{fill}" d="M{num(x)} {num(y - h / 2)}v{num(h - r)}c0 {num(r * 1.35)} {num(w)} {num(r * 1.35)} {num(w)} 0v{num(r - h)}z"/><ellipse cx="{num(x + w / 2)}" cy="{num(y - h / 2)}" rx="{num(w / 2)}" ry="{num(r)}" fill="{fill}" stroke="{c["back"]}" stroke-width="2"/>'
    def line(d, colour): return f'<path fill="none" stroke="{colour}" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" d="{d}"/>'
    def way(x, y, to, colour): return line(f'M{num(x)} {num(y)}H{num(to)}m-7 -7l7 7l-7 7', colour)
    def blocks(x, y, n, fill, h=18): return ''.join(f'<rect x="{num(x + j * 21)}" y="{num(y - h / 2)}" width="18" height="{h}" rx="3" fill="{fill}"/>' for j in range(n))
    def half(ours):
        fill = c['ours' if ours else 'other']; ys = [first + i * step for i in range(count)]; disk = drum(wide - 54, middle, 54, (count - 1) * step + 8, fill)
        out = text('velocior' if ours else 'Kafka', 0, 24, 32 if phone else 27, c['text'], 700) + text('1 log, 1 flush' if ours else f'{count} logs, {count} flushes', 0, 56, 25 if phone else 20, c['soft'], 500) + text('7.0 s' if ours else '20.3 s', wide, 24, 32 if phone else 27, c['text'], 700, 'end') + text('of CPU time', wide, 56, 25 if phone else 20, c['soft'], 500, 'end') + ''.join(f'<circle cx="6" cy="{num(y)}" r="6" fill="{fill}"/>' for y in ys)
        if not ours: return out + ''.join(line(f'M20 {num(y)}H{start - 10}', c['other']) + blocks(start, y, 3, fill) + way(start + 74, y, wide - 66, c['other']) for y in ys) + disk
        return out + ''.join(line(f'M20 {num(y)}C72 {num(y)} 62 {num(middle)} {start - 10} {num(middle)}', c['ours']) for y in ys) + blocks(start, middle, 18, fill, 30) + way(start + 388, middle, wide - 66, c['ours']) + disk
    lines = [f'{count} partitions, 307 MB per second,', 'every record on disk before it is acknowledged']; top = 108 if phone else 58
    if not phone: lines = [' '.join(lines)]
    body = ''.join(text(t, 0, 24 + i * 38, 30 if phone else 20, c['soft'], 500) for i, t in enumerate(lines))
    body += f'<g transform="translate(0 {top}) scale(1.2)">{half(False)}</g><g transform="translate(0 {top + 412}) scale(1.2)">{half(True)}</g>' if phone else f'<g transform="translate(0 {top})">{half(False)}</g><g transform="translate(680 {top})">{half(True)}</g>'
    picture(name, 720 if phone else 1280, top + (778 if phone else 304), f'{" ".join(lines)}. Kafka: {count} logs, {count} flushes, 20.3 s of CPU time. velocior: 1 log, 1 flush, 7.0 s of CPU time.', body)


# --- 4. The features: a name, one line and one small picture each. Every number is in docs/FEATURES.md with its test
W, H = 344, 112  # the room of a small picture
def bar(x, y, w, h, fill, r=3): return f'<rect x="{num(x)}" y="{num(y)}" width="{num(w)}" height="{num(h)}" rx="{r}" fill="{fill}"/>'
def ring(x, y, w, h, stroke, r=3, more=''): return f'<rect x="{num(x)}" y="{num(y)}" width="{num(w)}" height="{num(h)}" rx="{r}" fill="none" stroke="{stroke}" stroke-width="2"{more}/>'
def stroke(d, colour, wide=2, more=''): return f'<path fill="none" stroke="{colour}" stroke-width="{wide}" stroke-linecap="round" stroke-linejoin="round"{more} d="{d}"/>'
def arrow(x, y, long, colour): return stroke(f'M{x} {y}h{long}m-6 -6l6 6l-6 6', colour)


def disk(c):
    top = 38; drum = f'M146 {top - 18}v36c0 14 52 14 52 0v-36'
    return bar(0, top - 17, 34, 34, c['ours']) + arrow(54, top, 72, c['soft']) + f'<path fill="{c["ours"]}" d="{drum}z"/><ellipse cx="172" cy="{top - 18}" rx="26" ry="9" fill="{c["ours"]}" stroke="{c["back"]}" stroke-width="2"/>' + arrow(216, top, 72, c['soft']) \
        + f'<circle cx="324" cy="{top}" r="20" fill="{c["text"]}"/>' + stroke(f'M315 {top}l6 7l12 -14', c['back'], 3.5) + ''.join(text(t, x, 104, 16, c['soft'], 500, at) for t, x, at in (('Record', 0, 'start'), ('Disk', 172, 'middle'), ('Acknowledged', W, 'end')))

def crash(c):
    return text('71,808 simulated crashes', 0, 15, 18, c['soft'], 500) + ''.join(stroke(f'M{num(8 + i * 19.4)} 34l-7 14h9l-7 14', c['other'], 2.5) for i in range(18)) + bar(0, 74, W, 7, c['ours']) + text('0 lost', 0, 106, 18, c['text'], 700)

def pair(c, title, rows, draw):
    """What is measured, and below it velocior and Kafka with the value at the right and whatever `draw` makes of it."""
    out = text(title, 0, 15, 18, c['soft'], 500)
    for i, (name, value, shown) in enumerate(rows):
        y, ours = 32 + i * 41, i == 0
        out += text(name, 0, y + 17, 18, c['text'], 700 if ours else 500) + text(shown, W, y + 17, 18, c['text'] if ours else c['soft'], 700 if ours else 500, 'end') + draw(value, y + 24, c['ours' if ours else 'other'])
    return out

def gapless(c):
    def dots(there, y, fill): return ''.join(f'<circle cx="{num(4 + i * 8.4)}" cy="{y + 5}" r="3" fill="{fill}"/>' if i < there else f'<circle cx="{num(4 + i * 8.4)}" cy="{y + 5}" r="2.4" fill="none" stroke="{c["other"]}" stroke-width="1.2"/>' for i in range(41))
    return pair(c, 'Topic grows from 1 to 4 partitions', [('velocior', 41, '41 of 41 records'), ('Kafka', 16, '16 of 41 records')], dots)

def lean(c): return pair(c, 'CPU time', [('velocior', 7.0 / 20.3, '7.0 s'), ('Kafka', 1, '20.3 s')], lambda part, y, fill: bar(0, y, part * W, 12, fill))

def footprint(c):
    big, x = 84, 134; small = big * (82 / 1002) ** .5
    return text('Peak memory', 0, 15, 18, c['soft'], 500) + bar(0, 110 - small, small, small, c['ours']) + text('82 MB', small + 12, 88, 18, c['text'], 700) + text('velocior', small + 12, 108, 16, c['soft']) \
        + bar(x, 110 - big, big, big, c['other']) + text('1,002 MB', x + big + 14, 88, 18, c['soft'], 500) + text('Kafka', x + big + 14, 108, 16, c['soft'])

def recovery(c):
    start, scale = 60, 13.2
    def gap(time, y, fill):
        back = start + max(time * scale, 5)
        return bar(0, y, start, 10, fill) + bar(back, y, W - back, 10, fill) + (stroke(f'M{start + 8} {y + 5}H{num(back - 8)}', c['other'], 2, ' stroke-dasharray="1 7"') if time > 1 else '')
    return pair(c, 'Time without an answer', [('velocior', .15, '0.15 s'), ('Kafka', 15.1, '15.1 s')], gap)

def switch(c):
    names = ['Java', 'Python', 'Go', 'Node.js', '.NET', 'C/C++']; out = ''
    for i, name in enumerate(names):
        x, y = i % 3 * 119, 4 + i // 3 * 56
        out += ring(x + 1, y, 104, 44, c['line'], 8) + stroke(f'M{x + 14} {y + 23}l4.5 5.5l9 -11', c['ours'], 3) + text(name, x + 35, y + 28, 17, c['text'], 600)
    return out

def migration(c):
    rows = [(0, 58), (14, 40), (28, 66), (42, 50)]
    side = lambda x, fill: ''.join(bar(x + 12, 12 + y + 4, w, 7, fill, 2) for y, w in rows)
    return ring(1, 5, 92, 68, c['other'], 8) + side(0, c['other']) + ring(251, 5, 92, 68, c['ours'], 8) + side(250, c['ours']) + ''.join(arrow(112, 22 + i * 17, 120, c['soft']) for i in range(3)) + text('18,219 of 18,219 records identical', 0, 104, 18, c['text'], 700)

def edition(c):
    lock = stroke('M314 33v-3a5 5 0 0 1 10 0v3', c['soft'], 2) + bar(310, 33, 18, 11, c['soft'], 2)
    return text('Other vendors', 0, 17, 18, c['text'], 500) + text('partly paid', W, 17, 18, c['soft'], 500, 'end') + bar(0, 27, 216, 22, c['other']) + ring(221, 28, 122, 20, c['other'], 3, ' stroke-dasharray="4 4"') + lock \
        + text('velocior', 0, 77, 18, c['text'], 700) + text('all free', W, 77, 18, c['text'], 700, 'end') + bar(0, 87, W, 22, c['ours'])


FEATURES = {'Disk-First Writes': disk, 'Crash-Tested': crash, 'Gapless Scaling': gapless, 'Lean Core': lean, 'Small Footprint': footprint, 'Instant Recovery': recovery, 'Drop-In Switch': switch, 'One-Command Migration': migration, 'One Edition': edition}
WORDS = (HERE.parent / 'docs/FEATURES.md').read_text()
def tile(name): return FEATURES[name], name, re.search(rf'^### {re.escape(name)}\n\n\*\*(.+?)\.\*\*', WORDS, re.M)[1]  # name and line stand in the documentation only
GROUPS = [(part.split('\n')[0], [tile(name) for name in re.findall(r'^### (.+)', part, re.M) if name in FEATURES]) for part in WORDS.split('\n## ')[1:]]
GROUPS = [g for g in GROUPS if g[1]]


def board(theme, name, phone):
    c = DAY if theme == 'day' else NIGHT; body = ''; y = 0
    for group, tiles in GROUPS:
        body += text(group, 0, y + (34 if phone else 24), 30 if phone else 24, c['soft' if phone else 'text'], 600 if phone else 700); y += 58 if phone else 46
        for i, (draw, title, line) in enumerate(tiles):
            if phone:
                body += stroke(f'M0 {y}H720', c['line']) + text(title, 0, y + 56, 35, c['text'], 700) + text(line, 0, y + 92, 27, c['soft']) + f'<g transform="translate(0 {y + 112}) scale(1.36)">{draw(c)}</g>'; y += 288
            else:
                x = i * 436; body += ring(x + 1, y + 1, 406, 244, c['line'], 14) + f'<g transform="translate({x + 32} {y + 30})">{draw(c)}</g>' + text(title, x + 32, y + 186, 25, c['text'], 700) + text(line, x + 32, y + 215, 18.5, c['soft'])
        y += 34 if phone else 246 + 44
    picture(name, 720 if phone else 1280, y - (34 if phone else 44), ' '.join(f'{title}: {line}.' for _, tiles in GROUPS for _, title, line in tiles), body)


if __name__ == '__main__':
    for theme in ('day', 'night'):
        chart(theme, f'five-{theme}.svg', False); chart(theme, f'five-phone-{theme}.svg', True)
        paths(theme, f'paths-{theme}.svg', False); paths(theme, f'paths-phone-{theme}.svg', True); logs(theme, f'logs-{theme}.svg', False); logs(theme, f'logs-phone-{theme}.svg', True)
    for name, draw in FEATURES.items(): picture(f'feature-{draw.__name__}.svg', W, H, '', draw(DAY))
    for theme in ('day', 'night'): board(theme, f'features-{theme}.svg', False); board(theme, f'features-phone-{theme}.svg', True)
