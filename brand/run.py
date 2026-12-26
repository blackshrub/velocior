"""The run: the fox comes along the line, lays the tape behind it, and stays in the air over the dog."""
from scene import *
def angle(line, d): a, b = line.at(max(0, d-3)), line.at(min(line.len, d+3)); return np.degrees(np.arctan2(b[1]-a[1], b[0]-a[0]))
def scene(p, line, w, fk, fr, at, D, extra='', T=1.7, wait=.35, brush=96, root=34, strides=5, msg=MSG, steps=26, name='', calm=.5):
    """p: colours. line: way of the tail, its end is the root. at: place of the drawing of the fox. D: the dog, drawn."""
    F = lambda P: svg_parts(move(P, *at, fk, fr), p)
    parts, H = tail(line, w, msg, brush=brush, root=root); fur = parts[1:]; L = line.len; end = L-brush+6; R = line.at(L)
    f = lambda u: 1-(1-u)**2.1; K = []; first = 60  # the run begins outside of the picture
    A = [angle(line, first+(L-first)*f(i/steps)) for i in range(steps+1)]; A = np.degrees(np.unwrap(np.radians(A)))
    for i in range(steps+1):
        s = first+(L-first)*f(i/steps); q = line.at(s)-R; K.append((100*i/steps, q[0], q[1], A[i]-A[-1], end-max(0, s-brush+6)))
    run = ''.join(f'{num(k)}%{{transform:translate({num(x)}px,{num(y)}px) rotate({num(a)}deg)}}' for k, x, y, a, _ in K)
    body_run = ''.join(f'{num(k)}%{{transform:translate({num(x)}px,{num(y)}px) rotate({num(a*calm)}deg)}}' for k, x, y, a, _ in K)
    lay = ''.join(f'{num(k)}%{{stroke-dashoffset:{num(o)}}}' for k, *_, o in K)
    beat = [0]; [beat.append(beat[-1]+7+2.2*i) for i in range(strides*2)]; beat = [b for b in beat if b < 62]; beat = beat if len(beat) % 2 else beat[:-1]
    leg = lambda odd: ''.join(f'{num(b)}%{{visibility:{"visible" if (i % 2 == 1) == odd else "hidden"}}}' for i, b in enumerate(beat)) + f'100%{{visibility:{"hidden" if odd else "visible"}}}'
    n = name; pts = [line.at(d) for d in np.linspace(0, end, 90)]
    center = 'M' + 'L'.join(f'{num(x)} {num(y)}' for x, y in pts)
    css = (f'.{n}f,.{n}b{{animation:{n}run {T}s linear {wait}s both;transform-origin:{num(R[0])}px {num(R[1])}px}}.{n}b{{animation-name:{n}bod}}.{n}t{{stroke-dasharray:{num(end+2)};animation:{n}lay {T}s linear {wait}s both}}'
           f'.{n}g{{animation:{n}g {T}s step-end {wait}s both}}.{n}l{{animation:{n}l {T}s step-end {wait}s both}}'
           f'.{n}e{{animation:{n}ear 1.1s ease-out {wait+T*.62:.2f}s both;transform-box:fill-box;transform-origin:62% 6%}}'
           f'@keyframes {n}run{{{run}}}@keyframes {n}bod{{{body_run}}}@keyframes {n}lay{{{lay}}}@keyframes {n}g{{{leg(True)}}}@keyframes {n}l{{{leg(False)}}}'
           f'@keyframes {n}ear{{0%,100%{{transform:none}}18%{{transform:rotate(-38deg)}}42%{{transform:rotate(9deg)}}62%{{transform:rotate(-7deg)}}80%{{transform:rotate(2deg)}}}}')
    body = (D + f'<path class="{n}t" d="{center}" fill="none" stroke="{p["paper"]}" stroke-width="{num(w)}"/>' + holes(H, p['ground']) + extra
            + f'<g class="{n}f">{svg_parts(fur, p)}</g><g class="{n}b"><g class="{n}g" visibility="hidden">{F(fox.gather())}</g><g class="{n}l">{F(fox.leap())}</g></g>')
    return f'@media(prefers-reduced-motion:no-preference){{{css}}}', body
def dog_svg(p, x, y, k, n=''):
    P = move(dog(), x, y, k); i = next(i for i, (s, c) in enumerate(P) if i > 5 and c == 'dog2' and s.area > 2000*k*k)
    return svg_parts(P[:i], p) + f'<g class="{n}e">{svg_parts(P[i:i+1], p)}</g>' + svg_parts(P[i+1:], p)
def root(x, y, k, r): return place(Point(*fox.TAIL), x, y, k, r).coords[0]
