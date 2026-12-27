// The log as a real punched tape, drawn with WebGL 2: a curve in space, holes with a wall, the lamp of the reader behind them.
// It can be cut into pieces, and it heals. Nothing is drawn while nothing moves.

type V = [number, number, number];

// "THE QUICK BROWN FOX JUMPED OVER THE LAZY DOG'S BACK 1234567890" in the code of teleprinters, five bits a row.
const ROWS = [16, 20, 1, 4, 23, 7, 6, 14, 15, 4, 25, 10, 24, 19, 12, 4, 13, 24, 29, 4, 11, 7, 28, 22, 1, 9, 4, 24, 30, 1, 10, 4, 16, 20, 1, 4, 18, 3, 17, 21, 4, 9, 24, 26, 27, 5, 31, 5, 4, 25, 3, 14, 15,
  4, 27, 23, 19, 1, 10, 16, 21, 7, 6, 24, 22, 4];
const PITCH = 1 / 6.3; // from row to row; the tape is 1 wide
const TRACKS = [2.5, 1.5, -0.5, -1.5, -2.5]; // upwards; the small holes for the wheel sit at 0.5
const ATOMS = 12;
const OPEN = [6, 3, 9, 1, 8, 4, 11, 2, 7, 10, 5]; // which joint opens first
const FOV = 0.46;

const SPRING = { pull: 95, brake: 14.5 };
const TIME = { hold: 420, stagger: 85, lamp: 1250, run: 1350, heal: 1100 };

const CURVE = `
uniform float half_, low, bend;
vec3 C(float u){ float s=u/half_; return vec3(u*.92, low+half_*bend*(.085*sin(2.1*s+.7)+.03*s), half_*.55*sin(1.1*s)); }
float W(float u){ float s=u/half_; return -.30+1.05*smoothstep(-.35,-1.7,s)-.55*smoothstep(.55,1.7,s); }
void frame(float u, out vec3 c, out vec3 T, out vec3 B, out vec3 N){
  c=C(u); T=normalize(C(u+.02)-C(u-.02)); vec3 b=normalize(vec3(0,1,0)-T*T.y), n=cross(T,b); float w=W(u); B=cos(w)*b+sin(w)*n; N=cross(T,B); }`;

const TAPE_V = `#version 300 es
precision highp float; in vec2 a; uniform mat4 view; uniform vec2 span; uniform float wide; uniform vec3 pivot, move; uniform vec4 turn;
out vec2 t; out vec3 p, n, b, g; ${CURVE}
vec3 R(vec3 v){ return v+2.*cross(turn.xyz,cross(turn.xyz,v)+turn.w*v); }
void main(){ float u=mix(span.x,span.y,a.x); vec3 c,T,B,N; frame(u,c,T,B,N); vec3 x=R(c+B*a.y*wide-pivot)+pivot+move; t=vec2(u,a.y); p=x; n=R(N); b=R(B); g=R(T); gl_Position=view*vec4(x,1); }`;

const TAPE_F = `#version 300 es
precision highp float; precision highp int; in vec2 t; in vec3 p, n, b, g; out vec4 o;
uniform uint rows[${ROWS.length}]; uniform float head, count, light, bar; uniform vec3 eye, lamp;
float hash(vec2 v){ return fract(sin(dot(v,vec2(12.9898,78.233)))*43758.5453); }
void main(){
  if(bar>.5){ o=vec4(mix(vec3(.60,.27,.14),vec3(1.,.50,.22),light),1); return; }
  vec3 e=normalize(eye-p), N=normalize(n); float face=dot(e,N); vec3 M=face<0.?-N:N;
  vec2 k=vec2((t.x-head)/${PITCH.toFixed(6)}+count,t.y/${PITCH.toFixed(6)}), f=vec2(fract(k.x)-.5,k.y);
  float w=max(fwidth(k.x),fwidth(k.y))*.62, d=9., deep=9., i=floor(k.x);
  if(i<floor(count+.001)){
    vec2 far=.10*vec2(dot(e,normalize(g)),dot(e,normalize(b)))/max(abs(face),.25);
    uint r=rows[int(mod(i,${ROWS.length}.))]; float y[5]=float[5](${TRACKS.map((v) => v.toFixed(1)).join(',')});
    for(int j=0;j<5;j++) if(((r>>uint(j))&1u)==1u){ vec2 c=f-vec2(0,y[j]); d=min(d,length(c)-.36); deep=min(deep,length(c+far)-.36); }
    vec2 c=f-vec2(0,.5); d=min(d,length(c)-.17); deep=min(deep,length(c+far)-.17);
  }
  float solid=smoothstep(-w,w,d), wall=(1.-solid)*smoothstep(-w,w,deep), open=(1.-solid)*(1.-smoothstep(-w,w,deep));
  float lit=.5+.5*dot(M,normalize(vec3(-.45,.72,.52)));
  vec3 paper=mix(vec3(.47,.43,.56),vec3(1.,.975,.935),smoothstep(.15,.92,lit));
  paper*=1.-.10*pow(abs(t.y)*2.,4.)+.028*(hash(floor(t*vec2(38.,120.)))-.5);
  float q=length(p-lamp), near=exp(-q*q*1.15)*light;
  paper=mix(paper,vec3(1.,.66,.38),near*.72);
  vec3 side=mix(paper*.46,vec3(.95,.42,.16),near), through=mix(vec3(.90,.33,.09),vec3(1.,.90,.74),exp(-q*q*1.5))*exp(-q*q*.38)*light;
  o=vec4(paper*solid+side*wall+through*open,solid+wall);
}`;

const GLOW_V = `#version 300 es
precision highp float; in vec3 a; in vec3 m; uniform mat4 view; out vec3 k; void main(){ k=m; gl_Position=view*vec4(a,1); }`;
// m.z < 0: the glow around the lamp. Else a beam through a hole: across, along, strength.
const GLOW_F = `#version 300 es
precision highp float; in vec3 k; out vec4 o; uniform float light;
float hash(vec2 v){ return fract(sin(dot(v,vec2(12.9898,78.233)))*43758.5453); }
void main(){ float s; vec3 c;
  if(k.z<0.){ float r=length(k.xy); s=pow(max(1.-r,0.),2.4)*.62; c=mix(vec3(.78,.27,.08),vec3(1.,.55,.26),max(1.-r*2.2,0.)); s+=(hash(gl_FragCoord.xy)-.5)*.012*step(.004,s); }
  else { s=k.z*exp(-k.x*k.x*3.2)*pow(1.-k.y,1.7)*smoothstep(0.,.05,k.y); c=vec3(1.,.56,.27); }
  o=vec4(c*max(s,0.)*light,0); }`;

const add = (a: V, b: V, k = 1): V => [a[0] + b[0] * k, a[1] + b[1] * k, a[2] + b[2] * k];
const cross = (a: V, b: V): V => [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]];
const unit = (a: V): V => { const l = Math.hypot(...a) || 1; return [a[0] / l, a[1] / l, a[2] / l]; };
const step = (a: number, b: number, x: number) => { const k = Math.min(1, Math.max(0, (x - a) / (b - a))); return k * k * (3 - 2 * k); };
const chance = (i: number, k: number) => { const v = Math.sin(i * 127.1 + k * 311.7) * 43758.5453; return (v - Math.floor(v)) * 2 - 1; };

interface Atom { now: number[]; speed: number[]; goal: number[]; wait: number }
export interface Tape { cut(pieces: number): void; stop(): void }

export function tape(canvas: HTMLCanvasElement, still: boolean, ready: () => void): Tape | null {
  const gl = canvas.getContext('webgl2', { antialias: true, alpha: true, premultipliedAlpha: true, powerPreference: 'low-power' });
  if (!gl) return null;
  const build = (v: string, f: string) => {
    const p = gl.createProgram()!;
    for (const [type, text] of [[gl.VERTEX_SHADER, v], [gl.FRAGMENT_SHADER, f]] as const) { const s = gl.createShader(type)!; gl.shaderSource(s, text); gl.compileShader(s); gl.attachShader(p, s); }
    gl.linkProgram(p);
    if (!gl.getProgramParameter(p, gl.LINK_STATUS)) { console.error(gl.getProgramInfoLog(p), gl.getAttachedShaders(p)!.map((s) => gl.getShaderInfoLog(s)).join('\n')); return null; }
    const names = new Map<string, WebGLUniformLocation | null>();
    return { p, u: (n: string) => { if (!names.has(n)) names.set(n, gl.getUniformLocation(p, n)); return names.get(n)!; } };
  };
  const paper = build(TAPE_V, TAPE_F), glow = build(GLOW_V, GLOW_F);
  if (!paper || !glow) return null;

  const N = 40, strip = new Float32Array((N + 1) * 4);
  for (let i = 0; i <= N; i++) strip.set([i / N, -0.5, i / N, 0.5], i * 4);
  const mesh = gl.createVertexArray()!, buffer = gl.createBuffer()!; gl.bindVertexArray(mesh); gl.bindBuffer(gl.ARRAY_BUFFER, buffer); gl.bufferData(gl.ARRAY_BUFFER, strip, gl.STATIC_DRAW);
  const at = gl.getAttribLocation(paper.p, 'a'); gl.enableVertexAttribArray(at); gl.vertexAttribPointer(at, 2, gl.FLOAT, false, 0, 0);
  const beams = gl.createVertexArray()!, store = gl.createBuffer()!; gl.bindVertexArray(beams); gl.bindBuffer(gl.ARRAY_BUFFER, store);
  for (const [name, off] of [['a', 0], ['m', 12]] as const) { const l = gl.getAttribLocation(glow.p, name); gl.enableVertexAttribArray(l); gl.vertexAttribPointer(l, 3, gl.FLOAT, false, 24, off); }

  // --- what the picture depends on
  let wide = 1, high = 1, half = 5, low = -1, bend = 1, far = 14, head = 2;
  let count = still ? 58 : 40, light = still ? 1 : 0, run = still ? 58 : 40, lampOn = still, yaw = 0, pitch = 0, yawTo = 0, pitchTo = 0;
  let last = 0, asked = 0, seen = true, begun = 0, first = true, timers: number[] = [];
  const atoms: Atom[] = Array.from({ length: ATOMS }, () => ({ now: Array(9).fill(0), speed: Array(9).fill(0), goal: Array(9).fill(0), wait: 0 }));

  const curve = (u: number): V => { const s = u / half; return [u * 0.92, low + half * bend * (0.085 * Math.sin(2.1 * s + 0.7) + 0.03 * s), half * 0.55 * Math.sin(1.1 * s)]; };
  const twist = (u: number) => { const s = u / half; return -0.3 + 1.05 * (1 - step(-1.7, -0.35, s)) - 0.55 * step(0.55, 1.7, s); };
  const frame = (u: number) => {
    const c = curve(u), T = unit(add(curve(u + 0.02), curve(u - 0.02), -1)), b = unit([-T[0] * T[1], 1 - T[1] * T[1], -T[2] * T[1]]), n = cross(T, b), w = twist(u);
    const B = add([b[0] * Math.cos(w), b[1] * Math.cos(w), b[2] * Math.cos(w)], n, Math.sin(w)); return { c, T, B, N: cross(T, B) };
  };
  const ends = () => { const from = -half * 1.55, to = half * 1.5, cutTo = head + 0.42; return (i: number) => (i === 0 ? from : i === ATOMS ? to : -half * 0.98 + ((cutTo + half * 0.98) * i) / ATOMS); };

  function aim(pieces: number, slow: number) {
    const open = new Set(OPEN.slice(0, pieces - 1)), end = ends(); let from = 0;
    for (let i = 1; i <= ATOMS; i++) if (i === ATOMS || open.has(i)) {
      const a = Math.max(end(from), -half), b = Math.min(end(i), half), pivot = curve((a + b) / 2), k = from + 1, whole = pieces === 1 ? 0 : 1, size = Math.min(1, half / 5.5) * 0.55 + 0.45;
      const goal = [...pivot, whole * chance(k, 1) * 0.16 * size, whole * chance(k, 2) * 0.62 * size, whole * chance(k, 3) * 0.9 * size, whole * chance(k, 4) * 0.32, whole * chance(k, 5) * 0.42, whole * chance(k, 6) * 0.2];
      for (let j = from; j < i; j++) { atoms[j].goal = goal; atoms[j].wait = slow * j; }
      from = i;
    }
  }
  const settle = () => { for (const a of atoms) { a.now = [...a.goal]; a.speed.fill(0); a.wait = 0; } };

  function size() {
    const box = canvas.getBoundingClientRect(), ratio = Math.min(devicePixelRatio || 1, 2); wide = Math.max(1, box.width); high = Math.max(1, box.height);
    canvas.width = Math.round(wide * ratio); canvas.height = Math.round(high * ratio);
    const css = getComputedStyle(canvas), scale = Math.min(158, Math.max(82, wide * 0.098)); // pixels to the width of the tape
    half = wide / scale / 2; far = high / 2 / (scale * Math.tan(FOV / 2)); low = -(Number(css.getPropertyValue('--at') || 0.7) - 0.5) * high / scale; bend = Number(css.getPropertyValue('--bend') || 1);
    head = half * Number(css.getPropertyValue('--head') || 0.5);
  }

  function matrix(eye: V): Float32Array {
    const z = unit(eye), x = unit(cross([0, 1, 0], z)), y = cross(z, x), f = 1 / Math.tan(FOV / 2), a = wide / high, n = 0.5, r = 90, dot = (p: V) => -(p[0] * eye[0] + p[1] * eye[1] + p[2] * eye[2]);
    const A = (r + n) / (n - r), B = (2 * r * n) / (n - r), col = (i: number) => [x[i] * f / a, y[i] * f, z[i] * A, -z[i]];
    return new Float32Array([...col(0), ...col(1), ...col(2), dot(x) * f / a, dot(y) * f, dot(z) * A + B, -dot(z)]);
  }

  function draw() {
    const eye: V = [Math.sin(yaw) * Math.cos(pitch) * far, Math.sin(pitch) * far, Math.cos(yaw) * Math.cos(pitch) * far], view = matrix(eye), h = frame(head - 0.3), end = ends();
    const front = h.N[0] * (eye[0] - h.c[0]) + h.N[1] * (eye[1] - h.c[1]) + h.N[2] * (eye[2] - h.c[2]) > 0 ? 1 : -1, lamp = add(add(h.c, h.N, -0.62 * front), h.B, -0.12);
    gl!.viewport(0, 0, canvas.width, canvas.height); gl!.clearColor(0, 0, 0, 0); gl!.clear(gl!.COLOR_BUFFER_BIT); gl!.enable(gl!.BLEND); gl!.blendFunc(gl!.ONE, gl!.ONE_MINUS_SRC_ALPHA);

    // glow, then beams, in one buffer
    const data: number[] = [], toEye = unit(add(eye, lamp, -1)), sx = unit(cross([0, 1, 0], toEye)), sy = cross(toEye, sx), R = 3.6;
    const quad = (p: V[], m: V[]) => { for (const i of [0, 1, 2, 2, 1, 3]) data.push(...p[i], ...m[i]); };
    quad([[-1, -1], [1, -1], [-1, 1], [1, 1]].map(([a, b]) => add(add(lamp, sx, a * R), sy, b * R)), [[-1, -1, -1], [1, -1, -1], [-1, 1, -1], [1, 1, -1]]);
    const part = count - Math.floor(count);
    for (let j = 0; j < 13; j++) {
      const row = Math.floor(count) - 1 - j, u = head - (j + 0.5 + part) * PITCH, f = frame(u), bits = ROWS[((row % ROWS.length) + ROWS.length) % ROWS.length];
      for (let k = 0; k < 5; k++) if ((bits >> k) & 1) {
        const hole = add(f.c, f.B, TRACKS[k] * PITCH), way = unit(add(hole, lamp, -1)), tip = add(hole, way, 1.9), across = unit(cross(way, unit(add(eye, hole, -1)))), w = PITCH * 0.34, s = 0.42 * Math.exp(-j * 0.23);
        quad([add(hole, across, -w), add(hole, across, w), add(tip, across, -w * 3.4), add(tip, across, w * 3.4)], [[-1, 0, s], [1, 0, s], [-1, 1, s], [1, 1, s]]);
      }
    }
    gl!.useProgram(glow!.p); gl!.uniformMatrix4fv(glow!.u('view'), false, view); gl!.uniform1f(glow!.u('light'), light); gl!.bindVertexArray(beams); gl!.bindBuffer(gl!.ARRAY_BUFFER, store);
    gl!.bufferData(gl!.ARRAY_BUFFER, new Float32Array(data), gl!.DYNAMIC_DRAW); gl!.drawArrays(gl!.TRIANGLES, 0, 6);

    gl!.useProgram(paper!.p); const u = paper!.u; gl!.uniformMatrix4fv(u('view'), false, view); gl!.uniform1uiv(u('rows'), ROWS);
    for (const [k, v] of [['half_', half], ['low', low], ['bend', bend], ['head', head], ['count', count], ['light', light]] as const) gl!.uniform1f(u(k), v);
    gl!.uniform3fv(u('eye'), eye); gl!.uniform3fv(u('lamp'), lamp); gl!.bindVertexArray(mesh);
    const piece = (a: Atom, from: number, to: number, bar: number) => {
      const [px, py, pz, mx, my, mz, rx, ry, rz] = a.now, r = Math.hypot(rx, ry, rz), s = r > 1e-5 ? Math.sin(r / 2) / r : 0.5;
      gl!.uniform1f(u('bar'), bar); gl!.uniform1f(u('wide'), bar ? 1.42 : 1); gl!.uniform2f(u('span'), from, to); gl!.uniform3f(u('pivot'), px, py, pz); gl!.uniform3f(u('move'), mx, my, mz); gl!.uniform4f(u('turn'), rx * s, ry * s, rz * s, Math.cos(r / 2));
      gl!.drawArrays(gl!.TRIANGLE_STRIP, 0, (N + 1) * 2);
    };
    atoms.map((a, i) => ({ a, i })).sort((p, q) => p.a.now[2] + p.a.now[5] - q.a.now[2] - q.a.now[5]).forEach(({ a, i }) => { piece(a, end(i), end(i + 1), 0); if (i === ATOMS - 1) piece(a, head - 0.035, head + 0.035, 1); });

    gl!.useProgram(glow!.p); gl!.bindVertexArray(beams); gl!.drawArrays(gl!.TRIANGLES, 6, data.length / 6 - 6);
  }

  function tick(now: number) {
    asked = 0; const dt = Math.min(0.033, last ? (now - last) / 1000 : 0.016); last = now; let moving = false;
    for (const a of atoms) {
      if (a.wait > 0) { a.wait -= dt * 1000; moving = true; continue; }
      for (let i = 0; i < 9; i++) for (let s = 0; s < 2; s++) { a.speed[i] += ((a.goal[i] - a.now[i]) * SPRING.pull - a.speed[i] * SPRING.brake) * dt / 2; a.now[i] += a.speed[i] * dt / 2; }
      if (a.now.some((v, i) => Math.abs(v - a.goal[i]) > 4e-4 || Math.abs(a.speed[i]) > 2e-3)) moving = true; else a.now = [...a.goal];
    }
    const ease = (from: number, to: number, speed: number, end: number) => { const v = from + (to - from) * (1 - Math.exp(-dt * speed)); if (Math.abs(to - v) < end) return to; moving = true; return v; };
    light = ease(light, lampOn ? 1 : 0, lampOn ? 5 : 11, 2e-3); count = ease(count, run + Math.min(scrollY, 2400) * 0.018, 2.6, 4e-3); yaw = ease(yaw, yawTo, 3.2, 2e-4); pitch = ease(pitch, pitchTo, 3.2, 2e-4);
    draw(); if (first) { first = false; ready(); }
    if (moving && seen) ask(); else last = 0;
  }
  const ask = () => { if (!asked && seen) asked = requestAnimationFrame(tick); };
  const later = (ms: number, what: () => void) => timers.push(window.setTimeout(() => { what(); ask(); }, ms));

  const resize = new ResizeObserver(() => { size(); aim(pieces, 0); settle(); if (still) { draw(); ready(); } else ask(); });
  let pieces = still ? 1 : ATOMS; size(); aim(pieces, 0); settle(); resize.observe(canvas);
  const eyes = new IntersectionObserver(([e]) => { seen = e.isIntersecting; if (seen && !still) ask(); }); eyes.observe(canvas);
  if (!still) {
    begun = TIME.hold; later(begun, () => { pieces = 1; aim(1, TIME.stagger); }); later(begun + TIME.lamp, () => { lampOn = true; }); later(begun + TIME.run, () => { run = 62; });
    addEventListener('scroll', ask, { passive: true });
    if (matchMedia('(pointer: fine)').matches) addEventListener('pointermove', (e) => { yawTo = (e.clientX / innerWidth - 0.5) * 0.09; pitchTo = (e.clientY / innerHeight - 0.5) * 0.05; ask(); }, { passive: true });
  }
  return {
    cut(n) {
      timers.forEach(clearTimeout); timers = []; pieces = n; aim(n, 0); lampOn = n === 1;
      if (still) { settle(); light = lampOn ? 1 : 0; draw(); return; }
      ask(); if (n > 1) later(TIME.heal, () => { pieces = 1; aim(1, 38); canvas.dispatchEvent(new Event('whole')); later(520, () => { lampOn = true; run += 9; }); });
    },
    stop() { timers.forEach(clearTimeout); cancelAnimationFrame(asked); resize.disconnect(); eyes.disconnect(); },
  };
}
