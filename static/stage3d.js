// Parity-style 3D stage: low-poly EV chargers, cars and a pastel skyline,
// rendered with three.js (served locally from /static, no CDN).
// Exposes window.ParityStage.create(container, {mode, onSelect}) -> {update(items), destroy()}
//   item = {id, status:'online'|'offline', charging:bool, alert:'none'|'warning'|'critical',
//           tip:'<html string, already escaped>', decor:bool}
import * as THREE from './three.module.min.js';

const C = {
  graphite: 0x45444b, plinth: 0x3a3a40, panel: 0xf3f3f6, orange: 0xf59a1f, indigo: 0x4f5bd9,
  ok: 0x1fb56a, off: 0x9aa1ab, warn: 0xf2b01e, crit: 0xe5483a,
  carA: 0xf6b45a, carB: 0x8ec9f2, carC: 0xf4f4f6, glass: 0x9ccbec, tyre: 0x2b2b30,
};
const mat = (color, o = {}) => new THREE.MeshStandardMaterial({ color, roughness: 0.55, metalness: 0.05, ...o });

function rrShape(w, h, r) {
  const s = new THREE.Shape(), x = -w / 2, y = -h / 2;
  s.moveTo(x + r, y); s.lineTo(x + w - r, y); s.quadraticCurveTo(x + w, y, x + w, y + r);
  s.lineTo(x + w, y + h - r); s.quadraticCurveTo(x + w, y + h, x + w - r, y + h);
  s.lineTo(x + r, y + h); s.quadraticCurveTo(x, y + h, x, y + h - r);
  s.lineTo(x, y + r); s.quadraticCurveTo(x, y, x + r, y);
  return s;
}
function roundedBox(w, h, d, r, b = 0.025) {
  const iw = w - 2 * b, ih = h - 2 * b, id = Math.max(0.001, d - 2 * b);
  const g = new THREE.ExtrudeGeometry(rrShape(iw, ih, Math.max(0.001, r - b)), {
    depth: id, bevelEnabled: true, bevelThickness: b, bevelSize: b, bevelSegments: 3, curveSegments: 8,
  });
  g.translate(0, 0, -id / 2);
  return g;
}
function boltShape() {
  const p = [[0.10, 0.5], [-0.22, -0.05], [-0.02, -0.05], [-0.10, -0.5], [0.22, 0.08], [0.02, 0.08], [0.14, 0.5]];
  const s = new THREE.Shape();
  p.forEach(([x, y], i) => (i ? s.lineTo(x, y) : s.moveTo(x, y)));
  s.closePath();
  return s;
}
function radialTexture(stops) {
  const c = document.createElement('canvas'); c.width = c.height = 128;
  const x = c.getContext('2d'), g = x.createRadialGradient(64, 64, 0, 64, 64, 64);
  stops.forEach(([o, col]) => g.addColorStop(o, col));
  x.fillStyle = g; x.fillRect(0, 0, 128, 128);
  const t = new THREE.CanvasTexture(c); t.colorSpace = THREE.SRGBColorSpace; return t;
}
const TEX = {};
function tex(name) {
  if (TEX[name]) return TEX[name];
  if (name === 'glow') TEX[name] = radialTexture([[0, 'rgba(255,255,255,1)'], [0.4, 'rgba(255,255,255,.45)'], [1, 'rgba(255,255,255,0)']]);
  if (name === 'shadow') TEX[name] = radialTexture([[0, 'rgba(40,60,95,.34)'], [0.6, 'rgba(40,60,95,.14)'], [1, 'rgba(40,60,95,0)']]);
  if (name === 'ground') TEX[name] = radialTexture([[0, 'rgba(255,255,255,1)'], [0.78, 'rgba(228,242,252,1)'], [1, 'rgba(228,242,252,0)']]);
  return TEX[name];
}
function rng(seed) { let s = seed >>> 0; return () => ((s = (s * 1664525 + 1013904223) >>> 0) / 4294967296); }

function buildCharger(carColor) {
  const g = new THREE.Group();
  const plinth = new THREE.Mesh(roundedBox(0.95, 0.1, 0.7, 0.05, 0.02), mat(C.plinth));
  plinth.position.y = 0.05; g.add(plinth);
  const bodyG = new THREE.Group(); bodyG.position.y = 0.1; g.add(bodyG);
  const body = new THREE.Mesh(roundedBox(0.64, 1.6, 0.44, 0.14), mat(C.graphite, { roughness: 0.42 }));
  body.position.y = 0.8; bodyG.add(body);
  const panel = new THREE.Mesh(roundedBox(0.5, 1.2, 0.04, 0.09, 0.015), mat(C.panel, { roughness: 0.6 }));
  panel.position.set(0, 0.76, 0.225); bodyG.add(panel);
  const screenMat = new THREE.MeshStandardMaterial({ color: 0x2a2a2e, emissive: C.orange, emissiveIntensity: 0.7, roughness: 0.4 });
  const screen = new THREE.Mesh(roundedBox(0.34, 0.2, 0.03, 0.05, 0.01), screenMat);
  screen.position.set(0, 1.16, 0.25); bodyG.add(screen);
  const bg = new THREE.ExtrudeGeometry(boltShape(), { depth: 0.015, bevelEnabled: false });
  bg.scale(0.34, 0.34, 1);
  const boltMat = mat(C.orange, { emissive: C.orange, emissiveIntensity: 0.25 });
  const bolt = new THREE.Mesh(bg, boltMat); bolt.position.set(0, 0.74, 0.245); bodyG.add(bolt);
  const port = new THREE.Mesh(new THREE.CylinderGeometry(0.07, 0.07, 0.03, 20), mat(0x2b2b30));
  port.rotation.x = Math.PI / 2; port.position.set(0, 0.42, 0.25); bodyG.add(port);
  const capMat = new THREE.MeshStandardMaterial({ color: C.off, emissive: C.off, emissiveIntensity: 0.8, roughness: 0.3 });
  const cap = new THREE.Mesh(new THREE.CylinderGeometry(0.17, 0.2, 0.07, 28), capMat);
  cap.position.y = 1.635; bodyG.add(cap);
  const glowMat = new THREE.SpriteMaterial({ map: tex('glow'), color: C.off, transparent: true, opacity: 0.5, depthWrite: false });
  const glow = new THREE.Sprite(glowMat); glow.scale.set(1.5, 1.5, 1); glow.position.y = 1.95; g.add(glow);
  const shadow = new THREE.Mesh(new THREE.PlaneGeometry(1.9, 1.5), new THREE.MeshBasicMaterial({ map: tex('shadow'), transparent: true, depthWrite: false }));
  shadow.rotation.x = -Math.PI / 2; shadow.position.set(0.05, 0.004, 0.1); g.add(shadow);
  const ringMat = new THREE.MeshBasicMaterial({ color: C.crit, transparent: true, opacity: 0, depthWrite: false, side: THREE.DoubleSide });
  const ring = new THREE.Mesh(new THREE.RingGeometry(0.5, 0.58, 48), ringMat);
  ring.rotation.x = -Math.PI / 2; ring.position.y = 0.012; g.add(ring);
  const hit = new THREE.Mesh(new THREE.BoxGeometry(1.1, 2.1, 1.0), new THREE.MeshBasicMaterial({ transparent: true, opacity: 0, depthWrite: false }));
  hit.position.y = 1.0; g.add(hit);

  // car (parks in front of the charger; nose towards the charger)
  const car = new THREE.Group(); car.position.set(0, 0, 1.85); car.scale.setScalar(0.001); car.visible = false; g.add(car);
  const bodyMat = mat(carColor, { roughness: 0.4 });
  const cb = new THREE.Mesh(roundedBox(0.84, 0.34, 1.5, 0.14), bodyMat); cb.position.y = 0.34; car.add(cb);
  const cabin = new THREE.Mesh(roundedBox(0.72, 0.3, 0.82, 0.13), mat(C.glass, { roughness: 0.2, metalness: 0.2 }));
  cabin.position.set(0, 0.62, 0.1); car.add(cabin);
  const roof = new THREE.Mesh(roundedBox(0.7, 0.05, 0.74, 0.1, 0.015), bodyMat); roof.position.set(0, 0.79, 0.1); car.add(roof);
  [[-0.43, -0.5], [0.43, -0.5], [-0.43, 0.5], [0.43, 0.5]].forEach(([x, z]) => {
    const w = new THREE.Mesh(new THREE.CylinderGeometry(0.17, 0.17, 0.12, 20), mat(C.tyre, { roughness: 0.8 }));
    w.rotation.z = Math.PI / 2; w.position.set(x, 0.17, z); car.add(w);
  });
  [-0.26, 0.26].forEach((x) => {
    const l = new THREE.Mesh(new THREE.BoxGeometry(0.16, 0.06, 0.03), new THREE.MeshBasicMaterial({ color: 0xfff1c4 }));
    l.position.set(x, 0.38, -0.76); car.add(l);
  });
  const carShadow = new THREE.Mesh(new THREE.PlaneGeometry(1.7, 2.4), new THREE.MeshBasicMaterial({ map: tex('shadow'), transparent: true, depthWrite: false }));
  carShadow.rotation.x = -Math.PI / 2; carShadow.position.y = 0.004; car.add(carShadow);
  const portGlow = new THREE.Mesh(new THREE.SphereGeometry(0.045, 12, 12), new THREE.MeshBasicMaterial({ color: C.ok }));
  portGlow.position.set(0.25, 0.36, -0.76); car.add(portGlow);

  const cableMat = mat(0x2b2b2f, { roughness: 0.7 });
  const plug = new THREE.Mesh(roundedBox(0.09, 0.16, 0.09, 0.03, 0.01), mat(0x2b2b2f));
  g.add(plug);
  const particles = [];
  for (let i = 0; i < 7; i++) {
    const p = new THREE.Mesh(new THREE.SphereGeometry(0.035, 10, 10), new THREE.MeshBasicMaterial({ color: C.orange }));
    p.visible = false; g.add(p); particles.push(p);
  }
  return { g, bodyG, plinth, capMat, glowMat, glow, screenMat, boltMat, ring, ringMat, hit, car, carPort: portGlow, cableMat, plug, particles, cable: null, curve: null };
}

const START = new THREE.Vector3(0, 0.54, 0.27);
function setCable(S, charging) {
  if (S.cable) { S.g.remove(S.cable); S.cable.geometry.dispose(); S.cable = null; }
  let pts;
  if (charging) {
    pts = [START, new THREE.Vector3(0.02, 0.32, 0.55), new THREE.Vector3(0.16, 0.2, 1.0), new THREE.Vector3(0.25, 0.36, 1.08)];
  } else {
    pts = [START, new THREE.Vector3(0.02, 0.38, 0.38), new THREE.Vector3(0.22, 0.34, 0.38), new THREE.Vector3(0.33, 0.62, 0.2)];
  }
  const curve = new THREE.CatmullRomCurve3(pts);
  S.curve = curve;
  S.cable = new THREE.Mesh(new THREE.TubeGeometry(curve, 28, 0.02, 8, false), S.cableMat);
  S.g.add(S.cable);
  const end = pts[pts.length - 1];
  S.plug.position.copy(end); S.plug.position.y += charging ? 0 : -0.04;
}

function create(container, opts = {}) {
  const mode = opts.mode || 'fleet';
  const hero = mode === 'hero';
  const renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true, powerPreference: 'high-performance' });
  renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
  renderer.setClearColor(0x000000, 0);
  renderer.outputColorSpace = THREE.SRGBColorSpace;
  renderer.domElement.style.cssText = 'display:block;width:100%;height:100%;touch-action:pan-y';
  container.appendChild(renderer.domElement);
  const tip = document.createElement('div'); tip.className = 'stage-tip'; container.appendChild(tip);
  const labels = document.createElement('div'); labels.className = 'stage-labels'; container.appendChild(labels);

  const scene = new THREE.Scene();
  scene.fog = new THREE.Fog(0xeaf5fd, 14, 46);
  scene.add(new THREE.HemisphereLight(0xffffff, 0xcfe6f7, 1.15));
  const sun = new THREE.DirectionalLight(0xffffff, 1.5); sun.position.set(-4, 9, 7); scene.add(sun);
  const rim = new THREE.DirectionalLight(0xbcd9f5, 0.6); rim.position.set(6, 4, -6); scene.add(rim);
  const camera = new THREE.PerspectiveCamera(hero ? 30 : 32, 1, 0.1, 120);

  const world = new THREE.Group(); scene.add(world);
  const ground = new THREE.Mesh(new THREE.PlaneGeometry(2, 2), new THREE.MeshBasicMaterial({ map: tex('ground'), transparent: true, depthWrite: false }));
  ground.rotation.x = -Math.PI / 2; ground.position.y = -0.004; world.add(ground);
  const backdrop = new THREE.Group(); world.add(backdrop);
  const clouds = new THREE.Group(); world.add(clouds);
  const chargersG = new THREE.Group(); world.add(chargersG);

  const state = { items: new Map(), order: [], cx: 0, cz: 0, W: 6, D: 4, yaw: 0, userYaw: 0, hover: null, t0: performance.now() };
  const pickables = [];
  let carIdx = 0;

  function layoutBackdrop() {
    backdrop.clear(); clouds.clear();
    const r = rng(7), cols = [0xcfe6f7, 0xbcdcf3, 0xdcecf8, 0xc8e1f5];
    const span = Math.max(state.W, 9) * 1.6, zb = state.cz - state.D / 2 - (hero ? 4 : 3.5);
    const n = hero ? 16 : 11;
    for (let i = 0; i < n; i++) {
      const w = 0.9 + r() * 1.2, h = (hero ? 1.5 : 1.4) + r() * (hero ? 3.0 : 2.6), d = 0.9 + r() * 1.0;
      const b = new THREE.Mesh(new THREE.BoxGeometry(w, h, d), mat(cols[(r() * cols.length) | 0], { roughness: 0.9, metalness: 0 }));
      b.position.set(state.cx - span / 2 + (i + r() * 0.6) * (span / n), h / 2, zb - r() * 3.2);
      backdrop.add(b);
    }
    for (let i = 0; i < 4; i++) {
      const c = new THREE.Group();
      [[0, 0, 0, 1], [0.7, -0.05, 0.1, 0.75], [-0.7, -0.08, 0, 0.7]].forEach(([x, y, z, s]) => {
        const m = new THREE.Mesh(new THREE.SphereGeometry(0.55 * s, 14, 10), new THREE.MeshBasicMaterial({ color: 0xffffff, transparent: true, opacity: 0.92, fog: false }));
        m.scale.set(1.5, 0.55, 0.8); m.position.set(x, y, z); c.add(m);
      });
      c.position.set(state.cx - span / 2 + r() * span, 4.8 + r() * 2.2, zb - 4 - r() * 2);
      c.userData.speed = 0.12 + r() * 0.14; clouds.add(c);
    }
    const R = Math.max(state.W, state.D) * 0.9 + 4;
    ground.scale.set(R * 1.45, R, 1); ground.position.x = state.cx; ground.position.z = state.cz;
  }

  function layout() {
    const n = state.order.length;
    const cols = hero ? Math.max(n, 1) : n <= 3 ? Math.max(n, 1) : n <= 8 ? 4 : Math.min(8, Math.ceil(Math.sqrt(n * 1.6)));
    const rows = Math.ceil(n / cols), sx = hero ? 2.4 : 2.7, sz = 3.7;
    state.W = (cols - 1) * sx + 3; state.D = (rows - 1) * sz + 3.6;
    state.order.forEach((id, i) => {
      const S = state.items.get(id), c = i % cols, r = Math.floor(i / cols);
      const rowCount = Math.min(cols, n - r * cols);
      S.g.position.set((c - (rowCount - 1) / 2) * sx, 0, (r - (rows - 1) / 2) * sz);
    });
    state.cx = 0; state.cz = 0.9;
    layoutBackdrop();
    fit();
  }

  function fit() {
    const w = container.clientWidth || 600, h = container.clientHeight || 340;
    camera.aspect = w / h;
    const vf = THREE.MathUtils.degToRad(camera.fov), hf = 2 * Math.atan(Math.tan(vf / 2) * camera.aspect);
    const el = hero ? 0.30 : 0.42;
    const needW = (state.W / 2 + 1.2) / Math.tan(hf / 2);
    const needH = hero ? (state.D / 2 + 2) / Math.tan(vf / 2) * 0.7 : (state.D / 2 + 3.2) / Math.tan(vf / 2) * 0.62;
    state.dist = Math.max(needW, needH, hero ? 8 : 7) * (hero ? 1.0 : 1.04);
    state.el = el;
    camera.updateProjectionMatrix();
  }
  function resize() {
    const w = container.clientWidth, h = container.clientHeight;
    if (!w || !h) return;
    renderer.setSize(w, h, false); fit();
  }
  const ro = new ResizeObserver(resize); ro.observe(container);

  function setLabel(S, show) {
    if (!S.label) return;
    S.label.style.display = show ? '' : 'none';
  }

  function update(items) {
    const seen = new Set();
    items.forEach((it) => {
      seen.add(it.id);
      let S = state.items.get(it.id);
      if (!S) {
        const cols = [C.carA, C.carB, C.carC];
        S = buildCharger(cols[carIdx++ % cols.length]);
        S.id = it.id; S.phase = Math.random() * 6.28; S.carS = 0; S.cap = new THREE.Color(C.off); S.capT = new THREE.Color(C.off);
        S.hit.userData.id = it.id; pickables.push(S.hit);
        setCable(S, false); S.charging = false;
        chargersG.add(S.g); state.items.set(it.id, S); state.order.push(it.id);
        if (!hero) {
          S.label = document.createElement('div'); S.label.className = 'stage-label'; S.label.textContent = it.id; labels.appendChild(S.label);
        }
        state.dirty = true;
      }
      S.status = it.status; S.alert = it.alert || 'none'; S.tip = it.tip || ''; S.decor = !!it.decor;
      const charging = !!it.charging && it.status === 'online';
      if (charging !== S.charging) { S.charging = charging; setCable(S, charging); }
      let col = C.off;
      if (it.status === 'online') col = charging ? C.indigo : C.ok;
      if (S.alert === 'critical') col = C.crit; else if (S.alert === 'warning' && it.status === 'online') col = C.warn;
      S.capT.setHex(col);
      S.screenMat.emissiveIntensity = it.status === 'online' ? 0.75 : 0.0;
      S.boltMat.emissiveIntensity = it.status === 'online' ? 0.35 : 0.0;
      S.boltMat.color.setHex(it.status === 'online' ? C.orange : 0xb9bdc4);
    });
    for (const id of [...state.order]) {
      if (!seen.has(id)) {
        const S = state.items.get(id);
        chargersG.remove(S.g); pickables.splice(pickables.indexOf(S.hit), 1);
        if (S.label) S.label.remove();
        state.items.delete(id); state.order.splice(state.order.indexOf(id), 1); state.dirty = true;
      }
    }
    if (state.dirty) { state.dirty = false; layout(); }
  }

  // ---- interaction ----
  const ray = new THREE.Raycaster(), ptr = new THREE.Vector2();
  let dragging = false, lastX = 0, moved = 0;
  const dom = renderer.domElement;
  function pick(e) {
    const r = dom.getBoundingClientRect();
    ptr.set(((e.clientX - r.left) / r.width) * 2 - 1, -((e.clientY - r.top) / r.height) * 2 + 1);
    ray.setFromCamera(ptr, camera);
    const hits = ray.intersectObjects(pickables, false);
    return hits.length ? hits[0].object.userData.id : null;
  }
  if (!hero) {
    dom.addEventListener('pointerdown', (e) => { dragging = true; lastX = e.clientX; moved = 0; dom.setPointerCapture(e.pointerId); });
    dom.addEventListener('pointerup', (e) => {
      dragging = false;
      if (moved < 5 && opts.onSelect) { const id = pick(e); if (id) opts.onSelect(id); }
    });
    dom.addEventListener('pointermove', (e) => {
      if (dragging) { const dx = e.clientX - lastX; lastX = e.clientX; moved += Math.abs(dx); state.userYaw = THREE.MathUtils.clamp(state.userYaw + dx * 0.006, -0.9, 0.9); return; }
      const id = pick(e); state.hover = id; dom.style.cursor = id ? 'pointer' : 'grab';
      const S = id && state.items.get(id);
      if (S && S.tip) {
        const r = container.getBoundingClientRect();
        tip.innerHTML = S.tip; tip.style.display = 'block';
        tip.style.left = Math.min(e.clientX - r.left + 14, r.width - tip.offsetWidth - 8) + 'px';
        tip.style.top = Math.max(8, e.clientY - r.top - tip.offsetHeight - 12) + 'px';
      } else tip.style.display = 'none';
    });
    dom.addEventListener('pointerleave', () => { state.hover = null; tip.style.display = 'none'; });
    dom.addEventListener('dblclick', () => { state.userYaw = 0; });
  }

  // ---- render loop ----
  const tmp = new THREE.Vector3(), tgt = new THREE.Vector3();
  let raf = 0, alive = true;
  function frame(now) {
    if (!alive) return;
    raf = requestAnimationFrame(frame);
    if (document.hidden || !container.offsetParent) return;
    const t = (now - state.t0) / 1000;
    const yaw = (hero ? Math.sin(t * 0.18) * 0.38 : Math.sin(t * 0.12) * 0.07) + state.userYaw;
    state.yaw += (yaw - state.yaw) * 0.08;
    tgt.set(state.cx, hero ? 1.0 : 0.85, state.cz);
    const cy = Math.cos(state.el), sy = Math.sin(state.el);
    camera.position.set(tgt.x + state.dist * Math.sin(state.yaw) * cy, tgt.y + state.dist * sy, tgt.z + state.dist * Math.cos(state.yaw) * cy);
    camera.lookAt(tgt);

    clouds.children.forEach((c) => { c.position.x += c.userData.speed * 0.016; if (c.position.x > state.cx + state.W * 1.2 + 8) c.position.x = state.cx - state.W * 1.2 - 8; });
    state.items.forEach((S) => {
      S.cap.lerp(S.capT, 0.12);
      const online = S.status === 'online';
      const crit = S.alert === 'critical', warn = S.alert === 'warning';
      const pulse = crit ? 0.65 + 0.35 * Math.sin(t * 7 + S.phase) : warn ? 0.7 + 0.3 * Math.sin(t * 4 + S.phase) : online ? 0.85 + 0.15 * Math.sin(t * 2.2 + S.phase) : 0.55;
      S.capMat.color.copy(S.cap); S.capMat.emissive.copy(S.cap); S.capMat.emissiveIntensity = pulse;
      S.glowMat.color.copy(S.cap); S.glowMat.opacity = (online || crit ? 0.55 : 0.25) * pulse + 0.1;
      const gs = 1.35 + 0.25 * pulse; S.glow.scale.set(gs, gs, 1);
      S.bodyG.rotation.z = crit ? Math.sin(t * 22 + S.phase) * 0.012 : 0;
      S.plinth.material.emissive.setHex(state.hover === S.id ? 0xf59a1f : 0x000000);
      S.plinth.material.emissiveIntensity = state.hover === S.id ? 0.55 : 0;
      if (crit) {
        const k = (t * 0.9 + S.phase) % 1;
        S.ring.scale.setScalar(1 + k * 2.4); S.ringMat.opacity = 0.55 * (1 - k);
      } else S.ringMat.opacity = 0;
      const target = S.charging ? 1 : 0;
      S.carS += (target - S.carS) * 0.07;
      S.car.visible = S.carS > 0.02; S.car.scale.setScalar(Math.max(0.001, S.carS));
      S.car.position.z = 1.85 + (1 - S.carS) * 2.4;
      S.carPort.material.color.setHex(S.charging ? C.ok : C.off);
      S.particles.forEach((p, i) => {
        const show = S.charging && S.carS > 0.9;
        p.visible = show;
        if (show) { p.position.copy(S.curve.getPoint(((t * 0.55 + i / S.particles.length) % 1))); p.scale.setScalar(0.8 + 0.5 * Math.sin(t * 8 + i)); }
      });
      if (S.label) {
        tmp.copy(S.g.position); tmp.y = 2.25; tmp.project(camera);
        const w = container.clientWidth, h = container.clientHeight;
        S.label.style.transform = `translate(-50%,-100%) translate(${((tmp.x + 1) / 2) * w}px,${((-tmp.y + 1) / 2) * h}px)`;
        S.label.classList.toggle('alert', crit); S.label.classList.toggle('off', !online);
      }
    });
    renderer.render(scene, camera);
  }
  resize();
  raf = requestAnimationFrame(frame);
  return {
    update,
    destroy() { alive = false; cancelAnimationFrame(raf); ro.disconnect(); renderer.dispose(); container.innerHTML = ''; },
    canvas: dom,
  };
}

window.ParityStage = { create };
document.dispatchEvent(new Event('parity-stage-ready'));
