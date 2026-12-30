<script setup lang="ts">
import { onMounted, onUnmounted, ref } from 'vue';
import { MOTION_EVENT, isMotionAllowed } from './motion';

const canvasRef = ref<HTMLCanvasElement | null>(null);

type CloudColor = 'cyan' | 'amber' | 'emerald' | 'rose';

interface CloudService {
  label: string;
  color: CloudColor;
}

interface Palette {
  cyan: string;
  amber: string;
  emerald: string;
  rose: string;
  lineBase: string;
  isDark: boolean;
}

interface GraphNode {
  x: number;
  y: number;
  vx: number;
  vy: number;
  r: number;
  service: CloudService;
  glow: number;
}

interface GraphPacket {
  from: number;
  to: number;
  t: number;
  speed: number;
  color: CloudColor;
}

interface PulseRing {
  x: number;
  y: number;
  r: number;
  maxR: number;
  color: CloudColor;
  hit: Set<number>;
}

const CLOUD_SERVICES: ReadonlyArray<CloudService> = [
  // AWS
  { label: 'S3', color: 'amber' },
  { label: 'SQS', color: 'amber' },
  { label: 'DDB', color: 'amber' },
  { label: 'λ', color: 'amber' },
  { label: 'SNS', color: 'amber' },
  { label: 'IAM', color: 'amber' },
  { label: 'KMS', color: 'amber' },
  { label: 'EC2', color: 'amber' },
  { label: 'RDS', color: 'amber' },
  { label: 'SFN', color: 'amber' },
  // Azure
  { label: 'BLOB', color: 'cyan' },
  { label: 'QUEUE', color: 'cyan' },
  { label: 'COSMOS', color: 'cyan' },
  { label: 'SBUS', color: 'cyan' },
  // GCP
  { label: 'GCS', color: 'emerald' },
  { label: 'PUBSUB', color: 'emerald' },
  { label: 'FIRESTORE', color: 'emerald' },
  { label: 'DNS', color: 'emerald' },
  // OCI
  { label: 'OBJ', color: 'rose' },
  { label: 'OCI-IAM', color: 'rose' },
  { label: 'VCN', color: 'rose' },
];

const GRAPH_COUNT = 46;
const GRAPH_EDGE_DIST = 175;
const HOVER_RADIUS = 185;
const MAX_PACKETS = 16;
const MAX_PULSE_PACKETS = 22;
const LABEL_FONT = '500 9px "IBM Plex Mono", ui-monospace, SFMono-Regular, Menlo, monospace';

function readPalette(): Palette {
  const isDark = document.documentElement.classList.contains('dark');
  if (isDark) {
    return {
      cyan: '56, 189, 248',
      amber: '245, 158, 11',
      emerald: '52, 211, 153',
      rose: '251, 113, 133',
      lineBase: '148, 163, 184',
      isDark: true,
    };
  }
  return {
    cyan: '2, 132, 199',
    amber: '217, 119, 6',
    emerald: '5, 150, 105',
    rose: '225, 29, 72',
    lineBase: '51, 65, 85',
    isDark: false,
  };
}

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a |= 0;
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

let cleanup: (() => void) | null = null;

onMounted(() => {
  const canvas = canvasRef.value;
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  if (!ctx) return;

  let width = 1;
  let height = 1;
  let dpr = 1;
  let palette = readPalette();
  let rafId: number | null = null;
  let lastTs = 0;
  let packetCooldown = 0;

  const pointer = { x: -9999, y: -9999, active: false };
  let nodes: GraphNode[] = [];
  let packets: GraphPacket[] = [];
  let pulses: PulseRing[] = [];

  const spawnPacket = (rng: () => number = Math.random, limit = MAX_PACKETS) => {
    if (nodes.length < 2 || packets.length >= limit) return;
    const fromIdx = Math.floor(rng() * nodes.length);
    const a = nodes[fromIdx];
    const neighbors: number[] = [];
    for (let j = 0; j < nodes.length; j += 1) {
      if (j === fromIdx) continue;
      const b = nodes[j];
      if (Math.hypot(a.x - b.x, a.y - b.y) < GRAPH_EDGE_DIST) {
        neighbors.push(j);
      }
    }
    if (neighbors.length === 0) return;
    const toIdx = neighbors[Math.floor(rng() * neighbors.length)];
    packets.push({
      from: fromIdx,
      to: toIdx,
      t: rng() * 0.25,
      speed: 0.008 + rng() * 0.01,
      color: a.service.color,
    });
  };

  const initGraph = () => {
    const rng = mulberry32(8001);
    nodes = [];
    packets = [];
    pulses = [];
    for (let i = 0; i < GRAPH_COUNT; i += 1) {
      const depth = rng();
      const speed = 0.06 + depth * 0.12;
      const theta = rng() * Math.PI * 2;
      nodes.push({
        x: rng() * width,
        y: rng() * height,
        vx: Math.cos(theta) * speed,
        vy: Math.sin(theta) * speed,
        r: 2 + depth * 2,
        service: CLOUD_SERVICES[i % CLOUD_SERVICES.length],
        glow: 0,
      });
    }
    for (let i = 0; i < 6; i += 1) {
      spawnPacket(rng);
    }
  };

  const stepGraphNodes = (dtFactor: number) => {
    for (const n of nodes) {
      n.x += n.vx * dtFactor;
      n.y += n.vy * dtFactor;
      if (n.x < -36) n.x = width + 36;
      if (n.x > width + 36) n.x = -36;
      if (n.y < -36) n.y = height + 36;
      if (n.y > height + 36) n.y = -36;
      n.glow = Math.max(0, n.glow - 0.016 * dtFactor);
    }
  };

  const stepPulses = (dtFactor: number) => {
    for (let i = pulses.length - 1; i >= 0; i -= 1) {
      const p = pulses[i];
      p.r += 5.2 * dtFactor;
      const alpha = Math.max(0, 1 - p.r / p.maxR);
      ctx.beginPath();
      ctx.arc(p.x, p.y, p.r, 0, Math.PI * 2);
      ctx.strokeStyle = `rgba(${palette[p.color]}, ${(alpha * 0.34).toFixed(3)})`;
      ctx.lineWidth = 1.25;
      ctx.stroke();

      for (let idx = 0; idx < nodes.length; idx += 1) {
        if (p.hit.has(idx)) continue;
        const n = nodes[idx];
        const d = Math.hypot(n.x - p.x, n.y - p.y);
        if (d <= p.r && d >= p.r - 22) {
          p.hit.add(idx);
          n.glow = 1;
          if (Math.random() < 0.4) spawnPacket(Math.random, MAX_PULSE_PACKETS);
        }
      }
      if (p.r >= p.maxR) pulses.splice(i, 1);
    }
  };

  const drawEdges = () => {
    const baseAlpha = palette.isDark ? 0.13 : 0.1;
    ctx.lineWidth = 1;
    for (let i = 0; i < nodes.length; i += 1) {
      const a = nodes[i];
      for (let j = i + 1; j < nodes.length; j += 1) {
        const b = nodes[j];
        const d = Math.hypot(a.x - b.x, a.y - b.y);
        if (d >= GRAPH_EDGE_DIST) continue;
        const prox = 1 - d / GRAPH_EDGE_DIST;
        const midDist = Math.hypot((a.x + b.x) * 0.5 - pointer.x, (a.y + b.y) * 0.5 - pointer.y);
        const hoverBoost = pointer.active && midDist < 175 ? 0.22 : 0;
        const rgb = hoverBoost > 0 ? palette.cyan : palette.lineBase;
        ctx.beginPath();
        ctx.moveTo(a.x, a.y);
        ctx.lineTo(b.x, b.y);
        ctx.strokeStyle = `rgba(${rgb}, ${(prox * baseAlpha + hoverBoost * prox).toFixed(3)})`;
        ctx.stroke();
      }
    }
  };

  const drawHoverTethers = () => {
    if (!pointer.active || !isMotionAllowed()) return;
    const ranked = nodes
      .map((n) => ({ n, d: Math.hypot(n.x - pointer.x, n.y - pointer.y) }))
      .filter((e) => e.d < HOVER_RADIUS)
      .sort((x, y) => x.d - y.d)
      .slice(0, 4);
    for (const { n, d } of ranked) {
      const t = 1 - d / HOVER_RADIUS;
      ctx.beginPath();
      ctx.moveTo(pointer.x, pointer.y);
      ctx.lineTo(n.x, n.y);
      ctx.strokeStyle = `rgba(${palette[n.service.color]}, ${(t * 0.4).toFixed(3)})`;
      ctx.lineWidth = 1.1;
      ctx.stroke();
    }
  };

  const stepAndDrawPackets = (advance: boolean, dtFactor: number) => {
    for (let i = packets.length - 1; i >= 0; i -= 1) {
      const pkt = packets[i];
      if (advance) pkt.t += pkt.speed * dtFactor;
      const a = nodes[pkt.from];
      const b = nodes[pkt.to];
      if (!a || !b || pkt.t >= 1) {
        if (b && advance) b.glow = 0.95;
        packets.splice(i, 1);
        continue;
      }
      const x = a.x + (b.x - a.x) * pkt.t;
      const y = a.y + (b.y - a.y) * pkt.t;
      const tailT = Math.max(0, pkt.t - 0.16);
      const tx = a.x + (b.x - a.x) * tailT;
      const ty = a.y + (b.y - a.y) * tailT;
      const rgb = palette[pkt.color];

      const grad = ctx.createLinearGradient(tx, ty, x, y);
      grad.addColorStop(0, `rgba(${rgb}, 0)`);
      grad.addColorStop(1, `rgba(${rgb}, ${palette.isDark ? 0.88 : 0.78})`);
      ctx.beginPath();
      ctx.moveTo(tx, ty);
      ctx.lineTo(x, y);
      ctx.strokeStyle = grad;
      ctx.lineWidth = 1.8;
      ctx.stroke();

      ctx.beginPath();
      ctx.arc(x, y, 2.2, 0, Math.PI * 2);
      ctx.fillStyle = `rgba(${rgb}, 0.95)`;
      ctx.fill();
    }
  };

  const drawServiceNodes = () => {
    ctx.font = LABEL_FONT;
    ctx.textBaseline = 'middle';
    ctx.textAlign = 'left';

    for (const n of nodes) {
      const rgb = palette[n.service.color];
      const hoverBoost =
        pointer.active && isMotionAllowed()
          ? Math.max(0, 1 - Math.hypot(n.x - pointer.x, n.y - pointer.y) / HOVER_RADIUS)
          : 0;
      const intensity = Math.max(n.glow, hoverBoost * 0.9);
      const nodeAlpha = Math.min(0.95, (palette.isDark ? 0.42 : 0.36) + intensity * 0.54);

      if (intensity > 0.1) {
        ctx.beginPath();
        ctx.arc(n.x, n.y, n.r + 3 + (1 - intensity) * 7, 0, Math.PI * 2);
        ctx.strokeStyle = `rgba(${rgb}, ${(intensity * 0.36).toFixed(3)})`;
        ctx.lineWidth = 1;
        ctx.stroke();
      }
      ctx.beginPath();
      ctx.arc(n.x, n.y, n.r + intensity, 0, Math.PI * 2);
      ctx.fillStyle = `rgba(${rgb}, ${nodeAlpha.toFixed(3)})`;
      ctx.fill();

      const labelAlpha = Math.min(0.9, (palette.isDark ? 0.25 : 0.24) + intensity * 0.65);
      ctx.fillStyle = `rgba(${rgb}, ${labelAlpha.toFixed(3)})`;
      ctx.fillText(n.service.label, n.x + n.r + 6, n.y + 0.5);
    }
  };

  const renderFrame = (advance: boolean, dt: number) => {
    ctx.clearRect(0, 0, width, height);
    const dtFactor = dt / 16.67;

    if (advance) {
      stepGraphNodes(dtFactor);
      packetCooldown -= dt;
      if (packetCooldown <= 0) {
        spawnPacket();
        packetCooldown = 360 + Math.random() * 420;
      }
      stepPulses(dtFactor);
    }

    drawEdges();
    drawHoverTethers();
    stepAndDrawPackets(advance, dtFactor);
    drawServiceNodes();
  };

  const loop = (ts: number) => {
    if (!isMotionAllowed() || document.hidden) {
      rafId = null;
      lastTs = 0;
      return;
    }
    const dt = lastTs > 0 ? Math.min(48, Math.max(8, ts - lastTs)) : 16.67;
    lastTs = ts;
    renderFrame(true, dt);
    rafId = window.requestAnimationFrame(loop);
  };

  const wake = () => {
    if (!isMotionAllowed() || document.hidden || rafId !== null) return;
    lastTs = 0;
    rafId = window.requestAnimationFrame(loop);
  };

  const stop = () => {
    if (rafId !== null) {
      window.cancelAnimationFrame(rafId);
      rafId = null;
      lastTs = 0;
    }
  };

  const resize = () => {
    width = Math.max(1, window.innerWidth);
    height = Math.max(1, window.innerHeight);
    dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.floor(width * dpr);
    canvas.height = Math.floor(height * dpr);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    initGraph();
    renderFrame(false, 16.67);
    wake();
  };

  const onScroll = () => {
    if (rafId === null) renderFrame(false, 16.67);
  };

  const onPointerMove = (event: PointerEvent) => {
    pointer.x = event.clientX;
    pointer.y = event.clientY;
    pointer.active = true;
    wake();
  };

  const onPointerLeave = () => {
    pointer.active = false;
    if (rafId === null) renderFrame(false, 16.67);
  };

  const onPointerDown = (event: PointerEvent) => {
    if (!isMotionAllowed()) return;
    const target = event.target as HTMLElement | null;
    if (
      target?.closest(
        'a, button, input, textarea, select, pre, code, summary, details, .VPNav, .VPSidebar, .VPLocalNav, .VPDocSearch, .hero-stack-showcase',
      )
    ) {
      return;
    }
    pulses.push({
      x: event.clientX,
      y: event.clientY,
      r: 8,
      maxR: Math.max(width, height) * 0.48,
      color: CLOUD_SERVICES[Math.floor(Math.random() * CLOUD_SERVICES.length)].color,
      hit: new Set(),
    });
    wake();
  };

  const onMotionChange = () => {
    if (isMotionAllowed()) {
      wake();
    } else {
      stop();
      renderFrame(false, 16.67);
    }
  };

  const onVisibilityChange = () => {
    if (document.hidden) {
      stop();
    } else if (isMotionAllowed()) {
      wake();
    }
  };

  const themeObserver = new MutationObserver(() => {
    palette = readPalette();
    renderFrame(false, 16.67);
  });
  themeObserver.observe(document.documentElement, {
    attributes: true,
    attributeFilter: ['class'],
  });

  const reducedMotionQuery = window.matchMedia('(prefers-reduced-motion: reduce)');
  const forcedColorsQuery = window.matchMedia('(forced-colors: active)');

  resize();
  window.addEventListener('resize', resize, { passive: true });
  window.addEventListener('scroll', onScroll, { passive: true });
  window.addEventListener('pointermove', onPointerMove, { passive: true });
  window.addEventListener('pointerdown', onPointerDown, { passive: true });
  document.documentElement.addEventListener('pointerleave', onPointerLeave, { passive: true });
  document.addEventListener('visibilitychange', onVisibilityChange);
  window.addEventListener(MOTION_EVENT, onMotionChange);
  reducedMotionQuery.addEventListener('change', onMotionChange);
  forcedColorsQuery.addEventListener('change', onMotionChange);

  cleanup = () => {
    stop();
    themeObserver.disconnect();
    window.removeEventListener('resize', resize);
    window.removeEventListener('scroll', onScroll);
    window.removeEventListener('pointermove', onPointerMove);
    window.removeEventListener('pointerdown', onPointerDown);
    document.documentElement.removeEventListener('pointerleave', onPointerLeave);
    document.removeEventListener('visibilitychange', onVisibilityChange);
    window.removeEventListener(MOTION_EVENT, onMotionChange);
    reducedMotionQuery.removeEventListener('change', onMotionChange);
    forcedColorsQuery.removeEventListener('change', onMotionChange);
  };
});

onUnmounted(() => {
  cleanup?.();
  cleanup = null;
});
</script>

<template>
  <canvas ref="canvasRef" class="flag-field-canvas" aria-hidden="true" />
</template>
