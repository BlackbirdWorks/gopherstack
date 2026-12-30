<script setup lang="ts">
import { nextTick, onMounted, onUnmounted, ref, watch } from 'vue';
import { useRoute } from 'vitepress';
import { MOTION_EVENT, isMotionAllowed } from './motion';

const canvasRef = ref<HTMLCanvasElement | null>(null);
const route = useRoute();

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
  edgeStyles: readonly [string, string, string, string];
  edgeHoverStyle: string;
  packetTail: Record<CloudColor, string>;
  packetHead: Record<CloudColor, string>;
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
  { label: 'OCI-OBJ', color: 'rose' },
  { label: 'OCI-ID', color: 'rose' },
  { label: 'OCI-CORE', color: 'rose' },
];

const GRAPH_COUNT = 46;
const GRAPH_EDGE_DIST = 175;
const GRAPH_EDGE_DIST_SQ = GRAPH_EDGE_DIST * GRAPH_EDGE_DIST;
const HOVER_RADIUS = 185;
const HOVER_RADIUS_SQ = HOVER_RADIUS * HOVER_RADIUS;
const HOVER_MID_DIST_SQ = 175 * 175;
const MAX_PACKETS = 16;
const MAX_PULSE_PACKETS = 22;
const MIN_FRAME_MS = 33; // ~30 fps cap
const LABEL_FONT = '500 9px "IBM Plex Mono", ui-monospace, SFMono-Regular, Menlo, monospace';
const EDGE_BUCKETS = 4;

function readPalette(): Palette {
  const isDark = document.documentElement.classList.contains('dark');
  const cyan = isDark ? '56, 189, 248' : '2, 132, 199';
  const amber = isDark ? '245, 158, 11' : '217, 119, 6';
  const emerald = isDark ? '52, 211, 153' : '5, 150, 105';
  const rose = isDark ? '251, 113, 133' : '225, 29, 72';
  const line = isDark ? '148, 163, 184' : '51, 65, 85';
  const baseA = isDark ? 0.14 : 0.11;
  const tailA = isDark ? 0.42 : 0.36;
  const headA = isDark ? 0.94 : 0.86;

  return {
    cyan,
    amber,
    emerald,
    rose,
    edgeStyles: [
      `rgba(${line}, ${(baseA * 0.25).toFixed(3)})`,
      `rgba(${line}, ${(baseA * 0.5).toFixed(3)})`,
      `rgba(${line}, ${(baseA * 0.75).toFixed(3)})`,
      `rgba(${line}, ${baseA.toFixed(3)})`,
    ],
    edgeHoverStyle: `rgba(${cyan}, ${isDark ? '0.28' : '0.24'})`,
    packetTail: {
      cyan: `rgba(${cyan}, ${tailA})`,
      amber: `rgba(${amber}, ${tailA})`,
      emerald: `rgba(${emerald}, ${tailA})`,
      rose: `rgba(${rose}, ${tailA})`,
    },
    packetHead: {
      cyan: `rgba(${cyan}, ${headA})`,
      amber: `rgba(${amber}, ${headA})`,
      emerald: `rgba(${emerald}, ${headA})`,
      rose: `rgba(${rose}, ${headA})`,
    },
    isDark,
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
let stopWatchRoute: (() => void) | null = null;

onMounted(() => {
  const canvas = canvasRef.value;
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  if (!ctx) return;

  let width = 1;
  let height = 1;
  let initW = 0;
  let initH = 0;
  let dpr = 1;
  let palette = readPalette();
  let rafId: number | null = null;
  let lastTs = 0;
  let lastDrawTs = 0;
  let packetCooldown = 0;
  let onHomePage = document.querySelector('.VPHome') !== null;

  const pointer = { x: -9999, y: -9999, active: false };
  let nodes: GraphNode[] = [];
  let packets: GraphPacket[] = [];
  let pulses: PulseRing[] = [];
  const buckets: number[][] = Array.from({ length: EDGE_BUCKETS }, () => []);
  const hoverBucket: number[] = [];

  const canAnimateLoop = () => onHomePage && isMotionAllowed() && !document.hidden;

  const spawnPacket = (rng: () => number = Math.random, limit = MAX_PACKETS) => {
    if (nodes.length < 2 || packets.length >= limit) return;
    const fromIdx = Math.floor(rng() * nodes.length);
    const a = nodes[fromIdx];
    const neighbors: number[] = [];
    for (let j = 0; j < nodes.length; j += 1) {
      if (j === fromIdx) continue;
      const b = nodes[j];
      const dx = a.x - b.x;
      const dy = a.y - b.y;
      if (dx * dx + dy * dy < GRAPH_EDGE_DIST_SQ) {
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
    initW = width;
    initH = height;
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

  const clampNodesToViewport = () => {
    for (const n of nodes) {
      if (n.x < 0) n.x = 0;
      else if (n.x > width) n.x = width;
      if (n.y < 0) n.y = 0;
      else if (n.y > height) n.y = height;
    }
  };

  const stepGraphNodes = (dtFactor: number) => {
    for (const n of nodes) {
      n.x += n.vx * dtFactor;
      n.y += n.vy * dtFactor;
      if (n.x < -36) n.x = width + 36;
      else if (n.x > width + 36) n.x = -36;
      if (n.y < -36) n.y = height + 36;
      else if (n.y > height + 36) n.y = -36;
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
      ctx.strokeStyle = `rgba(${palette[p.color]}, ${(alpha * 0.34).toFixed(2)})`;
      ctx.lineWidth = 1.25;
      ctx.stroke();

      for (let idx = 0; idx < nodes.length; idx += 1) {
        if (p.hit.has(idx)) continue;
        const n = nodes[idx];
        const dx = n.x - p.x;
        const dy = n.y - p.y;
        const dSq = dx * dx + dy * dy;
        const inner = Math.max(0, p.r - 22);
        if (dSq <= p.r * p.r && dSq >= inner * inner) {
          p.hit.add(idx);
          n.glow = 1;
          if (Math.random() < 0.4) spawnPacket(Math.random, MAX_PULSE_PACKETS);
        }
      }
      if (p.r >= p.maxR) pulses.splice(i, 1);
    }
  };

  const drawBucketedEdges = () => {
    for (let b = 0; b < EDGE_BUCKETS; b += 1) buckets[b].length = 0;
    hoverBucket.length = 0;

    for (let i = 0; i < nodes.length; i += 1) {
      const a = nodes[i];
      for (let j = i + 1; j < nodes.length; j += 1) {
        const b = nodes[j];
        const dx = a.x - b.x;
        const dy = a.y - b.y;
        const dSq = dx * dx + dy * dy;
        if (dSq >= GRAPH_EDGE_DIST_SQ) continue;

        if (pointer.active && onHomePage) {
          const mdx = (a.x + b.x) * 0.5 - pointer.x;
          const mdy = (a.y + b.y) * 0.5 - pointer.y;
          if (mdx * mdx + mdy * mdy < HOVER_MID_DIST_SQ) {
            hoverBucket.push(a.x, a.y, b.x, b.y);
            continue;
          }
        }

        const prox = 1 - Math.sqrt(dSq) / GRAPH_EDGE_DIST;
        const bIdx = Math.min(EDGE_BUCKETS - 1, Math.floor(prox * EDGE_BUCKETS));
        buckets[bIdx].push(a.x, a.y, b.x, b.y);
      }
    }

    ctx.lineWidth = 1;
    for (let b = 0; b < EDGE_BUCKETS; b += 1) {
      const segs = buckets[b];
      if (segs.length === 0) continue;
      ctx.beginPath();
      for (let k = 0; k < segs.length; k += 4) {
        ctx.moveTo(segs[k], segs[k + 1]);
        ctx.lineTo(segs[k + 2], segs[k + 3]);
      }
      ctx.strokeStyle = palette.edgeStyles[b];
      ctx.stroke();
    }

    if (hoverBucket.length > 0) {
      ctx.beginPath();
      for (let k = 0; k < hoverBucket.length; k += 4) {
        ctx.moveTo(hoverBucket[k], hoverBucket[k + 1]);
        ctx.lineTo(hoverBucket[k + 2], hoverBucket[k + 3]);
      }
      ctx.strokeStyle = palette.edgeHoverStyle;
      ctx.stroke();
    }
  };

  const drawHoverTethers = () => {
    if (!pointer.active || !canAnimateLoop()) return;
    const ranked: Array<{ n: GraphNode; dSq: number }> = [];
    for (const n of nodes) {
      const dx = n.x - pointer.x;
      const dy = n.y - pointer.y;
      const dSq = dx * dx + dy * dy;
      if (dSq < HOVER_RADIUS_SQ) ranked.push({ n, dSq });
    }
    ranked.sort((x, y) => x.dSq - y.dSq);
    const limit = Math.min(4, ranked.length);
    ctx.lineWidth = 1.1;
    for (let i = 0; i < limit; i += 1) {
      const { n, dSq } = ranked[i];
      const t = 1 - Math.sqrt(dSq) / HOVER_RADIUS;
      ctx.beginPath();
      ctx.moveTo(pointer.x, pointer.y);
      ctx.lineTo(n.x, n.y);
      ctx.strokeStyle = `rgba(${palette[n.service.color]}, ${(t * 0.4).toFixed(2)})`;
      ctx.stroke();
    }
  };

  const stepAndDrawPackets = (advance: boolean, dtFactor: number) => {
    ctx.lineWidth = 1.8;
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
      const tailT = Math.max(0, pkt.t - 0.14);
      const tx = a.x + (b.x - a.x) * tailT;
      const ty = a.y + (b.y - a.y) * tailT;

      ctx.beginPath();
      ctx.moveTo(tx, ty);
      ctx.lineTo(x, y);
      ctx.strokeStyle = palette.packetTail[pkt.color];
      ctx.stroke();

      ctx.beginPath();
      ctx.arc(x, y, 2.2, 0, Math.PI * 2);
      ctx.fillStyle = palette.packetHead[pkt.color];
      ctx.fill();
    }
  };

  const drawServiceNodes = () => {
    ctx.font = LABEL_FONT;
    ctx.textBaseline = 'middle';
    ctx.textAlign = 'left';
    const baseNodeAlpha = palette.isDark ? 0.42 : 0.36;
    const baseLabelAlpha = palette.isDark ? 0.25 : 0.24;
    const hoverEnabled = pointer.active && canAnimateLoop();

    for (const n of nodes) {
      const rgb = palette[n.service.color];
      let hoverBoost = 0;
      if (hoverEnabled) {
        const dx = n.x - pointer.x;
        const dy = n.y - pointer.y;
        const dSq = dx * dx + dy * dy;
        if (dSq < HOVER_RADIUS_SQ) {
          hoverBoost = 1 - Math.sqrt(dSq) / HOVER_RADIUS;
        }
      }
      const intensity = Math.max(n.glow, hoverBoost * 0.9);
      const nodeAlpha = Math.min(0.95, baseNodeAlpha + intensity * 0.54);

      if (intensity > 0.12) {
        ctx.beginPath();
        ctx.arc(n.x, n.y, n.r + 3 + (1 - intensity) * 7, 0, Math.PI * 2);
        ctx.strokeStyle = `rgba(${rgb}, ${(intensity * 0.36).toFixed(2)})`;
        ctx.lineWidth = 1;
        ctx.stroke();
      }
      ctx.beginPath();
      ctx.arc(n.x, n.y, n.r + intensity, 0, Math.PI * 2);
      ctx.fillStyle = `rgba(${rgb}, ${nodeAlpha.toFixed(2)})`;
      ctx.fill();

      const labelAlpha = Math.min(0.9, baseLabelAlpha + intensity * 0.65);
      ctx.fillStyle = `rgba(${rgb}, ${labelAlpha.toFixed(2)})`;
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

    drawBucketedEdges();
    drawHoverTethers();
    stepAndDrawPackets(advance, dtFactor);
    drawServiceNodes();
  };

  const loop = (ts: number) => {
    if (!canAnimateLoop()) {
      rafId = null;
      lastTs = 0;
      lastDrawTs = 0;
      return;
    }
    if (lastDrawTs > 0 && ts - lastDrawTs < MIN_FRAME_MS) {
      rafId = window.requestAnimationFrame(loop);
      return;
    }
    const dt = lastTs > 0 ? Math.min(64, Math.max(16, ts - lastTs)) : 33.33;
    lastTs = ts;
    lastDrawTs = ts;
    renderFrame(true, dt);
    rafId = window.requestAnimationFrame(loop);
  };

  const wake = () => {
    if (!canAnimateLoop() || rafId !== null) return;
    lastTs = 0;
    lastDrawTs = 0;
    rafId = window.requestAnimationFrame(loop);
  };

  const stop = () => {
    if (rafId !== null) {
      window.cancelAnimationFrame(rafId);
      rafId = null;
      lastTs = 0;
      lastDrawTs = 0;
    }
  };

  const syncPageMode = () => {
    onHomePage = document.querySelector('.VPHome') !== null;
    if (canAnimateLoop()) {
      wake();
    } else {
      stop();
      renderFrame(false, 16.67);
    }
  };

  const resize = () => {
    width = Math.max(1, window.innerWidth);
    height = Math.max(1, window.innerHeight);
    dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.floor(width * dpr);
    canvas.height = Math.floor(height * dpr);
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

    const needsInit =
      nodes.length === 0 || Math.abs(width - initW) > 120 || Math.abs(height - initH) > 220;
    if (needsInit) {
      initGraph();
    } else {
      clampNodesToViewport();
    }
    renderFrame(false, 16.67);
    wake();
  };

  const onPointerMove = (event: PointerEvent) => {
    if (!onHomePage) return;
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
    if (!canAnimateLoop()) return;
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
  window.addEventListener('pointermove', onPointerMove, { passive: true });
  window.addEventListener('pointerdown', onPointerDown, { passive: true });
  document.documentElement.addEventListener('pointerleave', onPointerLeave, { passive: true });
  document.addEventListener('visibilitychange', syncPageMode);
  window.addEventListener(MOTION_EVENT, syncPageMode);
  reducedMotionQuery.addEventListener('change', syncPageMode);
  forcedColorsQuery.addEventListener('change', syncPageMode);

  stopWatchRoute = watch(
    () => route.path,
    () => {
      void nextTick(syncPageMode);
    },
  );

  cleanup = () => {
    stop();
    stopWatchRoute?.();
    stopWatchRoute = null;
    themeObserver.disconnect();
    window.removeEventListener('resize', resize);
    window.removeEventListener('pointermove', onPointerMove);
    window.removeEventListener('pointerdown', onPointerDown);
    document.documentElement.removeEventListener('pointerleave', onPointerLeave);
    document.removeEventListener('visibilitychange', syncPageMode);
    window.removeEventListener(MOTION_EVENT, syncPageMode);
    reducedMotionQuery.removeEventListener('change', syncPageMode);
    forcedColorsQuery.removeEventListener('change', syncPageMode);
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
