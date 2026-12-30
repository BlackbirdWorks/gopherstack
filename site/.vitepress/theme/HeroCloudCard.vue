<script setup lang="ts">
import { computed, ref } from 'vue';
import { withBase } from 'vitepress';
import rawServices from '../generated/services.json';
import { isMotionAllowed } from './motion';

type CloudProvider = 'aws' | 'azure' | 'gcp' | 'oci';

interface ServiceSummary {
  cloud: string;
  removed?: boolean;
}

const activeCounts = (rawServices as ServiceSummary[]).reduce<Record<string, number>>((acc, s) => {
  if (!s.removed) {
    acc[s.cloud] = (acc[s.cloud] ?? 0) + 1;
  }
  return acc;
}, {});

const CLOUDS: ReadonlyArray<{
  id: CloudProvider;
  label: string;
  count: number;
  services: string;
}> = [
  {
    id: 'aws',
    label: 'AWS',
    count: activeCounts.AWS ?? 0,
    services: ':8000 · S3 · SQS · DynamoDB · Lambda',
  },
  {
    id: 'azure',
    label: 'Azure',
    count: activeCounts.Azure ?? 0,
    services: 'Blob :10000 · Queue :10001 · Cosmos :8081',
  },
  {
    id: 'gcp',
    label: 'GCP',
    count: activeCounts.GCP ?? 0,
    services: 'Storage :4443 · Pub/Sub :8085 · Firestore :8080',
  },
  {
    id: 'oci',
    label: 'OCI',
    count: activeCounts.OCI ?? 0,
    services: 'Object :8150 · Core · Identity · DNS',
  },
];

const showcaseRef = ref<HTMLElement | null>(null);
const tabRefs = ref<(HTMLButtonElement | null)[]>([]);
const selected = ref<CloudProvider>('aws');
const current = computed(() => CLOUDS.find((c) => c.id === selected.value) ?? CLOUDS[0]);

function setTabRef(el: unknown, idx: number) {
  tabRefs.value[idx] = el as HTMLButtonElement | null;
}

function handleTabKeydown(event: KeyboardEvent, idx: number) {
  let nextIdx = idx;
  if (event.key === 'ArrowRight') {
    nextIdx = (idx + 1) % CLOUDS.length;
  } else if (event.key === 'ArrowLeft') {
    nextIdx = (idx - 1 + CLOUDS.length) % CLOUDS.length;
  } else if (event.key === 'Home') {
    nextIdx = 0;
  } else if (event.key === 'End') {
    nextIdx = CLOUDS.length - 1;
  } else {
    return;
  }
  event.preventDefault();
  selected.value = CLOUDS[nextIdx].id;
  tabRefs.value[nextIdx]?.focus();
}

function handlePointerMove(event: PointerEvent) {
  if (!isMotionAllowed()) return;
  const el = showcaseRef.value;
  if (!el) return;
  const rect = el.getBoundingClientRect();
  el.style.setProperty('--mx', `${(event.clientX - rect.left).toFixed(0)}px`);
  el.style.setProperty('--my', `${(event.clientY - rect.top).toFixed(0)}px`);
}
</script>

<template>
  <div
    ref="showcaseRef"
    class="hero-stack-showcase"
    :class="`is-${selected}`"
    @pointermove="handlePointerMove"
  >
    <div class="hero-stack-stage">
      <span class="hero-stack-corner is-tl" aria-hidden="true" />
      <span class="hero-stack-corner is-tr" aria-hidden="true" />
      <span class="hero-stack-corner is-bl" aria-hidden="true" />
      <span class="hero-stack-corner is-br" aria-hidden="true" />

      <span class="hero-stack-badge" aria-hidden="true">
        <span class="hero-stack-badge-dot" />
        :8000 · IN-MEMORY
      </span>

      <svg class="hero-stack-strata" viewBox="0 0 380 280" aria-hidden="true">
        <g fill="none" stroke-width="1.25">
          <polygon class="strata-layer is-3" points="190,152 336,204 190,256 44,204" />
          <polygon class="strata-layer is-2" points="190,130 318,176 190,222 62,176" />
          <polygon class="strata-layer is-1" points="190,108 300,148 190,188 80,148" />
        </g>
      </svg>

      <img
        class="hero-stack-logo"
        :src="withBase('/logo.png')"
        alt="Gopherstack stacked gophers logo"
        width="268"
        height="268"
      />
    </div>

    <div class="hero-cloud-deck">
      <div class="hero-cloud-tabs" role="group" aria-label="Supported cloud providers preview">
        <button
          v-for="(cloud, idx) in CLOUDS"
          :key="cloud.id"
          :ref="(el) => setTabRef(el, idx)"
          type="button"
          class="hero-cloud-tab"
          :class="[`is-${cloud.id}`, { 'is-active': selected === cloud.id }]"
          :aria-pressed="selected === cloud.id"
          @click="selected = cloud.id"
          @keydown="handleTabKeydown($event, idx)"
        >
          <span class="hero-cloud-tab-dot" aria-hidden="true" />
          <span>{{ cloud.label }}</span>
        </button>
      </div>

      <div class="hero-cloud-readout" aria-live="polite">
        <span class="hero-cloud-port">{{ current.count }} services</span>
        <span class="hero-cloud-services">{{ current.services }}</span>
      </div>
    </div>
  </div>
</template>
