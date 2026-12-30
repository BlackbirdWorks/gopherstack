<script setup lang="ts">
import { computed, ref } from 'vue';
import { withBase } from 'vitepress';
import { isMotionAllowed } from './motion';

type CloudProvider = 'aws' | 'azure' | 'gcp' | 'oci';

const CLOUDS: ReadonlyArray<{
  id: CloudProvider;
  label: string;
  port: string;
  services: string;
}> = [
  { id: 'aws', label: 'AWS', port: ':8000', services: 'S3 · SQS · DynamoDB · Lambda · IAM' },
  { id: 'azure', label: 'Azure', port: ':10000', services: 'Blob · Queue · Table · Cosmos' },
  { id: 'gcp', label: 'GCP', port: ':4443', services: 'Storage · Pub/Sub · Firestore · DNS' },
  { id: 'oci', label: 'OCI', port: ':8150', services: 'Object · IAM · VCN · DNS' },
];

const showcaseRef = ref<HTMLElement | null>(null);
const selected = ref<CloudProvider>('aws');
const current = computed(() => CLOUDS.find((c) => c.id === selected.value) ?? CLOUDS[0]);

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
          v-for="cloud in CLOUDS"
          :key="cloud.id"
          type="button"
          class="hero-cloud-tab"
          :class="[`is-${cloud.id}`, { 'is-active': selected === cloud.id }]"
          :aria-pressed="selected === cloud.id"
          @click="selected = cloud.id"
        >
          <span class="hero-cloud-tab-dot" aria-hidden="true" />
          <span>{{ cloud.label }}</span>
        </button>
      </div>

      <div class="hero-cloud-readout" aria-live="polite">
        <span class="hero-cloud-port">{{ current.port }}</span>
        <span class="hero-cloud-services">{{ current.services }}</span>
      </div>
    </div>
  </div>
</template>
