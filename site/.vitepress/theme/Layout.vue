<script setup lang="ts">
import { onMounted, onUnmounted } from 'vue';
import DefaultTheme from 'vitepress/theme';
import CloudField from './CloudField.vue';
import HeroCloudCard from './HeroCloudCard.vue';
import MotionToggle from './MotionToggle.vue';
import { isMotionAllowed } from './motion';

const { Layout } = DefaultTheme;

let spotlightRaf: number | null = null;
let pendingCard: HTMLElement | null = null;
let pendingX = 0;
let pendingY = 0;

function flushSpotlight() {
  spotlightRaf = null;
  if (!pendingCard) return;
  const rect = pendingCard.getBoundingClientRect();
  pendingCard.style.setProperty('--mx', `${(pendingX - rect.left).toFixed(0)}px`);
  pendingCard.style.setProperty('--my', `${(pendingY - rect.top).toFixed(0)}px`);
  pendingCard = null;
}

function handleSpotlightMove(event: PointerEvent) {
  if (!isMotionAllowed()) return;
  const target = event.target as HTMLElement | null;
  const card = target?.closest('.VPHome .VPFeature, .gs-stat-card') as HTMLElement | null;
  if (!card) return;
  pendingCard = card;
  pendingX = event.clientX;
  pendingY = event.clientY;
  if (spotlightRaf === null) {
    spotlightRaf = window.requestAnimationFrame(flushSpotlight);
  }
}

onMounted(() => {
  document.addEventListener('pointermove', handleSpotlightMove, { passive: true });
});

onUnmounted(() => {
  document.removeEventListener('pointermove', handleSpotlightMove);
  if (spotlightRaf !== null) {
    window.cancelAnimationFrame(spotlightRaf);
    spotlightRaf = null;
  }
  pendingCard = null;
});
</script>

<template>
  <Layout>
    <template #layout-top>
      <CloudField />
      <div class="ambient-glow" aria-hidden="true" />
      <div class="scroll-progress" aria-hidden="true" />
    </template>

    <template #nav-bar-content-after>
      <MotionToggle />
    </template>

    <template #nav-screen-content-after>
      <MotionToggle class="bbw-motion-toggle--screen" />
    </template>

    <template #home-hero-image>
      <HeroCloudCard />
    </template>
  </Layout>
</template>
