<script setup lang="ts">
import { onMounted, onUnmounted } from 'vue';
import DefaultTheme from 'vitepress/theme';
import CloudField from './CloudField.vue';
import HeroCloudCard from './HeroCloudCard.vue';
import MotionToggle from './MotionToggle.vue';
import { isMotionAllowed } from './motion';

const { Layout } = DefaultTheme;

function handleSpotlightMove(event: PointerEvent) {
  if (!isMotionAllowed()) return;
  const target = event.target as HTMLElement | null;
  const card = target?.closest('.VPHome .VPFeature, .gs-stat-card') as HTMLElement | null;
  if (!card) return;
  const rect = card.getBoundingClientRect();
  card.style.setProperty('--mx', `${(event.clientX - rect.left).toFixed(0)}px`);
  card.style.setProperty('--my', `${(event.clientY - rect.top).toFixed(0)}px`);
}

onMounted(() => {
  document.addEventListener('pointermove', handleSpotlightMove, { passive: true });
});

onUnmounted(() => {
  document.removeEventListener('pointermove', handleSpotlightMove);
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
