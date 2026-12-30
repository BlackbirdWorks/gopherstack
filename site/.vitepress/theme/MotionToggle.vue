<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue';
import { MOTION_EVENT, MOTION_KEY } from './motion';

const isActive = ref(true);
const label = computed(() => (isActive.value ? 'Pause effects' : 'Play effects'));
let reducedMotionQuery: MediaQueryList | null = null;

function readMotionAllowed(): boolean {
  const pref = document.documentElement.dataset.motion;
  if (pref === 'paused') return false;
  if (pref === 'active') return true;
  return reducedMotionQuery ? !reducedMotionQuery.matches : true;
}

function applyMotion(next: 'active' | 'paused', persist: boolean) {
  document.documentElement.dataset.motion = next;
  if (persist) {
    try {
      localStorage.setItem(MOTION_KEY, next);
    } catch {
      // Ignore storage errors when site data is blocked.
    }
  }
  isActive.value = next === 'active';
  window.dispatchEvent(
    new CustomEvent(MOTION_EVENT, { detail: { active: isActive.value } }),
  );
}

function toggle() {
  applyMotion(readMotionAllowed() ? 'paused' : 'active', true);
}

function handlePrefChange() {
  let saved: string | null = null;
  try {
    saved = localStorage.getItem(MOTION_KEY);
  } catch {
    saved = null;
  }
  if (!saved) {
    const next = reducedMotionQuery?.matches ? 'paused' : 'active';
    applyMotion(next, false);
  }
}

function handleExternalChange() {
  isActive.value = readMotionAllowed();
}

onMounted(() => {
  reducedMotionQuery = window.matchMedia('(prefers-reduced-motion: reduce)');
  let saved: string | null = null;
  try {
    saved = localStorage.getItem(MOTION_KEY);
  } catch {
    saved = null;
  }

  if (saved === 'paused' || saved === 'active') {
    document.documentElement.dataset.motion = saved;
  } else {
    const current = document.documentElement.dataset.motion;
    if (current !== 'paused' && current !== 'active') {
      document.documentElement.dataset.motion = reducedMotionQuery.matches ? 'paused' : 'active';
    }
  }
  isActive.value = readMotionAllowed();

  reducedMotionQuery.addEventListener('change', handlePrefChange);
  window.addEventListener(MOTION_EVENT, handleExternalChange);
});

onUnmounted(() => {
  reducedMotionQuery?.removeEventListener('change', handlePrefChange);
  window.removeEventListener(MOTION_EVENT, handleExternalChange);
});
</script>

<template>
  <button
    type="button"
    class="bbw-motion-toggle"
    :aria-label="label"
    :title="label"
    @click="toggle"
  >
    <svg
      v-if="isActive"
      aria-hidden="true"
      viewBox="0 0 16 16"
      width="14"
      height="14"
      fill="currentColor"
    >
      <rect x="3" y="2.5" width="3.5" height="11" rx="0.75" />
      <rect x="9.5" y="2.5" width="3.5" height="11" rx="0.75" />
    </svg>
    <svg
      v-else
      aria-hidden="true"
      viewBox="0 0 16 16"
      width="14"
      height="14"
      fill="currentColor"
    >
      <path d="M4 2.5 L13.5 8 L4 13.5 Z" />
    </svg>
  </button>
</template>
