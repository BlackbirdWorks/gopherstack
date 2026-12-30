export const MOTION_KEY = 'gopherstack_motion_pref';
export const MOTION_EVENT = 'gopherstack-motion-change';

export function isMotionAllowed(): boolean {
  if (typeof window === 'undefined') return false;
  if (window.matchMedia('(forced-colors: active)').matches) return false;
  const pref = document.documentElement.dataset.motion;
  if (pref === 'paused') return false;
  if (pref === 'active') return true;
  return !window.matchMedia('(prefers-reduced-motion: reduce)').matches;
}
