import type { Theme } from 'vitepress';
import DefaultTheme from 'vitepress/theme';
import Layout from './Layout.vue';
import ServiceIndex from './ServiceIndex.vue';
import SiteStats from './SiteStats.vue';
import './style.css';

export default {
  extends: DefaultTheme,
  Layout,
  enhanceApp({ app }) {
    app.component('ServiceIndex', ServiceIndex);
    app.component('SiteStats', SiteStats);
  },
} satisfies Theme;
