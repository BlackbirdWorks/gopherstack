import { defineConfig } from 'vitepress'
import { withMermaid } from 'vitepress-plugin-mermaid'
import sidebar from './generated/sidebar.json' with { type: 'json' }
import stats from './generated/stats.json' with { type: 'json' }
import services from './generated/services.json' with { type: 'json' }
import { execFileSync } from 'node:child_process'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const base = process.env.DOCS_BASE || '/'

const releasesUrl = 'https://github.com/BlackbirdWorks/gopherstack/releases'
const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..')
const releaseTag = /^v\d+\.\d+\.\d+$/.test(stats.version) ? stats.version : ''
const removedSlugs = new Set(services.filter((s) => s.removed).map((s) => s.slug))

function sourcePath(filePath: string): string {
  if (filePath === 'index.md') return 'site/index.md'
  if (filePath === 'limitations.md' || filePath === 'services/index.md') return 'cmd/gendocs/site_pages.go'
  if (filePath === 'guide/performance.md') return 'cmd/gendocs/site.go'
  if (filePath.startsWith('guide/')) return `docs/${filePath.slice('guide/'.length)}`
  if (filePath === 'architecture/index.md') return 'docs/architecture/README.md'
  if (filePath.startsWith('architecture/')) return `docs/${filePath}`
  if (filePath.startsWith('services/')) {
    const slug = filePath.slice('services/'.length).replace(/\.md$/, '')
    return removedSlugs.has(slug) ? `services/${slug}/README.md` : `services/${slug}/PARITY.md`
  }
  if (filePath === 'examples/index.md') return 'examples/README.md'
  if (filePath.startsWith('examples/')) {
    return `examples/${filePath.slice('examples/'.length).replace(/\.md$/, '')}/README.md`
  }
  return filePath
}

function lastCommitMs(source: string): number | undefined {
  try {
    const out = execFileSync('git', ['log', '-1', '--format=%ct', '--', source], {
      cwd: repoRoot,
      encoding: 'utf8',
    }).trim()
    return out ? Number(out) * 1000 : undefined
  } catch {
    return undefined
  }
}

const navItems: any[] = [
  {
    text: 'Guide',
    activeMatch: '^/guide/',
    items: [
      { text: 'Quickstart', link: '/guide/quickstart' },
      { text: 'Docker & Compose', link: '/guide/docker' },
      { text: 'Migrate from LocalStack', link: '/guide/migration' },
      { text: 'Performance', link: '/guide/performance' },
      { text: 'Testcontainers', link: '/guide/testcontainers' },
    ],
  },
  { text: 'Services', link: '/services/', activeMatch: '^/services/' },
  { text: 'Examples', link: '/examples/', activeMatch: '^/examples/' },
  {
    text: 'Reference',
    items: [
      { text: 'Limitations & Parity Gaps', link: '/limitations' },
      { text: 'Architecture', link: '/architecture/' },
      { text: 'Configuration', link: '/guide/configuration' },
      { text: 'CLI commands', link: '/guide/cli' },
      { text: 'Engine Modes', link: '/guide/engines' },
      { text: 'Chaos Testing', link: '/guide/chaos' },
    ],
  },
  {
    text: releaseTag || 'Releases',
    items: [
      {
        text: 'Release notes',
        link: releaseTag ? `${releasesUrl}/tag/${releaseTag}` : releasesUrl,
      },
      { text: 'All releases', link: releasesUrl },
      { text: 'BlackbirdWorks', link: 'https://blackbirdworks.dev' },
    ],
  },
]

const blackbirdLogoSvg =
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">' +
  '<rect width="64" height="64" rx="14" fill="#141933"/>' +
  '<g transform="translate(16.4 4.7) scale(0.13)">' +
  '<path fill="#a5b4fc" d="M 119 22 L 119 9 L 121 9 L 121 22 C 129 36 139 64 143.5 113 L 143.5 210 L 161 241 L 167 232 L 170.5 207 L 173 228 L 182 244 C 190 258 192.5 266 192.5 306 L 221 361 C 223 366 222 372 218 375 L 189 384 L 184 378 L 179 378 L 178 382 L 170 378 L 169 382 L 162 377 L 156 389 L 136 396 L 123.5 399 L 120 410 L 116.5 399 L 104 396 L 84 389 L 78 377 L 71 382 L 70 378 L 62 382 L 61 378 L 56 378 L 51 384 L 22 375 C 18 372 17 366 19 361 L 47.5 306 C 47.5 266 50 258 58 244 L 67 228 L 69.5 207 L 73 232 L 79 241 L 96.5 210 L 96.5 113 C 101 64 111 36 119 22 Z"/>' +
  '</g></svg>'

export default withMermaid(
  defineConfig({
    title: 'Gopherstack',
    description: `${stats.totalServices} AWS, Azure, GCP and OCI services in one Go binary.`,
    appearance: 'dark',
    base,
    cleanUrls: true,
    lastUpdated: true,
    markdown: {
      theme: 'github-dark',
    },
    mermaid: {
      theme: 'base',
      flowchart: {
        htmlLabels: false,
        nodeSpacing: 44,
        rankSpacing: 48,
        padding: 20,
        useMaxWidth: false,
      },
      // vitepress-plugin-mermaid forces theme="dark" when <html> has class "dark";
      // these base themeVariables apply in light mode.
      themeVariables: {
        darkMode: false,
        background: 'transparent',
        fontFamily: '"IBM Plex Sans", system-ui, sans-serif',
        fontSize: '14px',
        primaryColor: '#fbfaf7',
        primaryBorderColor: '#0369a1',
        primaryTextColor: '#11161d',
        secondaryColor: '#e0f2fe',
        secondaryBorderColor: '#0369a1',
        secondaryTextColor: '#0c4a6e',
        tertiaryColor: '#fef3c7',
        tertiaryBorderColor: '#92400e',
        tertiaryTextColor: '#78350f',
        lineColor: '#475569',
        clusterBkg: '#e8e3d9',
        clusterBorder: '#9e9586',
        titleColor: '#11161d',
      },
    },
    transformPageData(pageData) {
      const source = sourcePath(pageData.relativePath)
      pageData.frontmatter.editSource = source
      const ms = lastCommitMs(source)
      if (ms) pageData.lastUpdated = ms
    },
    ignoreDeadLinks: [/^https?:\/\/localhost/],

    head: [
      ['meta', { name: 'color-scheme', content: 'light dark' }],
      [
        'script',
        {},
        "try{var m=localStorage.getItem('gopherstack_motion_pref');if(m==='paused'||m==='active')document.documentElement.dataset.motion=m;}catch(e){}",
      ],
      ['link', { rel: 'preconnect', href: 'https://fonts.googleapis.com' }],
      ['link', { rel: 'preconnect', href: 'https://fonts.gstatic.com', crossorigin: '' }],
      [
        'link',
        {
          rel: 'stylesheet',
          href: 'https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600;700&display=swap',
        },
      ],
      ['link', { rel: 'icon', type: 'image/png', href: `${base}favicon.png` }],
      ['meta', { property: 'og:type', content: 'website' }],
      ['meta', { property: 'og:url', content: 'https://gopherstack.blackbirdworks.dev/' }],
      ['meta', { property: 'og:title', content: 'Gopherstack Documentation' }],
      [
        'meta',
        {
          property: 'og:description',
          content: `${stats.totalServices} AWS, Azure, GCP and OCI services in one Go binary.`,
        },
      ],
      ['meta', { property: 'og:image', content: 'https://gopherstack.blackbirdworks.dev/logo.png' }],
    ],

    themeConfig: {
      logo: '/logo.png',
      siteTitle: 'Gopherstack',

      nav: navItems,
      sidebar,

      search: {
        provider: 'local',
      },

      editLink: {
        pattern: ({ frontmatter, filePath }) =>
          `https://github.com/BlackbirdWorks/gopherstack/edit/main/${frontmatter.editSource || filePath}`,
        text: 'Edit source on GitHub',
      },

      socialLinks: [
        { icon: { svg: blackbirdLogoSvg }, link: 'https://blackbirdworks.dev', ariaLabel: 'BlackbirdWorks' },
        { icon: 'github', link: 'https://github.com/BlackbirdWorks/gopherstack' },
      ],

      footer: {
        message: 'Released under the MIT License.',
        copyright: 'Copyright © BlackbirdWorks',
      },
    },
  })
)
