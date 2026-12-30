<script setup lang="ts">
import { computed, ref } from 'vue'
import { withBase } from 'vitepress'
import rawServices from '../generated/services.json'

interface ServiceRecord {
  slug: string
  displayName: string
  cloud: string
  category: string
  grade: string
  protocol: string
  sdkModule: string
  lastAuditDate: string
  leaksStatus: string
  opsTotal: number
  opsOK: number
  opsPartial: number
  opsGap: number
  opsDeferred: number
  familiesTotal: number
  knownGapsCount: number
  structuralGapsCount: number
  deferredCount: number
  hasGuide: boolean
  removed: boolean
}

type SortKey = 'displayName' | 'category' | 'grade' | 'entries' | 'knownGapsCount'

const sortOptions: { key: SortKey; label: string }[] = [
  { key: 'displayName', label: 'Service' },
  { key: 'category', label: 'Category' },
  { key: 'grade', label: 'Grade' },
  { key: 'entries', label: 'PARITY entries' },
  { key: 'knownGapsCount', label: 'Open gaps' },
]

function entryCount(s: ServiceRecord): number {
  return s.opsTotal > 0 ? s.opsTotal : s.familiesTotal
}

function sortValue(s: ServiceRecord, key: SortKey): number | string {
  return key === 'entries' ? entryCount(s) : s[key]
}

const services = rawServices as ServiceRecord[]

const search = ref('')
const selectedCloud = ref('All')
const selectedCategory = ref('All')
const selectedGrade = ref('All')
const onlyWithGuide = ref(false)
const sortKey = ref<SortKey>('displayName')
const sortAsc = ref(true)

const cloudTabs = computed(() => {
  const counts = new Map<string, number>()
  for (const s of services) {
    counts.set(s.cloud, (counts.get(s.cloud) || 0) + 1)
  }
  const tabs = [{ name: 'All', count: services.length }]
  for (const cloud of ['AWS', 'Azure', 'GCP', 'OCI']) {
    const count = counts.get(cloud) || 0
    if (count > 0) {
      tabs.push({ name: cloud, count })
    }
  }
  return tabs
})

const grades = computed(() => {
  const seen = new Set(services.map((s) => s.grade))
  return ['All', ...Array.from(seen).sort((a, b) => a.localeCompare(b))]
})

const categories = computed(() => {
  const seen = new Set<string>()
  for (const s of services) {
    if (selectedCloud.value === 'All' || s.cloud === selectedCloud.value) {
      seen.add(s.category)
    }
  }
  return ['All', ...Array.from(seen).sort((a, b) => a.localeCompare(b))]
})

function selectCloud(cloud: string) {
  selectedCloud.value = cloud
  if (selectedCategory.value !== 'All') {
    const valid = services.some(
      (s) => (cloud === 'All' || s.cloud === cloud) && s.category === selectedCategory.value
    )
    if (!valid) {
      selectedCategory.value = 'All'
    }
  }
}

const filteredServices = computed(() => {
  const q = search.value.trim().toLowerCase()
  const list = services.filter((s) => {
    if (selectedCloud.value !== 'All' && s.cloud !== selectedCloud.value) {
      return false
    }
    if (selectedCategory.value !== 'All' && s.category !== selectedCategory.value) {
      return false
    }
    if (selectedGrade.value !== 'All' && s.grade !== selectedGrade.value) {
      return false
    }
    if (onlyWithGuide.value && !s.hasGuide) {
      return false
    }
    if (!q) {
      return true
    }
    return (
      s.displayName.toLowerCase().includes(q) ||
      s.slug.toLowerCase().includes(q) ||
      s.cloud.toLowerCase().includes(q) ||
      s.category.toLowerCase().includes(q) ||
      s.protocol.toLowerCase().includes(q)
    )
  })

  return list.sort((a, b) => {
    const dir = sortAsc.value ? 1 : -1
    const av = sortValue(a, sortKey.value)
    const bv = sortValue(b, sortKey.value)
    if (typeof av === 'number' && typeof bv === 'number') {
      return (av - bv) * dir
    }
    return String(av).localeCompare(String(bv)) * dir
  })
})

function toggleSort(key: SortKey) {
  if (sortKey.value === key) {
    sortAsc.value = !sortAsc.value
    return
  }
  sortKey.value = key
  sortAsc.value = key === 'displayName' || key === 'category' || key === 'grade'
}

function setSortKey(key: SortKey) {
  sortKey.value = key
  sortAsc.value = key === 'displayName' || key === 'category' || key === 'grade'
}

function sortIndicator(key: SortKey): string {
  if (sortKey.value !== key) {
    return ''
  }
  return sortAsc.value ? ' ↑' : ' ↓'
}

function gradeClass(grade: string): string {
  if (grade === 'Removed') {
    return 'gs-grade gs-grade-removed'
  }
  if (grade.startsWith('A')) {
    return 'gs-grade gs-grade-a'
  }
  if (grade.startsWith('B')) {
    return 'gs-grade gs-grade-b'
  }
  return 'gs-grade gs-grade-c'
}

function resetFilters() {
  search.value = ''
  selectedCloud.value = 'All'
  selectedCategory.value = 'All'
  selectedGrade.value = 'All'
  onlyWithGuide.value = false
}
</script>

<template>
  <div class="gs-index">
    <div class="gs-cloud-bar" role="group" aria-label="Filter by cloud provider">
      <button
        v-for="tab in cloudTabs"
        :key="tab.name"
        type="button"
        class="gs-cloud-btn"
        :class="{ active: selectedCloud === tab.name }"
        :aria-pressed="selectedCloud === tab.name"
        @click="selectCloud(tab.name)"
      >
        <span>{{ tab.name }}</span>
        <span class="gs-cloud-count">{{ tab.count }}</span>
      </button>
    </div>

    <div class="gs-controls">
      <label class="gs-field">
        <span class="gs-field-label">Search</span>
        <input
          v-model="search"
          type="search"
          placeholder="Name, slug, protocol or category"
          class="gs-input"
        />
      </label>

      <label class="gs-field">
        <span class="gs-field-label">Category</span>
        <select v-model="selectedCategory" class="gs-select">
          <option v-for="cat in categories" :key="cat" :value="cat">{{ cat }}</option>
        </select>
      </label>

      <label class="gs-field">
        <span class="gs-field-label">Grade</span>
        <select v-model="selectedGrade" class="gs-select">
          <option v-for="g in grades" :key="g" :value="g">{{ g }}</option>
        </select>
      </label>

      <div class="gs-field gs-sort-field">
        <label class="gs-field-label" for="gs-sort-key">Sort by</label>
        <div class="gs-sort-row">
          <select
            id="gs-sort-key"
            class="gs-select"
            :value="sortKey"
            @change="setSortKey(($event.target as HTMLSelectElement).value as SortKey)"
          >
            <option v-for="o in sortOptions" :key="o.key" :value="o.key">{{ o.label }}</option>
          </select>
          <button
            type="button"
            class="gs-reset"
            :aria-label="sortAsc ? 'Ascending, switch to descending' : 'Descending, switch to ascending'"
            @click="sortAsc = !sortAsc"
          >
            {{ sortAsc ? '↑' : '↓' }}
          </button>
        </div>
      </div>

      <label class="gs-checkbox">
        <input v-model="onlyWithGuide" type="checkbox" />
        <span>Has usage guide</span>
      </label>

      <button
        v-if="search || selectedCloud !== 'All' || selectedCategory !== 'All' || selectedGrade !== 'All' || onlyWithGuide"
        type="button"
        class="gs-reset"
        @click="resetFilters"
      >
        Reset
      </button>
    </div>

    <p class="gs-result-count">
      Showing <strong>{{ filteredServices.length }}</strong> of {{ services.length }} services
    </p>

    <div tabindex="0" role="region" aria-labelledby="service-index-caption" class="gs-table-wrapper">
      <table class="gs-table">
        <caption id="service-index-caption" class="sr-only">
          Emulated services
        </caption>
        <thead>
          <tr>
            <th scope="col">
              <button type="button" class="gs-sort-btn" @click="toggleSort('displayName')">
                Service{{ sortIndicator('displayName') }}
              </button>
            </th>
            <th scope="col">
              <button type="button" class="gs-sort-btn" @click="toggleSort('category')">
                Category{{ sortIndicator('category') }}
              </button>
            </th>
            <th scope="col">
              <button type="button" class="gs-sort-btn" @click="toggleSort('grade')">
                Grade{{ sortIndicator('grade') }}
              </button>
            </th>
            <th scope="col">
              <button type="button" class="gs-sort-btn" @click="toggleSort('entries')">
                PARITY Entries{{ sortIndicator('entries') }}
              </button>
            </th>
            <th scope="col">Protocol</th>
            <th scope="col">
              <button type="button" class="gs-sort-btn" @click="toggleSort('knownGapsCount')">
                Open Gaps{{ sortIndicator('knownGapsCount') }}
              </button>
            </th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="svc in filteredServices" :key="svc.slug">
            <th scope="row">
              <a :href="withBase(`/services/${svc.slug}`)" class="gs-svc-link">{{ svc.displayName }}</a>
              <span v-if="svc.hasGuide" class="gs-guide-pill">Guide</span>
            </th>
            <td>{{ svc.category }}</td>
            <td>
              <span :class="gradeClass(svc.grade)">{{ svc.grade }}</span>
            </td>
            <td>
              <template v-if="svc.opsTotal > 0">{{ svc.opsTotal }}</template>
              <template v-else-if="svc.familiesTotal > 0">{{ svc.familiesTotal }} families</template>
              <template v-else>—</template>
            </td>
            <td>
              <code v-if="svc.protocol">{{ svc.protocol }}</code>
              <span v-else>—</span>
            </td>
            <td>
              <template v-if="svc.removed">Removed</template>
              <template v-else-if="svc.knownGapsCount === 0">None</template>
              <template v-else>{{ svc.knownGapsCount }}</template>
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<style scoped>
.gs-cloud-bar {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem;
  margin: 1.25rem 0 0.9rem;
}

.gs-cloud-btn {
  display: inline-flex;
  align-items: center;
  gap: 0.45rem;
  padding: 0.4rem 0.78rem;
  border-radius: var(--bbw-radius-sm, 4px);
  border: 1px solid var(--bbw-border, var(--vp-c-border));
  background: var(--bbw-bg-elevated, var(--vp-c-bg-soft));
  color: var(--vp-c-text-1);
  font-family: var(--vp-font-family-mono);
  font-size: 0.8rem;
  font-weight: 600;
  cursor: pointer;
  transition: border-color 0.15s ease, background-color 0.15s ease, color 0.15s ease;
}

.gs-cloud-btn:hover {
  border-color: var(--vp-c-brand-1);
  color: var(--vp-c-brand-1);
}

.gs-cloud-btn.active {
  background: var(--vp-c-brand-1);
  border-color: var(--vp-c-brand-1);
  color: #ffffff;
}

.dark .gs-cloud-btn.active {
  color: #0b1120;
}

.gs-cloud-count {
  font-size: 0.76rem;
  opacity: 0.82;
}

.gs-controls {
  display: flex;
  flex-wrap: wrap;
  gap: 0.75rem 1rem;
  align-items: flex-end;
  margin: 0.5rem 0 0.75rem;
}

.gs-field {
  display: flex;
  flex-direction: column;
  gap: 0.25rem;
  min-width: 150px;
  flex: 1 1 180px;
}

.gs-field-label {
  font-size: 0.78rem;
  font-weight: 600;
  color: var(--vp-c-text-2);
}

.gs-input,
.gs-select {
  border: 1px solid var(--bbw-border-strong, var(--vp-c-border));
  background: var(--bbw-bg-elevated, var(--vp-c-bg-soft));
  color: var(--vp-c-text-1);
  border-radius: var(--bbw-radius-sm, 4px);
  padding: 0.45rem 0.7rem;
  font-size: 0.88rem;
}

.gs-checkbox {
  display: inline-flex;
  align-items: center;
  gap: 0.45rem;
  padding-bottom: 0.45rem;
  font-size: 0.88rem;
  cursor: pointer;
}

.gs-reset {
  padding: 0.45rem 0.85rem;
  border-radius: var(--bbw-radius-sm, 4px);
  border: 1px solid var(--bbw-border-strong, var(--vp-c-border));
  background: var(--bbw-bg-elevated, var(--vp-c-bg-soft));
  font-size: 0.85rem;
  cursor: pointer;
}

.gs-reset:hover {
  border-color: var(--vp-c-brand-1);
  color: var(--vp-c-brand-1);
}

.gs-result-count {
  margin: 0 0 0.75rem;
  font-size: 0.88rem;
  color: var(--vp-c-text-2);
}

.gs-table-wrapper {
  overflow: auto;
  max-inline-size: 100%;
  max-block-size: min(680px, 75vh);
  container-type: inline-size;
  border: 1px solid var(--bbw-border-strong, var(--vp-c-divider));
  border-radius: var(--bbw-radius-md, 6px);
  background: var(--bbw-bg-elevated, var(--vp-c-bg));
}

.gs-table {
  width: 100%;
  margin: 0;
  border-collapse: separate;
  border-spacing: 0;
  --label-2: "Category";
  --label-3: "Grade";
  --label-4: "PARITY Entries";
  --label-5: "Protocol";
  --label-6: "Open Gaps";
}

.gs-table thead {
  position: sticky;
  inset-block-start: 0;
  z-index: 2;
  background: var(--vp-c-bg-soft);
}

.gs-table th,
.gs-table td {
  padding: 0.6rem 0.85rem;
  text-align: left;
  border-bottom: 1px solid var(--vp-c-divider);
  font-size: 0.9rem;
}

.gs-table tbody th {
  position: sticky;
  inset-inline-start: 0;
  z-index: 1;
  background: var(--vp-c-bg);
  font-weight: 600;
}

.gs-sort-row {
  display: flex;
  gap: 0.5rem;
}

.gs-sort-row .gs-select {
  flex: 1 1 auto;
}

.gs-sort-btn {
  background: none;
  border: none;
  padding: 0;
  font: inherit;
  font-weight: 600;
  color: var(--vp-c-text-1);
  cursor: pointer;
  white-space: nowrap;
}

.gs-sort-btn:hover {
  color: var(--vp-c-brand-1);
}

.gs-svc-link {
  font-weight: 600;
  text-decoration: none;
}

.gs-svc-link:hover {
  text-decoration: underline;
}

.gs-guide-pill {
  display: inline-block;
  margin-left: 0.45rem;
  padding: 0.08rem 0.42rem;
  border-radius: var(--bbw-radius-xs, 3px);
  font-family: var(--vp-font-family-mono);
  font-size: 0.68rem;
  font-weight: 600;
  background: var(--vp-c-brand-soft);
  color: var(--vp-c-brand-1);
}

@container (width < 640px) {
  .gs-table,
  .gs-table thead,
  .gs-table tbody,
  .gs-table tr,
  .gs-table th,
  .gs-table td {
    display: block;
  }

  .gs-table thead {
    display: none;
  }

  .gs-table tr {
    margin-block-end: 0.85rem;
    border-bottom: 2px solid var(--vp-c-divider);
  }

  .gs-table tbody th {
    position: sticky;
    inset-block-start: 0;
    z-index: 2;
    background: var(--vp-c-bg-soft);
  }

  .gs-table td:nth-child(2)::before {
    content: var(--label-2) ": ";
    font-weight: 600;
    color: var(--vp-c-text-2);
  }
  .gs-table td:nth-child(3)::before {
    content: var(--label-3) ": ";
    font-weight: 600;
    color: var(--vp-c-text-2);
  }
  .gs-table td:nth-child(4)::before {
    content: var(--label-4) ": ";
    font-weight: 600;
    color: var(--vp-c-text-2);
  }
  .gs-table td:nth-child(5)::before {
    content: var(--label-5) ": ";
    font-weight: 600;
    color: var(--vp-c-text-2);
  }
  .gs-table td:nth-child(6)::before {
    content: var(--label-6) ": ";
    font-weight: 600;
    color: var(--vp-c-text-2);
  }
}
</style>
