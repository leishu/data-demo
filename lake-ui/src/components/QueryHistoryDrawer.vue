<script setup>
import { computed, ref, watch } from 'vue'
import { ElMessage } from 'element-plus/es/components/message/index.mjs'
import { api } from '@/api'
import { fmtTime } from '@/utils'
import ErrorNotice from '@/components/ErrorNotice.vue'

const props = defineProps({
  modelValue: { type: Boolean, default: false }
})
const emit = defineEmits(['update:modelValue', 'use-sql'])

const historyLoading = ref(false)
const historyError = ref(null)
const historyItems = ref([])
const nextCursor = ref(null)
const source = ref('db')
const degraded = ref(false)
const loadingMore = ref(false)
const loadMoreError = ref(null)

const favoritesLoading = ref(false)
const favoritesError = ref(null)
const favorites = ref([])

const keyword = ref('')
const onlyFavorites = ref(false)
const busyId = ref('')

const open = computed({
  get: () => props.modelValue,
  set: (value) => emit('update:modelValue', value)
})

const visibleFavorites = computed(() => {
  const text = keyword.value.trim().toLowerCase()
  if (!text) return favorites.value
  return favorites.value.filter((favorite) =>
    `${favorite.name || ''} ${favorite.sql || ''} ${favorite.sqlFp || ''}`.toLowerCase().includes(text)
  )
})

/** 按 sql_fp 去重（保留最新的那条），只留下看收藏与关键词命中的条目 */
const visibleHistory = computed(() => {
  const text = keyword.value.trim().toLowerCase()
  const seen = new Set()
  const result = []
  for (const item of historyItems.value) {
    if (onlyFavorites.value && !item.favoriteId) continue
    if (item.sqlFp) {
      if (seen.has(item.sqlFp)) continue
      seen.add(item.sqlFp)
    }
    if (text) {
      const hay = `${item.sql || ''} ${item.sqlFp || ''}`.toLowerCase()
      if (!hay.includes(text)) continue
    }
    result.push(item)
  }
  return result
})

const outcomeTone = (outcome) => {
  if (outcome === 'success') return 'success'
  if (outcome === 'cancelled') return 'warning'
  return 'danger'
}

async function loadHistory() {
  historyLoading.value = true
  historyError.value = null
  loadMoreError.value = null
  try {
    const page = await api.queryHistory({ limit: 50 })
    historyItems.value = page.items || []
    nextCursor.value = page.nextCursor || null
    source.value = page.source || 'db'
    degraded.value = !!page.degraded
  } catch (e) {
    historyError.value = e
    historyItems.value = []
    nextCursor.value = null
  } finally {
    historyLoading.value = false
  }
}

async function loadFavorites() {
  favoritesLoading.value = true
  favoritesError.value = null
  try {
    favorites.value = await api.queryFavorites()
  } catch (e) {
    favoritesError.value = e
    favorites.value = []
  } finally {
    favoritesLoading.value = false
  }
}

async function loadAll() {
  await Promise.all([loadHistory(), loadFavorites()])
}

async function loadMore() {
  if (!nextCursor.value || loadingMore.value) return
  loadingMore.value = true
  loadMoreError.value = null
  try {
    const page = await api.queryHistory({ limit: 50, cursor: nextCursor.value })
    historyItems.value = historyItems.value.concat(page.items || [])
    nextCursor.value = page.nextCursor || null
    source.value = page.source || source.value
    degraded.value = degraded.value || !!page.degraded
  } catch (e) {
    loadMoreError.value = e
  } finally {
    loadingMore.value = false
  }
}

async function addFavorite(item) {
  if (!item.sql) return
  busyId.value = item.eventId
  try {
    await api.addQueryFavorite({ sql: item.sql, name: '' })
    ElMessage.success('已收藏')
    await loadAll()
  } catch (e) {
    ElMessage.error(e.message || '收藏失败')
  } finally {
    busyId.value = ''
  }
}

async function removeFavorite(id, busyKey) {
  busyId.value = busyKey
  try {
    await api.removeQueryFavorite(id)
    ElMessage.success('已取消收藏')
    await loadAll()
  } catch (e) {
    ElMessage.error(e.message || '取消收藏失败')
  } finally {
    busyId.value = ''
  }
}

function useSql(sql, run) {
  if (!sql) return
  emit('use-sql', { sql, run })
  open.value = false
}

watch(
  () => props.modelValue,
  (value) => {
    if (value) loadAll()
  },
  { immediate: true }
)
</script>

<template>
  <el-drawer
    v-model="open"
    title="查询历史与收藏"
    size="600px"
    class="history-drawer"
  >
    <div class="panel">
      <div class="panel-toolbar">
        <el-input
          v-model="keyword"
          placeholder="按 SQL / sql_fp 搜索"
          size="small"
          clearable
          class="search-input"
        />
        <el-checkbox v-model="onlyFavorites" size="small">只看收藏</el-checkbox>
        <el-button size="small" text :loading="historyLoading || favoritesLoading" @click="loadAll">
          刷新
        </el-button>
      </div>
      <div class="panel-note">
        仅展示当前登录用户自己的查询与收藏；原文只在原文保险箱开启且归属本人时可读回。
      </div>

      <div class="section-title">我的收藏（{{ favorites.length }}）</div>
      <ErrorNotice v-if="favoritesError" :error="favoritesError" title="读不到收藏" @retry="loadFavorites" />
      <div v-else-if="favoritesLoading && !favorites.length" class="empty-hint">正在加载收藏…</div>
      <div v-else-if="!visibleFavorites.length" class="empty-hint">
        还没有收藏，可在查询台或历史列表点「收藏」。
      </div>
      <div
        v-for="favorite in favoritesError ? [] : visibleFavorites"
        :key="favorite.id"
        class="entry favorite-entry"
      >
        <div class="entry-head">
          <span class="entry-name">{{ favorite.name || favorite.sqlFp }}</span>
          <span class="faint mono">{{ favorite.sqlFp }}</span>
          <span class="spacer" />
          <el-button size="small" text @click="useSql(favorite.sql, false)">载入</el-button>
          <el-button size="small" type="primary" text @click="useSql(favorite.sql, true)">再执行</el-button>
          <el-button
            size="small"
            text
            type="danger"
            :loading="busyId === favorite.id"
            @click="removeFavorite(favorite.id, favorite.id)"
          >
            取消收藏
          </el-button>
        </div>
        <pre class="entry-sql">{{ favorite.sql }}</pre>
      </div>

      <div class="section-title">
        最近查询
        <span v-if="degraded" class="degraded-tag">降级：本实例内存缓冲（{{ source }}）</span>
      </div>
      <ErrorNotice v-if="historyError" :error="historyError" title="读不到查询历史" @retry="loadHistory" />
      <template v-else>
        <div v-if="historyLoading && !historyItems.length" class="empty-hint">正在加载历史…</div>
        <div v-else-if="!visibleHistory.length" class="empty-hint">还没有查询记录。</div>
        <div v-for="item in visibleHistory" :key="item.eventId" class="entry">
          <div class="entry-head">
            <span class="faint mono">{{ fmtTime(item.atMs) }}</span>
            <el-tag size="small" :type="outcomeTone(item.outcome)" effect="light">
              {{ item.outcome || 'unknown' }}
            </el-tag>
            <span class="faint">{{ item.rows }} 行 · {{ item.sqlLen }} 字符</span>
            <span class="spacer" />
            <el-button
              v-if="item.favoriteId"
              size="small"
              text
              :loading="busyId === item.eventId"
              @click="removeFavorite(item.favoriteId, item.eventId)"
            >
              ★ 已收藏
            </el-button>
            <el-button
              v-else
              size="small"
              text
              :disabled="!item.sql"
              :loading="busyId === item.eventId"
              title="原文未保存或不可读时不能收藏"
              @click="addFavorite(item)"
            >
              ☆ 收藏
            </el-button>
            <el-button size="small" text :disabled="!item.sql" @click="useSql(item.sql, false)">载入</el-button>
            <el-button size="small" type="primary" text :disabled="!item.sql" @click="useSql(item.sql, true)">
              再执行
            </el-button>
          </div>
          <pre v-if="item.sql" class="entry-sql">{{ item.sql }}</pre>
          <div v-else class="entry-sql missing">
            SQL 原文未保存（原文保险箱默认关闭）：指纹 {{ item.sqlFp || '—' }}
          </div>
        </div>
        <ErrorNotice v-if="loadMoreError" :error="loadMoreError" title="加载更多失败" @retry="loadMore" />
        <div v-if="nextCursor" class="load-more">
          <el-button size="small" text :loading="loadingMore" @click="loadMore">加载更多</el-button>
        </div>
      </template>
    </div>
  </el-drawer>
</template>

<style scoped>
.panel {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.panel-toolbar {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
}

.search-input {
  width: 220px;
}

.panel-note {
  font-size: 11.5px;
  color: var(--faint);
  line-height: 1.6;
}

.section-title {
  margin-top: 6px;
  font-size: 12.5px;
  font-weight: 600;
  color: var(--muted);
  display: flex;
  align-items: center;
  gap: 8px;
}

.degraded-tag {
  font-size: 11px;
  font-weight: 400;
  color: var(--warn);
}

.empty-hint {
  font-size: 12px;
  color: var(--faint);
  padding: 6px 0;
}

.entry {
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 8px 10px;
  background: var(--panel-2);
}

.entry-head {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.entry-name {
  font-size: 12.5px;
  font-weight: 600;
}

.spacer {
  margin-left: auto;
}

.mono {
  font-family: var(--mono);
  font-size: 11px;
}

.faint {
  font-size: 11.5px;
  color: var(--faint);
}

.entry-sql {
  margin: 6px 0 0;
  padding: 8px;
  border-radius: 6px;
  background: #0c1118;
  border: 1px solid var(--border-soft);
  color: #cfe0f5;
  font: 11.5px/1.6 var(--mono);
  white-space: pre-wrap;
  word-break: break-word;
  max-height: 140px;
  overflow: auto;
}

.entry-sql.missing {
  color: var(--faint);
}

.load-more {
  display: flex;
  justify-content: center;
  padding: 6px 0;
}
</style>
