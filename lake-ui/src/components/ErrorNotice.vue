<script setup>
import { computed } from 'vue'

const props = defineProps({
  error: { type: Object, default: null },
  title: { type: String, default: '' },
  /** 依赖门拦截时展示「转入回填批次按 DAG 连带回填」的引导 */
  backfill: { type: Boolean, default: false }
})

defineEmits(['retry', 'backfill'])

const codeText = computed(() => props.error?.code || 'CLIENT_UNKNOWN')
const statusText = computed(() =>
  props.error && props.error.status ? `HTTP ${props.error.status}` : '网络错误'
)
/** 非重试类错误（如 SQL 不合法）不展示重试按钮，避免让人反复点同一个坏请求 */
const canRetry = computed(() => props.error?.retryable !== false)
</script>

<template>
  <el-alert v-if="error" type="error" :closable="false" show-icon class="err-box">
    <template #title>
      <span class="err-title">{{ title || '请求失败' }}</span>
      <el-tag size="small" type="danger" effect="light" class="code-tag">{{ codeText }}</el-tag>
      <el-tag size="small" effect="light" class="code-tag">{{ statusText }}</el-tag>
    </template>

    <pre class="msg">{{ error.message }}</pre>
    <div v-if="error.hint" class="hint">提示：{{ error.hint }}</div>
    <div v-if="error.traceId" class="trace">traceId：{{ error.traceId }}</div>

    <div v-if="canRetry || backfill" class="actions">
      <el-button v-if="canRetry" size="small" @click="$emit('retry')">重试</el-button>
      <span v-if="canRetry && error.retryAfterSeconds" class="hint">建议 {{ error.retryAfterSeconds }} 秒后重试</span>
      <el-button v-if="backfill" size="small" type="primary" @click="$emit('backfill')">
        用回填批次一键连带回填
      </el-button>
    </div>
  </el-alert>
</template>

<style scoped>
.err-title {
  vertical-align: 1px;
}

.code-tag {
  margin-left: 8px;
  vertical-align: 1px;
}

.msg {
  margin: 4px 0 0;
  white-space: pre-wrap;
  word-break: break-word;
  font: 12px/1.6 var(--mono);
  color: #ffd0d0;
}

.hint,
.trace {
  margin-top: 6px;
  font-size: 12px;
  color: var(--muted);
}

.trace {
  font-family: var(--mono);
  word-break: break-all;
}

.actions {
  margin-top: 8px;
}

.actions .hint {
  margin-left: 8px;
}
</style>
