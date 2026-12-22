<script setup>
import { onBeforeUnmount, onMounted, ref, watch } from 'vue'
import * as echarts from 'echarts/core'
import { BarChart, LineChart, PieChart } from 'echarts/charts'
import { GridComponent, LegendComponent, MarkAreaComponent, TooltipComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'

echarts.use([
  LineChart,
  BarChart,
  PieChart,
  GridComponent,
  TooltipComponent,
  LegendComponent,
  MarkAreaComponent,
  CanvasRenderer
])

const props = defineProps({
  option: { type: Object, required: true },
  height: { type: String, default: '300px' },
  ariaLabel: { type: String, default: '图表' }
})

const containerRef = ref(null)
let chart = null
let resizeObserver = null

function renderChart() {
  if (!containerRef.value) return
  try {
    if (!chart) {
      chart = echarts.init(containerRef.value, null, { renderer: 'canvas' })
    }
    chart.setOption(props.option, true)
    chart.resize()
  } catch {
    // 无 canvas 能力的测试/降级环境：保留容器与文本替代，不让整页报错
    chart = null
  }
}

function handleResize() {
  try {
    chart?.resize()
  } catch {
    // 已销毁或环境不支持，忽略
  }
}

onMounted(() => {
  renderChart()
  window.addEventListener('resize', handleResize)
  if (typeof ResizeObserver !== 'undefined' && containerRef.value) {
    resizeObserver = new ResizeObserver(handleResize)
    resizeObserver.observe(containerRef.value)
  }
})

watch(
  () => props.option,
  () => renderChart(),
  { deep: true }
)

onBeforeUnmount(() => {
  window.removeEventListener('resize', handleResize)
  resizeObserver?.disconnect()
  resizeObserver = null
  try {
    chart?.dispose()
  } catch {
    // 忽略销毁阶段异常
  }
  chart = null
})
</script>

<template>
  <div
    ref="containerRef"
    class="report-chart"
    :style="{ height }"
    role="img"
    :aria-label="ariaLabel"
  />
</template>

<style scoped>
.report-chart {
  width: 100%;
  min-width: 0;
}
</style>
