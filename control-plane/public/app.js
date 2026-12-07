import { ICONS } from './icons.js?v=17'

const REFRESH_MS = 5000
const STREAM_STALE_MS = 12000
const WATCH_MS = 3000
const RECONNECT_MS = 10000
const THEME_KEY = 'vram-dispatch-theme'
const DISMISS_KEY = 'vram-dispatch-dismissed'
const MAX_FAILURES = 20

const $ = (id) => document.getElementById(id)
const el = {
  live: $('live'),
  liveText: $('live-text'),
  updated: $('updated'),
  banner: $('banner'),
  refresh: $('refresh'),
  theme: $('theme'),
  themeIcon: $('theme-icon'),
  themeMenu: $('theme-menu'),
  themeMeta: $('theme-color'),
  main: $('main'),
  statQueue: $('stat-queue'),
  statOnline: $('stat-online'),
  statFree: $('stat-free'),
  machines: $('machines'),
  machinesEmpty: $('machines-empty'),
  machinesCount: $('machines-count'),
  queue: $('queue'),
  queueEmpty: $('queue-empty'),
  queueCount: $('queue-count'),
  failures: $('failures'),
  failuresEmpty: $('failures-empty'),
  failuresCount: $('failures-count'),
  dismissAll: $('dismiss-all'),
  backdrop: $('backdrop'),
  detail: $('detail'),
  detailClose: $('detail-close'),
  detailTitle: $('detail-title'),
  detailChip: $('detail-chip'),
  detailList: $('detail-list'),
  toast: $('toast'),
}

const STATE = {
  ready: { label: '空闲', chip: '' },
  draining: { label: '退出中', chip: 'is-warn' },
  unloading: { label: '整理中', chip: 'is-warn' },
  error: { label: '出错', chip: 'is-bad' },
  offline: { label: '离线', chip: 'is-bad' },
}

const CAPABILITIES = [
  [/fl2va|ref2va|h3-video|t2v|fake-video|video/i, '视频生成'],
  [/h3-image|fake-image|sdxl|flux|image/i, '图片生成'],
  [/music|audio|tts/i, '音乐生成'],
  [/seedvr|upscale|super/i, '画质增强'],
]

const FAILURE_TAG = {
  vram_preempted: '空间不足',
  worker_lost: '掉线',
  runner_crashed: '异常退出',
  transient_network: '网络抖动',
  timeout: '超时',
  loading_timeout: '准备超时',
  invalid_input: '内容问题',
  oom_input_too_large: '素材太大',
  unknown_model: '不支持',
}

const FAILURE_TEXT = {
  vram_preempted: '已自动换一台',
  worker_lost: '任务已自动转移',
  runner_crashed: '生成程序被结束',
  transient_network: '已自动重试',
}

function failureText(code, modelKey) {
  const follow = FAILURE_TEXT[code]
  return `${follow ? `${follow} · ` : ''}${capabilityOf(modelKey)}`
}

const THEME_LABEL = { auto: '自动', light: '亮', dark: '暗' }
const THEME_ICON = { auto: 'monitor', light: 'sun', dark: 'moon' }

let degraded = false
let pollTimer = 0
let reconnectTimer = 0
let lastStreamAt = Date.now()
let source = null
let model = null
let dismissed = new Set(readDismissed())
let showAllFailures = false
let toastTimer = 0
let lastFocus = null

export function capabilityOf(key) {
  if (typeof key !== 'string') return '生成任务'
  for (const [pattern, label] of CAPABILITIES) if (pattern.test(key)) return label
  return '生成任务'
}

function readDismissed() {
  try {
    const raw = JSON.parse(localStorage.getItem(DISMISS_KEY) ?? '[]')
    return Array.isArray(raw) ? raw.filter((id) => typeof id === 'string') : []
  } catch {
    return []
  }
}

function saveDismissed() {
  try {
    localStorage.setItem(DISMISS_KEY, JSON.stringify([...dismissed].slice(-200)))
  } catch {
    /* 隐私模式里存不了也不影响看 */
  }
}

function hydrateIcons(root = document) {
  for (const holder of root.querySelectorAll('[data-icon]')) {
    const svg = ICONS[holder.dataset.icon]
    if (svg && !holder.firstElementChild) holder.innerHTML = svg
  }
}

function icon(name) {
  const span = document.createElement('span')
  span.className = 'icon'
  span.dataset.icon = name
  span.setAttribute('aria-hidden', 'true')
  hydrateIcons({ querySelectorAll: () => [span] })
  return span
}

function num(value) {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 ? value : 0
}

function gb(mib) {
  return (num(mib) / 1024).toFixed(1)
}

function relative(seconds) {
  const diff = Math.max(0, Math.round(seconds))
  if (diff < 10) return '刚刚'
  if (diff < 60) return `${diff} 秒前`
  if (diff < 3600) return `${Math.round(diff / 60)} 分钟前`
  if (diff < 86400) return `${Math.round(diff / 3600)} 小时前`
  return `${Math.round(diff / 86400)} 天前`
}

function since(seconds) {
  if (seconds < 60) return `已等 ${seconds} 秒`
  return `已等 ${Math.round(seconds / 60)} 分钟`
}

function toast(message) {
  el.toast.textContent = message
  el.toast.hidden = false
  clearTimeout(toastTimer)
  toastTimer = setTimeout(() => {
    el.toast.hidden = true
  }, 2800)
}

function setLive() {
  if (degraded) {
    el.live.dataset.state = 'down'
    el.liveText.textContent = '连接中断'
    return
  }
  if (!model) {
    el.live.dataset.state = 'connecting'
    el.liveText.textContent = '连接中'
    return
  }
  const online = model.workers.filter((worker) => worker.state !== 'offline')
  const running = online.reduce((sum, worker) => sum + worker.running.length, 0)
  const offline = model.workers.length - online.length
  if (online.length === 0) {
    el.live.dataset.state = 'offline'
    el.liveText.textContent = model.workers.length ? '机器都掉线了' : '没有机器在线'
  } else if (running > 0) {
    el.live.dataset.state = 'busy'
    el.liveText.textContent = '忙碌'
  } else if (offline > 0) {
    el.live.dataset.state = 'warn'
    el.liveText.textContent = `空闲 · ${offline} 台掉线`
  } else {
    el.live.dataset.state = 'idle'
    el.liveText.textContent = '空闲'
  }
}

function tickClock() {
  if (!model) return
  const ago = Math.max(0, Math.floor(Date.now() / 1000 - model.generatedAt))
  el.updated.textContent = relative(ago)
  for (const node of document.querySelectorAll('[data-ago]')) {
    node.textContent = relative(Math.max(0, Math.floor(Date.now() / 1000 - Number(node.dataset.ago))))
  }
}

function normalize(raw) {
  if (!raw || typeof raw !== 'object') return null
  const workers = Array.isArray(raw.workers) ? raw.workers.filter((worker) => worker && typeof worker === 'object') : []
  const queue = raw.queue && typeof raw.queue === 'object' ? raw.queue : {}
  const jobs = Array.isArray(queue.jobs) ? queue.jobs.filter((job) => job && typeof job === 'object') : []
  const failures = Array.isArray(raw.recentFailures)
    ? raw.recentFailures.filter((row) => row && typeof row === 'object')
    : []
  return {
    generatedAt: num(raw.generatedAt) || Math.floor(Date.now() / 1000),
    total: num(queue.total),
    workers: workers.map((worker) => ({
      index: num(worker.index),
      gpuName: String(worker.gpuName ?? ''),
      totalMib: num(worker.vramTotalMib),
      freeMib: num(worker.freeMib),
      externalMib: num(worker.externalUsedMib),
      managedMib: num(worker.managedUsedMib),
      state: STATE[worker.state] ? worker.state : 'offline',
      loaded: Array.isArray(worker.loadedModels) ? worker.loadedModels.filter((x) => typeof x === 'string') : [],
      running: Array.isArray(worker.running)
        ? worker.running
            .filter((job) => job && typeof job === 'object')
            .map((job) => ({
              modelKey: String(job.modelKey ?? ''),
              progress: Math.min(1, Math.max(0, num(job.progress) || 0)),
            }))
        : [],
      lastSeenAt: num(worker.lastSeenAt),
    })),
    queue: jobs.map((job) => ({
      modelKey: String(job.modelKey ?? ''),
      priority: String(job.priority ?? 'normal'),
      waitingSec: num(job.waitingSec),
    })),
    failures: failures.slice(0, MAX_FAILURES).map((row) => ({
      key: `${num(row.at)}-${String(row.modelKey ?? '')}-${String(row.code ?? '')}`,
      modelKey: String(row.modelKey ?? ''),
      code: String(row.code ?? ''),
      at: num(row.at),
    })),
    visible: Math.max(0, workers.filter((worker) => worker.state !== 'offline').length),
  }
}

function render() {
  if (!model) return
  el.main.setAttribute('aria-busy', 'false')
  const freeMib = model.workers
    .filter((worker) => worker.state !== 'offline')
    .reduce((sum, worker) => sum + worker.freeMib, 0)
  el.statQueue.textContent = String(model.total)
  el.statOnline.textContent = String(model.visible)
  el.statFree.textContent = gb(freeMib)

  setLive()
  renderMachines()
  renderQueue()
  renderFailures()
  tickClock()
}

function workerNumber(worker) {
  return worker.index + 1
}

function subOf(worker) {
  if (worker.state === 'offline') {
    const ago = Math.max(0, Math.floor(Date.now() / 1000 - worker.lastSeenAt))
    return ago > 60 ? `失联 ${Math.round(ago / 60)} 分钟` : '刚掉线'
  }
  if (worker.running.length > 0) return ''
  if (worker.state === 'ready') return worker.loaded.length ? '已就绪' : ''
  return STATE[worker.state].label
}

function buildMeter(worker) {
  const total = worker.totalMib
  const used = Math.min(total, worker.managedMib)
  const ext = Math.min(Math.max(0, total - used), worker.externalMib)
  const wrap = document.createElement('div')
  wrap.className = 'meter'
  wrap.setAttribute('role', 'img')
  wrap.setAttribute('aria-label', `已用 ${gb(used)}，其他程序 ${gb(ext)}，共 ${gb(total)} GB`)
  const usedBar = document.createElement('span')
  usedBar.className = 'meter-used'
  usedBar.style.width = total ? `${(used / total) * 100}%` : '0%'
  const extBar = document.createElement('span')
  extBar.className = 'meter-ext'
  extBar.style.width = total ? `${(ext / total) * 100}%` : '0%'
  wrap.append(usedBar, extBar)
  const label = document.createElement('p')
  label.className = 'meter-label'
  label.textContent = total
    ? `已用 ${gb(used + ext)} / ${Math.round(total / 1024)} GB${ext ? ` · 其他程序 ${gb(ext)} GB` : ''}`
    : '还没上报用量'
  const frag = document.createDocumentFragment()
  frag.append(wrap, label)
  return frag
}

function buildTask(job) {
  const box = document.createElement('div')
  box.className = 'task'
  const row = document.createElement('div')
  row.className = 'task-row'
  const name = document.createElement('span')
  name.className = 'task-name'
  name.textContent = capabilityOf(job.modelKey)
  const pct = document.createElement('span')
  pct.className = 'task-pct'
  const starting = job.progress < 0.02
  pct.textContent = starting ? '准备中' : `${Math.round(job.progress * 100)}%`
  row.append(name, pct)
  const bar = document.createElement('div')
  bar.className = `bar${starting ? ' is-starting' : ''}`
  bar.setAttribute('role', 'progressbar')
  bar.setAttribute('aria-valuemin', '0')
  bar.setAttribute('aria-valuemax', '100')
  bar.setAttribute('aria-valuenow', String(Math.round(job.progress * 100)))
  const fill = document.createElement('div')
  fill.className = 'bar-fill'
  fill.style.width = `${Math.max(0, job.progress) * 100}%`
  bar.append(fill)
  box.append(row, bar)
  return box
}

function renderMachines() {
  el.machines.replaceChildren()
  el.machinesCount.textContent = model.workers.length ? `${model.visible} 台在线` : ''
  el.machinesEmpty.hidden = model.workers.length > 0
  for (const worker of model.workers) {
    const state = STATE[worker.state]
    const card = document.createElement('article')
    card.className = 'machine'
    card.tabIndex = 0
    card.setAttribute('role', 'button')
    card.setAttribute('aria-label', `机器 ${workerNumber(worker)}，${worker.running.length ? '运行中' : state.label}，查看详情`)

    const head = document.createElement('div')
    head.className = 'machine-head'
    const ident = document.createElement('div')
    const title = document.createElement('h3')
    title.className = 'machine-name'
    title.textContent = `机器 ${workerNumber(worker)}`
    const sub = document.createElement('p')
    sub.className = 'machine-sub'
    const subText = subOf(worker)
    sub.textContent = subText
    sub.hidden = !subText
    ident.append(title, sub)
    const chip = document.createElement('span')
    chip.className = `chip ${worker.state === 'offline' ? 'is-bad' : worker.running.length ? 'is-busy' : state.chip}`.trim()
    if (worker.state === 'offline') chip.append(document.createTextNode(state.label))
    else chip.textContent = worker.running.length ? '运行中' : state.label
    const arrow = document.createElement('span')
    arrow.className = 'machine-arrow'
    arrow.setAttribute('aria-hidden', 'true')
    arrow.append(icon('chevron'))
    head.append(ident, chip, arrow)

    card.append(head, buildMeter(worker))
    if (worker.running.length > 0) card.append(buildTask(worker.running[0]))
    else if (worker.loaded.length && worker.state === 'ready') {
      const note = document.createElement('p')
      note.className = 'idle-note'
      note.textContent = `已准备：${[...new Set(worker.loaded.map(capabilityOf))].join('、')}`
      card.append(note)
    }

    const open = () => openDetail(worker)
    card.addEventListener('click', open)
    card.addEventListener('keydown', (event) => {
      if (event.key === 'Enter' || event.key === ' ') {
        event.preventDefault()
        open()
      }
    })
    el.machines.append(card)
  }
}

function renderQueue() {
  el.queue.replaceChildren()
  el.queueCount.textContent = model.total ? `${model.total} 单` : ''
  el.queueEmpty.hidden = model.total > 0
  for (const job of model.queue) {
    const row = document.createElement('li')
    const name = document.createElement('span')
    name.className = 'queue-name'
    name.textContent = capabilityOf(job.modelKey)
    const wait = document.createElement('span')
    wait.className = 'queue-wait'
    wait.textContent = since(job.waitingSec)
    row.append(name, wait)
    el.queue.append(row)
  }
}

function buildTech(job) {
  const details = document.createElement('details')
  const summary = document.createElement('summary')
  summary.textContent = '技术详情'
  const list = document.createElement('dl')
  list.className = 'tech'
  const rows = [
    ['模型', job.modelKey || '未知'],
    ['代码', job.code || '未知'],
  ]
  for (const [key, value] of rows) {
    const dt = document.createElement('dt')
    dt.textContent = key
    const dd = document.createElement('dd')
    dd.textContent = value
    list.append(dt, dd)
  }
  details.append(summary, list)
  return details
}

function renderFailures() {
  el.failures.replaceChildren()
  const now = Math.floor(Date.now() / 1000)
  const visible = model.failures
    .filter((row) => !dismissed.has(row.key))
    .map((row) => ({ ...row, ago: Math.max(0, now - row.at) }))
  const shown = showAllFailures ? visible : visible.slice(0, 3)
  el.failuresCount.textContent = visible.length ? `${visible.length} 条` : ''
  el.failuresEmpty.hidden = visible.length > 0
  el.dismissAll.hidden = visible.length === 0

  for (const job of shown) {
    const item = document.createElement('li')
    const line = document.createElement('div')
    line.className = 'fail-line'
    const tag = document.createElement('span')
    tag.className = 'fail-tag'
    tag.textContent = FAILURE_TAG[job.code] ?? '失败'
    const conclusion = document.createElement('span')
    conclusion.className = 'fail-text'
    conclusion.textContent = failureText(job.code, job.modelKey)
    const ago = document.createElement('span')
    ago.className = 'fail-time'
    ago.dataset.ago = String(job.at)
    ago.textContent = relative(job.ago)
    line.append(tag, conclusion, ago)

    const read = document.createElement('button')
    read.className = 'fail-read'
    read.type = 'button'
    read.setAttribute('aria-label', '标为已读')
    read.append(icon('cancel'))
    read.addEventListener('click', (event) => {
      event.stopPropagation()
      dismissed.add(job.key)
      saveDismissed()
      renderFailures()
    })

    item.append(read, line, buildTech(job))
    el.failures.append(item)
  }

  const hidden = visible.length - shown.length
  if (hidden > 0) {
    const more = document.createElement('button')
    more.className = 'text-btn'
    more.type = 'button'
    more.textContent = `还有 ${hidden} 条`
    more.style.margin = '6px 0 0'
    more.addEventListener('click', () => {
      showAllFailures = true
      renderFailures()
    })
    el.failures.append(more)
  }
}

function detailRow(dtText, ddText) {
  const dt = document.createElement('dt')
  dt.textContent = dtText
  const dd = document.createElement('dd')
  dd.textContent = ddText
  return [dt, dd]
}

function openDetail(worker) {
  lastFocus = document.activeElement
  const state = STATE[worker.state]
  const label = worker.running.length ? '运行中' : state.label
  el.detailTitle.textContent = `机器 ${workerNumber(worker)}`
  el.detailChip.className = 'chip'
  el.detailChip.textContent = label
  if (worker.running.length) el.detailChip.classList.add('is-busy')
  else if (state.chip) el.detailChip.classList.add(state.chip)
  el.detailList.replaceChildren()
  const used = Math.min(worker.totalMib, worker.managedMib + worker.externalMib)
  const runningKey = worker.running[0]?.modelKey
  const prepared = worker.loaded.filter((key) => key !== runningKey)
  const pairs = [
    ['状态', label],
    ['显卡', worker.gpuName || '没有上报'],
    ['已用', worker.totalMib ? `${gb(used)} / ${Math.round(worker.totalMib / 1024)} GB` : '没有上报'],
    ['其中其他程序', `${gb(worker.externalMib)} GB`],
    ['还剩', `${gb(worker.freeMib)} GB`],
    ['已准备', prepared.length ? [...new Set(prepared.map(capabilityOf))].join('、') : '暂未准备其他'],
    ['正在做', worker.running.length ? capabilityOf(worker.running[0].modelKey) : '无'],
    ['最后响应', worker.state === 'offline' ? relative(Math.max(0, Math.floor(Date.now() / 1000 - worker.lastSeenAt))) : '刚刚'],
  ]
  for (const [key, value] of pairs) el.detailList.append(...detailRow(key, value))
  el.detail.hidden = false
  el.backdrop.hidden = false
  el.detailClose.focus()
}

function closeDetail() {
  el.detail.hidden = true
  el.backdrop.hidden = true
  if (lastFocus instanceof HTMLElement) lastFocus.focus()
}

function setTheme(choice) {
  const dark = choice === 'dark' || (choice === 'auto' && matchMedia('(prefers-color-scheme: dark)').matches)
  document.documentElement.classList.toggle('dark', dark)
  document.documentElement.style.colorScheme = dark ? 'dark' : 'light'
  el.themeMeta.content = dark ? '#15171a' : '#f5f6f8'
  el.themeIcon.innerHTML = ICONS[THEME_ICON[choice]]
  el.theme.setAttribute('aria-label', `配色模式：${THEME_LABEL[choice]}，点击切换`)
  for (const option of el.themeMenu.querySelectorAll('[data-theme]')) {
    option.setAttribute('aria-checked', String(option.dataset.theme === choice))
  }
}

function readTheme() {
  try {
    const value = localStorage.getItem(THEME_KEY)
    return value === 'light' || value === 'dark' ? value : 'auto'
  } catch {
    return 'auto'
  }
}

let theme = readTheme()
setTheme(theme)

el.theme.addEventListener('click', () => {
  const open = el.themeMenu.hidden
  el.themeMenu.hidden = !open
  el.theme.setAttribute('aria-expanded', String(open))
  if (open) el.themeMenu.querySelector('[data-theme]')?.focus()
})
for (const option of el.themeMenu.querySelectorAll('[data-theme]')) {
  option.addEventListener('click', () => {
    theme = option.dataset.theme
    setTheme(theme)
    try {
      if (theme === 'auto') localStorage.removeItem(THEME_KEY)
      else localStorage.setItem(THEME_KEY, theme)
    } catch {
      /* 存不了就只在本页生效 */
    }
    el.themeMenu.hidden = true
    el.theme.setAttribute('aria-expanded', 'false')
    el.theme.focus()
  })
}
document.addEventListener('click', (event) => {
  if (!el.themeMenu.hidden && !el.themeMenu.contains(event.target) && !el.theme.contains(event.target)) {
    el.themeMenu.hidden = true
    el.theme.setAttribute('aria-expanded', 'false')
  }
})
matchMedia('(prefers-color-scheme: dark)').addEventListener('change', () => {
  if (theme === 'auto') setTheme('auto')
})

document.addEventListener('keydown', (event) => {
  if (event.key !== 'Escape') return
  if (!el.detail.hidden) closeDetail()
  if (!el.themeMenu.hidden) {
    el.themeMenu.hidden = true
    el.theme.setAttribute('aria-expanded', 'false')
    el.theme.focus()
  }
})

el.detailClose.addEventListener('click', closeDetail)
el.backdrop.addEventListener('click', closeDetail)

el.dismissAll.addEventListener('click', () => {
  for (const row of model?.failures ?? []) dismissed.add(row.key)
  saveDismissed()
  showAllFailures = false
  renderFailures()
})

function setDegraded(next, why) {
  if (degraded === next) return
  degraded = next
  el.banner.hidden = !next
  el.main.setAttribute('aria-busy', String(next ? 'true' : 'false'))
  setLive()
  if (next) {
    el.banner.title = why ?? ''
    clearInterval(pollTimer)
    pollTimer = setInterval(() => void load(), REFRESH_MS)
  } else {
    clearInterval(pollTimer)
    pollTimer = 0
  }
}

async function load() {
  el.refresh.classList.add('is-busy')
  try {
    const controller = new AbortController()
    const timeout = setTimeout(() => controller.abort(), 4000)
    const response = await fetch('/v1/cluster/status', { signal: controller.signal, cache: 'no-store' })
    clearTimeout(timeout)
    if (!response.ok) throw new Error(`HTTP ${response.status}`)
    const next = normalize(await response.json())
    if (!next) throw new Error('empty')
    model = next
    lastStreamAt = Date.now()
    setDegraded(false)
    render()
  } catch (error) {
    if (!model) {
      setLive()
      setDegraded(true, error instanceof Error ? error.message : String(error))
    } else if (Date.now() - lastStreamAt > STREAM_STALE_MS) {
      setDegraded(true, error instanceof Error ? error.message : String(error))
    }
  } finally {
    el.refresh.classList.remove('is-busy')
  }
}

el.refresh.addEventListener('click', () => void load())

function connect() {
  source?.close()
  source = new EventSource('/v1/cluster/events')
  source.addEventListener('snapshot', (event) => {
    model = normalize(JSON.parse(event.data))
    lastStreamAt = Date.now()
    setDegraded(false)
    if (model) render()
  })
  source.addEventListener('cluster', (event) => {
    lastStreamAt = Date.now()
    const next = normalize(JSON.parse(event.data))
    if (next) {
      model = next
      setDegraded(false)
      render()
    }
  })
  source.addEventListener('error', () => {
    source?.close()
    source = null
    if (Date.now() - lastStreamAt > STREAM_STALE_MS) setDegraded(true, 'stream')
    clearTimeout(reconnectTimer)
    reconnectTimer = setTimeout(connect, RECONNECT_MS)
  })
}

setInterval(() => {
  tickClock()
  if (Date.now() - lastStreamAt > STREAM_STALE_MS) {
    if (!degraded) setDegraded(true, 'stale')
    if (!source) {
      clearTimeout(reconnectTimer)
      reconnectTimer = setTimeout(connect, RECONNECT_MS)
    }
  }
}, WATCH_MS)

document.addEventListener('visibilitychange', () => {
  if (!document.hidden) void load()
})

hydrateIcons()
setTheme(theme)
void load()
connect()
