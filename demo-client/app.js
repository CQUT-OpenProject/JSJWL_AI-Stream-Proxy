const $ = (id) => document.getElementById(id);

let eventSource = null;
let currentTask = "chat";
let activeRunDone = false;
let seenEvents = emptySeenEvents();
const ACTIVE_RUN_KEY = "ai-stream-proxy.activeRun";
const DEFAULT_PROMPT = "解释 AI 图片生成流式响应中的断线恢复和最终一致性";
const COMPLEX_NETWORK = {
  delay_ms: 80,
  jitter_ms: 40,
  buffer_ms: 300,
  buffer_bytes: 2048,
  bandwidth_bytes_per_sec: 262144,
  disconnect_after_seq: 8,
  idle_timeout_ms: null,
  duplicate_rate: 0.08,
  split_packet: true,
  merge_window_ms: 40,
  heartbeat_interval_ms: 1000,
  seed: 20260522,
};

const metricKeys = [
  "ttft_ms",
  "total_time_ms",
  "event_count",
  "duplicate_count",
  "lost_count",
  "reconnect_count",
  "resume_success",
  "final_match",
];

const metricLabels = {
  ttft_ms: "首字延迟 ttft_ms",
  total_time_ms: "总耗时 total_time_ms",
  event_count: "事件数 event_count",
  duplicate_count: "重复数 duplicate_count",
  lost_count: "丢失数 lost_count",
  reconnect_count: "重连次数 reconnect_count",
  resume_success: "续传成功 resume_success",
  final_match: "内容一致 final_match",
};

function emptySeenEvents() {
  return {
    left: { chunks: new Set(), imagePartials: new Set(), imageCompleted: false, done: false },
    right: { chunks: new Set(), imagePartials: new Set(), imageCompleted: false, done: false },
  };
}

function nullableNumber(id) {
  const value = $(id).value.trim();
  return value === "" ? null : Number(value);
}

function numberValue(id) {
  return Number($(id).value || 0);
}

function payload() {
  return {
    left_mode: $("leftMode").value,
    right_mode: $("rightMode").value,
    task: currentTask,
    prompt: DEFAULT_PROMPT,
    impairment: {
      delay_ms: numberValue("delay_ms"),
      jitter_ms: numberValue("jitter_ms"),
      buffer_ms: numberValue("buffer_ms"),
      buffer_bytes: numberValue("buffer_bytes"),
      bandwidth_bytes_per_sec: nullableNumber("bandwidth_bytes_per_sec"),
      disconnect_after_seq: nullableNumber("disconnect_after_seq"),
      idle_timeout_ms: nullableNumber("idle_timeout_ms"),
      duplicate_rate: Number($("duplicate_rate").value || 0),
      split_packet: $("split_packet").checked,
      merge_window_ms: numberValue("merge_window_ms"),
      heartbeat_interval_ms: numberValue("heartbeat_interval_ms"),
      seed: nullableNumber("seed"),
    },
  };
}

function setNullableNumber(id, value) {
  $(id).value = value === null || value === undefined ? "" : String(value);
}

function applyNetworkDefaults() {
  applyImpairment(COMPLEX_NETWORK);
}

function applyImpairment(impairment) {
  $("delay_ms").value = impairment.delay_ms;
  $("jitter_ms").value = impairment.jitter_ms;
  $("buffer_ms").value = impairment.buffer_ms;
  $("buffer_bytes").value = impairment.buffer_bytes;
  setNullableNumber("bandwidth_bytes_per_sec", impairment.bandwidth_bytes_per_sec);
  setNullableNumber("disconnect_after_seq", impairment.disconnect_after_seq);
  setNullableNumber("idle_timeout_ms", impairment.idle_timeout_ms);
  $("duplicate_rate").value = impairment.duplicate_rate;
  $("split_packet").checked = impairment.split_packet;
  $("merge_window_ms").value = impairment.merge_window_ms;
  $("heartbeat_interval_ms").value = impairment.heartbeat_interval_ms;
  setNullableNumber("seed", impairment.seed);
}

function setRunning(running) {
  $("startBtn").disabled = running;
  $("stopBtn").disabled = !running;
}

function saveActiveRun(runId, body) {
  localStorage.setItem(ACTIVE_RUN_KEY, JSON.stringify({ run_id: runId, body }));
}

function clearActiveRun() {
  localStorage.removeItem(ACTIVE_RUN_KEY);
}

function readActiveRun() {
  try {
    return JSON.parse(localStorage.getItem(ACTIVE_RUN_KEY) || "null");
  } catch {
    clearActiveRun();
    return null;
  }
}

function resetPanel(side, mode) {
  $(`${side}Title`).textContent = mode;
  $(`${side}Status`).textContent = "waiting";
  $(`${side}Output`).textContent = "";
  $(`${side}ImagePreview`).removeAttribute("src");
  $(`${side}ImageInfo`).textContent = "等待图片事件";
  updateOutputMode(side);
  renderMetrics(side, {});
}

function resetRunView(body) {
  activeRunDone = false;
  seenEvents = emptySeenEvents();
  $("leftMode").value = body.left_mode;
  $("rightMode").value = body.right_mode;
  if (body.impairment) {
    applyImpairment(body.impairment);
  }
  setTask(body.task || "chat");
  resetPanel("left", body.left_mode);
  resetPanel("right", body.right_mode);
  $("rightStatus").textContent = "queued";
}

function renderMetrics(side, metrics) {
  const target = $(`${side}Metrics`);
  target.innerHTML = "";
  for (const key of metricKeys) {
    const item = document.createElement("div");
    item.className = "metric";
    const label = document.createElement("b");
    label.textContent = metricLabels[key] || key;
    const value = document.createElement("span");
    value.textContent = metrics[key] ?? "-";
    item.append(label, value);
    target.append(item);
  }
}

function appendChunk(side, text) {
  const output = $(`${side}Output`);
  output.textContent += text;
  output.scrollTop = output.scrollHeight;
}

function setTask(task) {
  currentTask = task;
  $("chatTaskBtn").classList.toggle("active", task === "chat");
  $("imageTaskBtn").classList.toggle("active", task === "image");
  if (task === "image" && nullableNumber("bandwidth_bytes_per_sec") < COMPLEX_NETWORK.bandwidth_bytes_per_sec) {
    setNullableNumber("bandwidth_bytes_per_sec", COMPLEX_NETWORK.bandwidth_bytes_per_sec);
  }
  updateOutputMode("left");
  updateOutputMode("right");
}

function updateOutputMode(side) {
  const text = $(`${side}Output`);
  const image = $(`${side}ImageOutput`);
  text.classList.toggle("hidden", currentTask !== "chat");
  image.classList.toggle("hidden", currentTask !== "image");
}

function renderImage(side, event, complete) {
  const label = complete
    ? `final seq=${event.seq} sha256=${event.sha256}`
    : `received image chunk #${event.partial_image_index} seq=${event.seq}`;
  if (complete) {
    const image = $(`${side}ImagePreview`);
    image.src = `data:${event.mime_type};base64,${event.b64_json}`;
  }
  $(`${side}ImageInfo`).textContent = `${label} · ${event.elapsed_ms}ms`;
}

async function startRun() {
  if (eventSource) {
    eventSource.close();
  }
  const body = payload();
  resetRunView(body);
  setRunning(true);

  const response = await fetch("/api/run", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!response.ok) {
    setRunning(false);
    alert(await response.text());
    return;
  }
  const { run_id } = await response.json();
  saveActiveRun(run_id, body);
  connectEvents(run_id);
}

function connectEvents(runId) {
  if (eventSource) {
    eventSource.close();
  }
  eventSource = new EventSource(`/api/runs/${runId}/events`);
  eventSource.onmessage = (event) => handleEvent(JSON.parse(event.data));
  eventSource.onerror = () => {
    setRunning(false);
    eventSource?.close();
  };
}

function handleEvent(event) {
  if (event.type === "run_done") {
    activeRunDone = true;
    setRunning(false);
    eventSource?.close();
    clearActiveRun();
    return;
  }
  const side = event.side;
  if (!side) return;

  if (event.type === "chunk") {
    if (seenEvents[side].chunks.has(event.seq)) return;
    seenEvents[side].chunks.add(event.seq);
    $(`${side}Status`).textContent = `${event.elapsed_ms}ms seq=${event.seq}`;
    appendChunk(side, event.data);
  } else if (event.type === "reconnect") {
    $(`${side}Status`).textContent = `reconnect ${event.reconnect_count}`;
  } else if (event.type === "error") {
    $(`${side}Status`).textContent = "error";
    appendChunk(side, `\n[error] ${event.message}\n`);
  } else if (event.type === "done") {
    if (seenEvents[side].done) return;
    seenEvents[side].done = true;
    $(`${side}Status`).textContent = "done";
    renderMetrics(side, event.metrics);
  } else if (event.type === "image_partial") {
    if (seenEvents[side].imagePartials.has(event.seq)) return;
    seenEvents[side].imagePartials.add(event.seq);
    $(`${side}Status`).textContent = `${event.elapsed_ms}ms partial=${event.partial_image_index}`;
    renderImage(side, event, false);
  } else if (event.type === "image_completed") {
    if (seenEvents[side].imageCompleted) return;
    seenEvents[side].imageCompleted = true;
    $(`${side}Status`).textContent = `${event.elapsed_ms}ms final image`;
    renderImage(side, event, true);
  }
}

async function stopRun() {
  eventSource?.close();
  eventSource = null;
  clearActiveRun();
  setRunning(false);
}

function restoreActiveRun() {
  const active = readActiveRun();
  if (!active?.run_id || !active?.body) return false;
  resetRunView(active.body);
  setRunning(true);
  connectEvents(active.run_id);
  return true;
}

$("startBtn").addEventListener("click", startRun);
$("stopBtn").addEventListener("click", stopRun);
$("settingsBtn").addEventListener("click", () => $("settingsDialog").showModal());
$("closeSettingsBtn").addEventListener("click", () => $("settingsDialog").close());
$("applySettingsBtn").addEventListener("click", () => $("settingsDialog").close());
$("resetNetworkBtn").addEventListener("click", applyNetworkDefaults);
$("chatTaskBtn").addEventListener("click", () => setTask("chat"));
$("imageTaskBtn").addEventListener("click", () => setTask("image"));
applyNetworkDefaults();
setTask("chat");
renderMetrics("left", {});
renderMetrics("right", {});
restoreActiveRun();
