#!/usr/bin/env node
/**
 * Deterministic, read-only GPU activity and model-set probe.
 *
 * Enforces the project's GPU stewardship rule: check active GPU models and
 * workloads before loading different models; do not distort or mangle the
 * project when GPUs are unavailable. Wait 30 minutes between checks and
 * emit GPU_IDLE_READY only after 3 consecutive low-utilization periods.
 *
 * Uses Node >= 22 built-ins only. Performs zero GPU/service mutations and
 * writes zero files unless --state is explicitly supplied.
 */

import { execFileSync, spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, readdirSync, renameSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const DEFAULT_MODEL_SETS_DIR = join(process.env.HOME || '', '.local', 'model-sets');
const SERVICE_NAME_RE = /^[a-zA-Z0-9_.@-]+\.service$/;
const SERVICE_KEYS = new Set(['service', 'systemdService', 'systemd_service', 'parentService', 'parent_service', 'unit', 'units', 'services']);

function parseCsvLine(line) {
  const fields = [];
  let current = '';
  let inQuotes = false;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line[i];
    if (ch === '"') {
      if (inQuotes && line[i + 1] === '"') {
        current += '"';
        i += 1;
      } else {
        inQuotes = !inQuotes;
      }
    } else if (ch === ',' && !inQuotes) {
      fields.push(current.trim());
      current = '';
    } else {
      current += ch;
    }
  }
  fields.push(current.trim());
  return fields;
}

function parseNullableNumber(raw) {
  if (raw === undefined || raw === null) return null;
  const trimmed = String(raw).trim();
  if (!trimmed || /^\[(N\/A|Not Supported|Unknown)\]$/i.test(trimmed)) return null;
  const value = Number(trimmed.replace(/\s*(MiB|%|MB)$/i, ''));
  return Number.isFinite(value) ? value : null;
}

export function parseGpuCsv(stdout) {
  const lines = String(stdout ?? '')
    .split(/\r?\n/)
    .map(l => l.trim())
    .filter(Boolean);
  return lines.map(line => {
    const [indexRaw, uuid, name, utilGpuRaw, utilMemRaw, memUsedRaw, memTotalRaw] = parseCsvLine(line);
    return {
      index: parseNullableNumber(indexRaw),
      uuid: uuid || null,
      name: name || null,
      utilizationGpuPct: parseNullableNumber(utilGpuRaw),
      utilizationMemPct: parseNullableNumber(utilMemRaw),
      memoryUsedMiB: parseNullableNumber(memUsedRaw),
      memoryTotalMiB: parseNullableNumber(memTotalRaw),
    };
  });
}

export function parseComputeAppsCsv(stdout) {
  const lines = String(stdout ?? '')
    .split(/\r?\n/)
    .map(l => l.trim())
    .filter(Boolean);
  return lines
    .map(line => {
      const [gpuUuid, pidRaw, processName, usedMemRaw] = parseCsvLine(line);
      if (!gpuUuid && !pidRaw && !processName) return null;
      return {
        gpuUuid: gpuUuid || null,
        pid: parseNullableNumber(pidRaw),
        processName: processName || null,
        usedMemoryMiB: parseNullableNumber(usedMemRaw),
      };
    })
    .filter(Boolean);
}

function collectServiceNames(value, out) {
  if (!value || typeof value !== 'object') return;
  if (Array.isArray(value)) {
    for (const item of value) collectServiceNames(item, out);
    return;
  }
  for (const [key, val] of Object.entries(value)) {
    if (SERVICE_KEYS.has(key)) {
      if (typeof val === 'string' && SERVICE_NAME_RE.test(val.trim())) {
        out.add(val.trim());
      } else if (Array.isArray(val)) {
        for (const entry of val) {
          if (typeof entry === 'string' && SERVICE_NAME_RE.test(entry.trim())) {
            out.add(entry.trim());
          }
        }
      }
    }
    if (val && typeof val === 'object') {
      collectServiceNames(val, out);
    }
  }
}

function defaultRunCommand(command, args, timeoutMs = 10_000) {
  try {
    const stdout = execFileSync(command, args, {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
      timeout: timeoutMs,
    });
    return { ok: true, status: 0, stdout, stderr: '' };
  } catch (error) {
    return {
      ok: false,
      status: typeof error.status === 'number' ? error.status : null,
      stdout: typeof error.stdout === 'string' ? error.stdout : '',
      stderr: typeof error.stderr === 'string' ? error.stderr : error.message,
    };
  }
}

export function discoverDeclaredModelServices({
  modelSetsDir = DEFAULT_MODEL_SETS_DIR,
  runCommand = defaultRunCommand,
  checkSystemd = true,
} = {}) {
  if (!modelSetsDir || !existsSync(modelSetsDir)) return [];
  const units = new Set();
  let entries = [];
  try {
    entries = readdirSync(modelSetsDir).filter(name => name.endsWith('.card.json'));
  } catch {
    return [];
  }
  for (const entry of entries) {
    try {
      const parsed = JSON.parse(readFileSync(join(modelSetsDir, entry), 'utf8'));
      collectServiceNames(parsed, units);
    } catch {
      // Ignore unreadable/malformed card metadata; GPU telemetry remains authoritative.
    }
  }
  if (!checkSystemd || units.size === 0) return [];
  const active = [];
  for (const unit of [...units].sort()) {
    const sys = runCommand('systemctl', ['is-active', unit], 3_000);
    const state = (sys.stdout || '').trim();
    if (state === 'active' || state === 'activating' || state === 'reloading') {
      active.push({ unit, scope: 'system', state });
      continue;
    }
    const usr = runCommand('systemctl', ['--user', 'is-active', unit], 3_000);
    const userState = (usr.stdout || '').trim();
    if (userState === 'active' || userState === 'activating' || userState === 'reloading') {
      active.push({ unit, scope: 'user', state: userState });
    }
  }
  return active;
}

export function collectSample({
  runCommand = defaultRunCommand,
  now = () => Date.now(),
  modelSetsDir = DEFAULT_MODEL_SETS_DIR,
  checkModelServices = true,
} = {}) {
  const sampledAtMs = now();
  const sampledAt = new Date(sampledAtMs).toISOString();

  const gpuRes = runCommand('nvidia-smi', [
    '--query-gpu=index,uuid,name,utilization.gpu,utilization.memory,memory.used,memory.total',
    '--format=csv,noheader,nounits',
  ]);
  if (!gpuRes.ok) {
    return {
      sampledAt,
      sampledAtMs,
      gpus: [],
      computeApps: [],
      activeModelServices: [],
      probeError: `nvidia-smi gpu query failed (status=${gpuRes.status}): ${(gpuRes.stderr || 'unknown error').trim()}`,
    };
  }

  const gpus = parseGpuCsv(gpuRes.stdout);
  if (gpus.length === 0) {
    return {
      sampledAt,
      sampledAtMs,
      gpus: [],
      computeApps: [],
      activeModelServices: [],
      probeError: 'nvidia-smi returned zero GPUs',
    };
  }

  const appsRes = runCommand('nvidia-smi', [
    '--query-compute-apps=gpu_uuid,pid,process_name,used_memory',
    '--format=csv,noheader,nounits',
  ]);
  if (!appsRes.ok) {
    return {
      sampledAt,
      sampledAtMs,
      gpus,
      computeApps: [],
      activeModelServices: [],
      probeError: `nvidia-smi compute-apps query failed (status=${appsRes.status}): ${(appsRes.stderr || 'unknown error').trim()}`,
    };
  }

  const computeApps = parseComputeAppsCsv(appsRes.stdout);
  const activeModelServices = checkModelServices
    ? discoverDeclaredModelServices({ modelSetsDir, runCommand, checkSystemd: true })
    : [];

  return {
    sampledAt,
    sampledAtMs,
    gpus,
    computeApps,
    activeModelServices,
    probeError: null,
  };
}

export function evaluateSample(sample, { utilThreshold = 10, maxComputeMiB = null } = {}) {
  if (!sample || sample.probeError) {
    return {
      isLowUtilization: false,
      reasons: [sample?.probeError || 'missing sample'],
      maxGpuUtilPct: null,
      maxComputeAppMiB: null,
    };
  }
  if (!Array.isArray(sample.gpus) || sample.gpus.length === 0) {
    return {
      isLowUtilization: false,
      reasons: ['no GPUs observed'],
      maxGpuUtilPct: null,
      maxComputeAppMiB: null,
    };
  }

  const reasons = [];
  let maxGpuUtilPct = 0;
  for (const gpu of sample.gpus) {
    if (gpu.utilizationGpuPct === null || gpu.utilizationGpuPct === undefined) {
      reasons.push(`gpu ${gpu.index ?? gpu.uuid ?? '?'}: utilization unavailable (fail-closed)`);
      maxGpuUtilPct = null;
      continue;
    }
    if (maxGpuUtilPct !== null) {
      maxGpuUtilPct = Math.max(maxGpuUtilPct, gpu.utilizationGpuPct);
    }
    if (gpu.utilizationGpuPct > utilThreshold) {
      reasons.push(`gpu ${gpu.index ?? gpu.uuid ?? '?'}: utilization ${gpu.utilizationGpuPct}% > threshold ${utilThreshold}%`);
    }
  }

  const appMems = (sample.computeApps || [])
    .map(app => app.usedMemoryMiB)
    .filter(val => typeof val === 'number' && Number.isFinite(val));
  const maxComputeAppMiB = appMems.length > 0 ? Math.max(...appMems) : 0;

  if (maxComputeMiB !== null && maxComputeMiB !== undefined) {
    for (const app of sample.computeApps || []) {
      if (app.usedMemoryMiB === null || app.usedMemoryMiB > maxComputeMiB) {
        reasons.push(
          `compute app pid=${app.pid ?? '?'} (${app.processName ?? 'unknown'}): ${app.usedMemoryMiB ?? 'unknown'} MiB > limit ${maxComputeMiB} MiB`,
        );
      }
    }
  }

  return {
    isLowUtilization: reasons.length === 0,
    reasons,
    maxGpuUtilPct,
    maxComputeAppMiB,
  };
}

function emptyState() {
  return {
    schema: 'elixir-gpu-activity-probe-state/1',
    consecutiveLowPeriods: 0,
    lastCountedAtMs: null,
    lastObservedAtMs: null,
    lastObservedAt: null,
    lastEvaluation: null,
    lastSample: null,
    readyToReserve: false,
  };
}

export function advanceIdleState(
  prevState,
  sample,
  {
    utilThreshold = 10,
    maxComputeMiB = null,
    intervalMinutes = 30,
    requiredConsecutive = 3,
    minGapSeconds = null,
  } = {},
) {
  const base = prevState && typeof prevState === 'object' ? { ...emptyState(), ...prevState } : emptyState();
  const evaluation = evaluateSample(sample, { utilThreshold, maxComputeMiB });
  const nowMs = typeof sample.sampledAtMs === 'number' ? sample.sampledAtMs : Date.parse(sample.sampledAt);
  const effectiveMinGapMs =
    minGapSeconds !== null && minGapSeconds !== undefined
      ? Math.max(0, minGapSeconds * 1000)
      : Math.max(0, intervalMinutes * 60_000 - 5_000);

  let consecutiveLowPeriods = Number.isInteger(base.consecutiveLowPeriods) && base.consecutiveLowPeriods >= 0
    ? base.consecutiveLowPeriods
    : 0;
  let lastCountedAtMs = typeof base.lastCountedAtMs === 'number' ? base.lastCountedAtMs : null;
  let counted = false;
  let statusReason;

  if (!evaluation.isLowUtilization) {
    consecutiveLowPeriods = 0;
    lastCountedAtMs = null;
    statusReason = sample.probeError ? 'probe_error_reset' : 'busy_reset';
  } else if (lastCountedAtMs !== null && nowMs - lastCountedAtMs < effectiveMinGapMs) {
    counted = false;
    statusReason = 'interval_not_elapsed';
  } else {
    consecutiveLowPeriods += 1;
    lastCountedAtMs = nowMs;
    counted = true;
    statusReason = consecutiveLowPeriods >= requiredConsecutive ? 'idle_threshold_reached' : 'low_period_counted';
  }

  const readyToReserve = evaluation.isLowUtilization && consecutiveLowPeriods >= requiredConsecutive;
  const nextState = {
    schema: 'elixir-gpu-activity-probe-state/1',
    consecutiveLowPeriods,
    lastCountedAtMs,
    lastObservedAtMs: nowMs,
    lastObservedAt: sample.sampledAt,
    lastEvaluation: evaluation,
    lastSample: sample,
    readyToReserve,
  };

  return {
    event: readyToReserve ? 'GPU_IDLE_READY' : 'GPU_SAMPLE',
    counted,
    statusReason,
    utilThreshold,
    maxComputeMiB,
    intervalMinutes,
    requiredConsecutive,
    consecutiveLowPeriods,
    readyToReserve,
    evaluation,
    sample,
    state: nextState,
  };
}

export function readState(statePath) {
  if (!statePath || !existsSync(statePath)) return emptyState();
  const parsed = JSON.parse(readFileSync(statePath, 'utf8'));
  return { ...emptyState(), ...parsed };
}

export function writeStateAtomic(statePath, state) {
  const dir = dirname(statePath);
  mkdirSync(dir, { recursive: true });
  const tmpPath = `${statePath}.tmp.${process.pid}.${Date.now()}`;
  writeFileSync(tmpPath, JSON.stringify(state, null, 2) + '\n', 'utf8');
  renameSync(tmpPath, statePath);
}

export function runOnce({
  statePath = null,
  utilThreshold = 10,
  maxComputeMiB = null,
  intervalMinutes = 30,
  requiredConsecutive = 3,
  minGapSeconds = null,
  modelSetsDir = DEFAULT_MODEL_SETS_DIR,
  checkModelServices = true,
  runCommand = defaultRunCommand,
  now = () => Date.now(),
  notifyCmd = null,
} = {}) {
  const prevState = statePath ? readState(statePath) : emptyState();
  const sample = collectSample({ runCommand, now, modelSetsDir, checkModelServices });
  const report = advanceIdleState(prevState, sample, {
    utilThreshold,
    maxComputeMiB,
    intervalMinutes,
    requiredConsecutive,
    minGapSeconds,
  });
  if (statePath) {
    writeStateAtomic(statePath, report.state);
  }
  if (report.readyToReserve && notifyCmd) {
    spawnSync(notifyCmd, {
      shell: true,
      input: JSON.stringify(report) + '\n',
      encoding: 'utf8',
      timeout: 30_000,
      stdio: ['pipe', 'inherit', 'inherit'],
    });
  }
  return report;
}

function defaultSleep(ms, signal) {
  if (signal?.aborted) return Promise.resolve(false);
  return new Promise(resolvePromise => {
    const timer = setTimeout(() => {
      cleanup();
      resolvePromise(true);
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      cleanup();
      resolvePromise(false);
    };
    const cleanup = () => {
      if (signal) signal.removeEventListener('abort', onAbort);
    };
    if (signal) signal.addEventListener('abort', onAbort, { once: true });
  });
}

export async function runWatch({
  statePath = null,
  utilThreshold = 10,
  maxComputeMiB = null,
  intervalMinutes = 30,
  requiredConsecutive = 3,
  minGapSeconds = null,
  modelSetsDir = DEFAULT_MODEL_SETS_DIR,
  checkModelServices = true,
  runCommand = defaultRunCommand,
  now = () => Date.now(),
  sleep = defaultSleep,
  signal = null,
  onReport = () => {},
  notifyCmd = null,
} = {}) {
  let state = statePath ? readState(statePath) : emptyState();
  const waitMs = Math.max(0, intervalMinutes * 60_000);

  while (!signal?.aborted) {
    const sample = collectSample({ runCommand, now, modelSetsDir, checkModelServices });
    const report = advanceIdleState(state, sample, {
      utilThreshold,
      maxComputeMiB,
      intervalMinutes,
      requiredConsecutive,
      minGapSeconds,
    });
    state = report.state;
    if (statePath) {
      writeStateAtomic(statePath, state);
    }
    onReport(report);
    if (report.readyToReserve) {
      if (notifyCmd) {
        spawnSync(notifyCmd, {
          shell: true,
          input: JSON.stringify(report) + '\n',
          encoding: 'utf8',
          timeout: 30_000,
          stdio: ['pipe', 'inherit', 'inherit'],
        });
      }
      return { ...report, aborted: false };
    }
    const slept = await sleep(waitMs, signal);
    if (!slept) break;
  }

  return {
    event: 'GPU_WATCH_ABORTED',
    aborted: true,
    readyToReserve: false,
    consecutiveLowPeriods: state.consecutiveLowPeriods,
    state,
  };
}

export function formatReportText(report) {
  if (report.event === 'GPU_WATCH_ABORTED') {
    return `GPU_WATCH_ABORTED consecutiveLow=${report.consecutiveLowPeriods}`;
  }
  const gpuSummary = (report.sample?.gpus || [])
    .map(g => `gpu${g.index}:${g.utilizationGpuPct ?? 'NA'}%/${g.memoryUsedMiB ?? 'NA'}MiB`)
    .join(' ');
  const appsCount = (report.sample?.computeApps || []).length;
  const svcNames = (report.sample?.activeModelServices || []).map(s => `${s.unit}(${s.scope})`).join(',') || 'none';
  const reason = report.evaluation?.reasons?.length ? ` reasons=[${report.evaluation.reasons.join('; ')}]` : '';
  return `${report.event} low=${report.evaluation?.isLowUtilization} streak=${report.consecutiveLowPeriods}/${report.requiredConsecutive} counted=${report.counted} status=${report.statusReason} ${gpuSummary || 'gpus=none'} apps=${appsCount} services=${svcNames}${reason}`;
}

function parseArgs(argv) {
  const opts = {
    mode: 'once',
    utilThreshold: 10,
    maxComputeMiB: null,
    intervalMinutes: 30,
    requiredConsecutive: 3,
    minGapSeconds: null,
    statePath: null,
    modelSetsDir: DEFAULT_MODEL_SETS_DIR,
    checkModelServices: true,
    notifyCmd: null,
    format: 'json',
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      i += 1;
      return argv[i];
    };
    if (arg === '--once') opts.mode = 'once';
    else if (arg === '--watch') opts.mode = 'watch';
    else if (arg === '--json') opts.format = 'json';
    else if (arg === '--text') opts.format = 'text';
    else if (arg === '--no-model-services') opts.checkModelServices = false;
    else if (arg === '--util-threshold') opts.utilThreshold = Number(next());
    else if (arg === '--max-compute-mib') opts.maxComputeMiB = Number(next());
    else if (arg === '--interval-minutes') opts.intervalMinutes = Number(next());
    else if (arg === '--required-consecutive') opts.requiredConsecutive = Number(next());
    else if (arg === '--min-gap-seconds') opts.minGapSeconds = Number(next());
    else if (arg === '--state') opts.statePath = resolve(next());
    else if (arg === '--model-sets-dir') opts.modelSetsDir = resolve(next());
    else if (arg === '--notify-cmd') opts.notifyCmd = next();
    else if (arg === '--help' || arg === '-h') {
      opts.mode = 'help';
    } else {
      throw new Error(`Unknown option: ${arg}`);
    }
  }
  if (!Number.isFinite(opts.utilThreshold) || opts.utilThreshold < 0 || opts.utilThreshold > 100) {
    throw new Error('--util-threshold must be between 0 and 100');
  }
  if (opts.maxComputeMiB !== null && (!Number.isFinite(opts.maxComputeMiB) || opts.maxComputeMiB < 0)) {
    throw new Error('--max-compute-mib must be >= 0');
  }
  if (!Number.isFinite(opts.intervalMinutes) || opts.intervalMinutes < 0) {
    throw new Error('--interval-minutes must be >= 0');
  }
  if (!Number.isInteger(opts.requiredConsecutive) || opts.requiredConsecutive < 1) {
    throw new Error('--required-consecutive must be a positive integer');
  }
  if (opts.minGapSeconds !== null && (!Number.isFinite(opts.minGapSeconds) || opts.minGapSeconds < 0)) {
    throw new Error('--min-gap-seconds must be >= 0');
  }
  return opts;
}

function usage() {
  return [
    'Usage: node scripts/gpu-activity-probe.mjs [--once | --watch] [options]',
    '',
    'Options:',
    '  --once                      Take one read-only sample (default; no disk writes without --state)',
    '  --watch                     Sample every --interval-minutes and exit 0 with GPU_IDLE_READY once streak met',
    '  --util-threshold <pct>      Max GPU utilization % considered low (default: 10)',
    '  --max-compute-mib <mib>     Optional max compute-app VRAM MiB considered idle (default: none)',
    '  --interval-minutes <m>      Minutes between counted checks (default: 30)',
    '  --required-consecutive <n>  Consecutive low-utilization periods required (default: 3)',
    '  --min-gap-seconds <s>       Override minimum gap between counted --once samples',
    '  --state <path>              Optional state JSON file (atomic write)',
    '  --model-sets-dir <path>     Model-set cards directory (default: ~/.local/model-sets)',
    '  --no-model-services         Skip read-only systemctl checks for declared model-set services',
    '  --notify-cmd <cmd>          Optional command invoked on GPU_IDLE_READY with JSON on stdin',
    '  --json | --text             Output format (default: json)',
  ].join('\n');
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.mode === 'help') {
    process.stdout.write(usage() + '\n');
    return;
  }
  const emit = report => {
    const out = opts.format === 'text' ? formatReportText(report) : JSON.stringify(report, null, 2);
    process.stdout.write(out + '\n');
  };
  if (opts.mode === 'once') {
    emit(runOnce(opts));
    return;
  }
  const ac = new AbortController();
  const stop = () => ac.abort();
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  try {
    const finalReport = await runWatch({
      ...opts,
      signal: ac.signal,
      onReport: emit,
    });
    if (finalReport.aborted) {
      emit(finalReport);
      process.exitCode = 130;
    }
  } finally {
    process.removeListener('SIGINT', stop);
    process.removeListener('SIGTERM', stop);
  }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().catch(error => {
    process.stderr.write(`${error.message}\n`);
    process.exitCode = 1;
  });
}
