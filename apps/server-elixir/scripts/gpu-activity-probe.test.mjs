import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import {
  advanceIdleState,
  evaluateSample,
  parseComputeAppsCsv,
  parseGpuCsv,
  readState,
  runOnce,
  runWatch,
} from './gpu-activity-probe.mjs';

const DUAL_3090_BUSY_CSV = [
  '0, GPU-00000000-0000-0000-0000-000000000001, NVIDIA GeForce RTX 3090, 0, 0, 17768, 24576',
  '1, GPU-00000000-0000-0000-0000-000000000002, NVIDIA GeForce RTX 3090, 100, 42, 15891, 24576',
].join('\n');

const DUAL_3090_IDLE_CSV = [
  '0, GPU-00000000-0000-0000-0000-000000000001, NVIDIA GeForce RTX 3090, 2, 0, 320, 24576',
  '1, GPU-00000000-0000-0000-0000-000000000002, NVIDIA GeForce RTX 3090, 0, 0, 180, 24576',
].join('\n');

const DUAL_3090_APPS_CSV = [
  'GPU-00000000-0000-0000-0000-000000000001, 1318524, /opt/desktop/helper, 9',
  'GPU-00000000-0000-0000-0000-000000000001, 3772913, /srv/ml-worker/.venv/bin/python, 16384',
  'GPU-00000000-0000-0000-0000-000000000002, 3772913, /srv/ml-worker/.venv/bin/python, 14754',
].join('\n');

function makeRunner({ gpuCsv = DUAL_3090_IDLE_CSV, appsCsv = '', gpuOk = true, activeUnits = {} } = {}) {
  return (cmd, args) => {
    if (cmd === 'nvidia-smi' && args[0].startsWith('--query-gpu=')) {
      if (!gpuOk) return { ok: false, status: 9, stdout: '', stderr: 'driver unavailable' };
      return { ok: true, status: 0, stdout: gpuCsv, stderr: '' };
    }
    if (cmd === 'nvidia-smi' && args[0].startsWith('--query-compute-apps=')) {
      return { ok: true, status: 0, stdout: appsCsv, stderr: '' };
    }
    if (cmd === 'systemctl') {
      const unit = args[args.length - 1];
      const state = activeUnits[unit] || 'inactive';
      return { ok: state === 'active', status: state === 'active' ? 0 : 3, stdout: state + '\n', stderr: '' };
    }
    return { ok: false, status: 127, stdout: '', stderr: `unexpected ${cmd}` };
  };
}

test('parses dual-3090 CSV output, compute apps, empty apps, and [N/A] fields', () => {
  const gpus = parseGpuCsv(DUAL_3090_BUSY_CSV);
  assert.equal(gpus.length, 2);
  assert.equal(gpus[0].utilizationGpuPct, 0);
  assert.equal(gpus[1].utilizationGpuPct, 100);
  assert.equal(gpus[1].memoryUsedMiB, 15891);

  const apps = parseComputeAppsCsv(DUAL_3090_APPS_CSV);
  assert.equal(apps.length, 3);
  assert.equal(apps[0].usedMemoryMiB, 9);
  assert.equal(apps[1].pid, 3772913);

  assert.deepEqual(parseComputeAppsCsv(''), []);

  const naGpu = parseGpuCsv('0, GPU-x, Test GPU, [N/A], [Not Supported], 100, 24576');
  assert.equal(naGpu[0].utilizationGpuPct, null);
  const evalNa = evaluateSample({ gpus: naGpu, computeApps: [], probeError: null });
  assert.equal(evalNa.isLowUtilization, false);
  assert.match(evalNa.reasons[0], /unavailable/i);
});

test('three consecutive 30-minute low-utilization periods trigger GPU_IDLE_READY', () => {
  const baseMs = Date.parse('2026-12-25T18:00:00Z');
  const sampleAt = minOffset => ({
    sampledAtMs: baseMs + minOffset * 60_000,
    sampledAt: new Date(baseMs + minOffset * 60_000).toISOString(),
    gpus: parseGpuCsv(DUAL_3090_IDLE_CSV),
    computeApps: [],
    activeModelServices: [],
    probeError: null,
  });

  const r1 = advanceIdleState(null, sampleAt(0));
  assert.equal(r1.consecutiveLowPeriods, 1);
  assert.equal(r1.counted, true);
  assert.equal(r1.readyToReserve, false);
  assert.equal(r1.event, 'GPU_SAMPLE');

  const r2 = advanceIdleState(r1.state, sampleAt(30));
  assert.equal(r2.consecutiveLowPeriods, 2);
  assert.equal(r2.counted, true);
  assert.equal(r2.readyToReserve, false);

  const r3 = advanceIdleState(r2.state, sampleAt(60));
  assert.equal(r3.consecutiveLowPeriods, 3);
  assert.equal(r3.counted, true);
  assert.equal(r3.readyToReserve, true);
  assert.equal(r3.event, 'GPU_IDLE_READY');
});

test('busy sample resets streak immediately; premature low sample does not double-count', () => {
  const baseMs = Date.parse('2026-12-25T18:00:00Z');
  const mk = (minOffset, gpuCsv) => ({
    sampledAtMs: baseMs + minOffset * 60_000,
    sampledAt: new Date(baseMs + minOffset * 60_000).toISOString(),
    gpus: parseGpuCsv(gpuCsv),
    computeApps: [],
    activeModelServices: [],
    probeError: null,
  });

  const r1 = advanceIdleState(null, mk(0, DUAL_3090_IDLE_CSV));
  assert.equal(r1.consecutiveLowPeriods, 1);

  const tooSoon = advanceIdleState(r1.state, mk(10, DUAL_3090_IDLE_CSV));
  assert.equal(tooSoon.counted, false);
  assert.equal(tooSoon.statusReason, 'interval_not_elapsed');
  assert.equal(tooSoon.consecutiveLowPeriods, 1);

  const busyEarly = advanceIdleState(tooSoon.state, mk(12, DUAL_3090_BUSY_CSV));
  assert.equal(busyEarly.counted, false);
  assert.equal(busyEarly.statusReason, 'busy_reset');
  assert.equal(busyEarly.consecutiveLowPeriods, 0);
  assert.equal(busyEarly.state.lastCountedAtMs, null);
});

test('maxComputeMiB gate rejects heavy compute apps even when utilization is low', () => {
  const sample = {
    sampledAtMs: Date.parse('2026-12-25T18:00:00Z'),
    sampledAt: '2026-12-25T18:00:00.000Z',
    gpus: parseGpuCsv(DUAL_3090_IDLE_CSV),
    computeApps: parseComputeAppsCsv(DUAL_3090_APPS_CSV),
    activeModelServices: [],
    probeError: null,
  };
  const utilOnly = evaluateSample(sample, { utilThreshold: 10, maxComputeMiB: null });
  assert.equal(utilOnly.isLowUtilization, true);
  assert.equal(utilOnly.maxComputeAppMiB, 16384);

  const gated = evaluateSample(sample, { utilThreshold: 10, maxComputeMiB: 100 });
  assert.equal(gated.isLowUtilization, false);
  assert.equal(gated.reasons.length, 2);
});

test('nvidia-smi failure fails closed and resets streak', () => {
  const dir = mkdtempSync(join(tmpdir(), 'gpu-probe-test-'));
  try {
    const statePath = join(dir, 'state.json');
    let clock = Date.parse('2026-12-25T18:00:00Z');
    const r1 = runOnce({
      statePath,
      now: () => clock,
      runCommand: makeRunner({ gpuCsv: DUAL_3090_IDLE_CSV }),
      checkModelServices: false,
    });
    assert.equal(r1.consecutiveLowPeriods, 1);

    clock += 30 * 60_000;
    const rFail = runOnce({
      statePath,
      now: () => clock,
      runCommand: makeRunner({ gpuOk: false }),
      checkModelServices: false,
    });
    assert.equal(rFail.evaluation.isLowUtilization, false);
    assert.equal(rFail.statusReason, 'probe_error_reset');
    assert.equal(rFail.consecutiveLowPeriods, 0);
    assert.match(rFail.sample.probeError, /driver unavailable/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('runWatch notifies on third consecutive low period and handles busy reset and abort', async () => {
  let clock = Date.parse('2026-12-25T18:00:00Z');
  const seq = [DUAL_3090_IDLE_CSV, DUAL_3090_BUSY_CSV, DUAL_3090_IDLE_CSV, DUAL_3090_IDLE_CSV, DUAL_3090_IDLE_CSV];
  let idx = 0;
  const reports = [];
  const res = await runWatch({
    intervalMinutes: 30,
    requiredConsecutive: 3,
    checkModelServices: false,
    now: () => clock,
    sleep: async ms => {
      clock += ms;
      return true;
    },
    runCommand: (cmd, args) => {
      const csv = seq[Math.min(idx, seq.length - 1)];
      if (cmd === 'nvidia-smi' && args[0].startsWith('--query-gpu=')) idx += 1;
      return makeRunner({ gpuCsv: csv })(cmd, args);
    },
    onReport: r => reports.push(r),
  });
  assert.equal(res.event, 'GPU_IDLE_READY');
  assert.equal(res.readyToReserve, true);
  assert.equal(reports.length, 5);
  assert.deepEqual(
    reports.map(r => r.consecutiveLowPeriods),
    [1, 0, 1, 2, 3],
  );

  const ac = new AbortController();
  const abortedRes = await runWatch({
    intervalMinutes: 30,
    requiredConsecutive: 3,
    checkModelServices: false,
    signal: ac.signal,
    runCommand: makeRunner({ gpuCsv: DUAL_3090_IDLE_CSV }),
    sleep: async () => {
      ac.abort();
      return false;
    },
  });
  assert.equal(abortedRes.event, 'GPU_WATCH_ABORTED');
  assert.equal(abortedRes.aborted, true);
  assert.equal(abortedRes.readyToReserve, false);
});

test('atomic state round-trip, declared model services discovery, and zero writes without --state', () => {
  const dir = mkdtempSync(join(tmpdir(), 'gpu-probe-state-'));
  try {
    const cardsDir = join(dir, 'cards');
    const statePath = join(dir, 'nested', 'state.json');
    writeFileSync(
      join(dir, 'dummy.card.json'),
      JSON.stringify({ parentService: 'fourfold.service' }),
      'utf8',
    );
    const noWrite = runOnce({
      statePath: null,
      modelSetsDir: dir,
      runCommand: makeRunner({ gpuCsv: DUAL_3090_IDLE_CSV, activeUnits: { 'fourfold.service': 'active' } }),
    });
    assert.equal(noWrite.sample.activeModelServices.length, 1);
    assert.equal(noWrite.sample.activeModelServices[0].unit, 'fourfold.service');
    assert.equal(existsSync(statePath), false);

    const written = runOnce({
      statePath,
      modelSetsDir: cardsDir,
      checkModelServices: false,
      now: () => Date.parse('2026-12-25T18:00:00Z'),
      runCommand: makeRunner({ gpuCsv: DUAL_3090_IDLE_CSV }),
    });
    assert.equal(written.consecutiveLowPeriods, 1);
    const loaded = readState(statePath);
    assert.equal(loaded.consecutiveLowPeriods, 1);
    assert.equal(JSON.parse(readFileSync(statePath, 'utf8')).schema, 'elixir-gpu-activity-probe-state/1');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
