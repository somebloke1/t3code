import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  analyzeAllWaves,
  analyzeFrontier,
  validateWorkGraph,
} from './validate-work-graph.mjs';

const __dirname = dirname(fileURLToPath(import.meta.url));
const DOCS_DIR = resolve(__dirname, '..', 'docs');

function loadLive() {
  return {
    jsonData: JSON.parse(readFileSync(resolve(DOCS_DIR, 'WORK_GRAPH.json'), 'utf8')),
    mdText: readFileSync(resolve(DOCS_DIR, 'WORK_GRAPH.md'), 'utf8'),
    htmlText: readFileSync(resolve(DOCS_DIR, 'WORK_GRAPH.html'), 'utf8'),
  };
}

test('live WORK_GRAPH.{json,md,html} passes full validation and lockstep checks', () => {
  const res = validateWorkGraph(loadLive());
  assert.equal(res.ok, true, res.errors.join('\n'));
  assert.equal(res.summary.nodeCount, 21);
  assert.equal(res.summary.schemeCount, 6);
  assert.equal(res.summary.hardEdges, 30);
  assert.equal(res.summary.softEdges, 8);
  assert.equal(res.summary.topologicalCount, 21);
});

test('rejects cycles across dependsOn U softDependsOn', () => {
  const data = structuredClone(loadLive().jsonData);
  const a = data.nodes.find(n => n.id === 'WU-ORCH-01');
  const b = data.nodes.find(n => n.id === 'WU-ORCH-02');
  a.softDependsOn.push(b.id);
  const res = validateWorkGraph({ jsonData: data, mdText: null, htmlText: null });
  assert.equal(res.ok, false);
  assert.match(res.errors.join('\n'), /Cycle detected/);
});

test('rejects dangling dependency references and scheme mismatches', () => {
  const data = structuredClone(loadLive().jsonData);
  data.nodes[0].dependsOn.push('WU-DOES-NOT-EXIST');
  data.strategicPlans[0].units = data.strategicPlans[0].units.filter(id => id !== 'WU-H0');
  const res = validateWorkGraph({ jsonData: data, mdText: null, htmlText: null });
  assert.equal(res.ok, false);
  const msg = res.errors.join('\n');
  assert.match(msg, /Dangling hard dependency/);
  assert.match(msg, /Orphan unit not assigned/);
});

test('detects drift in WORK_GRAPH.md and WORK_GRAPH.html', () => {
  const live = loadLive();
  const driftedMd = live.mdText.replace('LiteLLM & MCP', 'Drifted Title');
  const driftedHtml = live.htmlText.replace(
    /data-status="done"><strong>done \(\d+\)<\/strong>/,
    'data-status="done"><strong>done (99)</strong>',
  );
  const res = validateWorkGraph({ jsonData: live.jsonData, mdText: driftedMd, htmlText: driftedHtml });
  assert.equal(res.ok, false);
  const msg = res.errors.join('\n');
  assert.match(msg, /WORK_GRAPH\.md: title drift on WU-PROV-03/);
  assert.match(msg, /WORK_GRAPH\.html: legend count drift for done/);
});

test('parallel-ready classifies pre-graduation soft-coupling and live frontier by strict relative independence', () => {
  const { jsonData } = loadLive();

  // Regression check on a cloned pre-graduation graph: WU-GOV-03 soft-coupled to WU-GOV-04 & WU-PERS-00.
  const preGrad = structuredClone(jsonData);
  preGrad.nodes.find(n => n.id === 'WU-GOV-03').status = 'in-progress';
  preGrad.nodes.find(n => n.id === 'WU-GOV-04').status = 'decision-gated';
  preGrad.nodes.find(n => n.id === 'WU-PERS-00').status = 'decision-gated';
  preGrad.nodes.find(n => n.id === 'WU-ORCH-01').status = 'ready';
  preGrad.nodes.find(n => n.id === 'WU-ORCH-02').status = 'future';
  preGrad.nodes.find(n => n.id === 'WU-ORCH-03').status = 'future';
  preGrad.nodes.find(n => n.id === 'WU-ORCH-04').status = 'future';
  preGrad.nodes.find(n => n.id === 'WU-PERS-01').status = 'future';
  preGrad.nodes.find(n => n.id === 'WU-PERS-02').status = 'future';
  preGrad.nodes.find(n => n.id === 'WU-PROV-01').status = 'future';
  preGrad.nodes.find(n => n.id === 'WU-PROV-02').status = 'future';
  preGrad.nodes.find(n => n.id === 'WU-PROV-03').status = 'future';
  preGrad.nodes.find(n => n.id === 'WU-QUAL-01').status = 'future';
  preGrad.nodes.find(n => n.id === 'WU-QUAL-02').status = 'future';
  const preWaves = analyzeAllWaves(preGrad);
  assert.deepEqual(preWaves.current.executable, ['WU-GOV-03']);
  assert.deepEqual(preWaves.current.decisionGated.sort(), ['WU-GOV-04', 'WU-PERS-00']);
  const gov03Pairs = preWaves.current.coupledSerializePairs.filter(p => p.pair.includes('WU-GOV-03'));
  assert.equal(gov03Pairs.length, 2);

  // Live post-release frontier: Schemes 1-6 complete (18 done, 3 superseded) -> 0 remaining units.
  const liveFrontier = analyzeFrontier(jsonData, []);
  assert.deepEqual(liveFrontier.decisionGated, []);
  assert.deepEqual(liveFrontier.executable, []);
  assert.deepEqual(liveFrontier.maximalHighConfidenceParallelSets, []);
});
