#!/usr/bin/env node
/**
 * Deterministic validator and parallel-independence analyzer for
 * docs/WORK_GRAPH.json, docs/WORK_GRAPH.md, and docs/WORK_GRAPH.html.
 *
 * Uses Node >= 22 built-ins only. Performs zero mutations.
 *
 * Enforces:
 *   1. Schema, unique IDs, 1:1 scheme membership, valid refs, zero cycles
 *      across dependsOn (hard) U softDependsOn (advisory).
 *   2. Lockstep ID, status, title, class, count, and typed-edge parity across
 *      WORK_GRAPH.json, WORK_GRAPH.md (flowchart LR), and WORK_GRAPH.html (flowchart TB).
 *   3. High-confidence relative independence rule for --parallel-ready:
 *      units may execute in parallel iff all hard dependsOn are met, there is
 *      zero direct or transitive path (dependsOn U softDependsOn) between them,
 *      and they belong to disjoint tracks. Same-track or softDependsOn-coupled
 *      pairs are classified as coupled-serialize-by-default.
 */

import { readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = dirname(fileURLToPath(import.meta.url));
const DEFAULT_DOCS_DIR = resolve(__dirname, '..', 'docs');
const TERMINAL_SATISFIED = new Set(['done', 'superseded']);
const STATUS_CLASS_MAP = {
  done: 'done',
  superseded: 'superseded',
  'in-progress': 'inprogress',
  ready: 'ready',
  'decision-gated': 'gated',
  future: 'future',
};

function mermaidNodeKey(id) {
  return id.replace(/[^A-Za-z0-9]/g, '');
}

function extractMermaidBlock(text, kind) {
  if (kind === 'md') {
    const match = text.match(/```mermaid\s*\r?\n([\s\S]*?)```/);
    return match ? match[1].trim() : null;
  }
  const match = text.match(/<script\s+id="mermaid-source"\s+type="text\/plain">\s*([\s\S]*?)\s*<\/script>/i);
  return match ? match[1].trim() : null;
}

export function parseMermaidGraph(source) {
  const lines = String(source ?? '')
    .split(/\r?\n/)
    .map(l => l.trim())
    .filter(Boolean);
  const direction = lines[0]?.match(/^flowchart\s+(LR|TB|TD|RL|BT)$/)?.[1] || null;
  const nodes = new Map();
  const edges = [];
  const classes = new Map();

  for (const line of lines.slice(1)) {
    const nodeMatch = line.match(/^([A-Za-z0-9_]+)\["([^"]+)"\]$/);
    if (nodeMatch) {
      const [, key, rawLabel] = nodeMatch;
      const parts = rawLabel.split('<br/>');
      nodes.set(key, {
        key,
        id: parts[0] || '',
        title: parts[1] || '',
        status: parts[2] || '',
      });
      continue;
    }
    const edgeMatch = line.match(/^([A-Za-z0-9_]+)\s+(-->|-\.->)\s+([A-Za-z0-9_]+)$/);
    if (edgeMatch) {
      edges.push({
        from: edgeMatch[1],
        to: edgeMatch[3],
        type: edgeMatch[2] === '-->' ? 'hard' : 'soft',
      });
      continue;
    }
    const classMatch = line.match(/^class\s+([A-Za-z0-9_,]+)\s+([A-Za-z0-9_-]+);$/);
    if (classMatch) {
      for (const k of classMatch[1].split(',')) {
        classes.set(k.trim(), classMatch[2]);
      }
    }
  }
  return { direction, nodes, edges, classes };
}

function edgeSetKey(edges) {
  return [...edges].map(e => `${e.from}:${e.type}->${e.to}`).sort();
}

export function validateWorkGraph({ jsonData, mdText, htmlText }) {
  const errors = [];
  if (!jsonData || typeof jsonData !== 'object') {
    return { ok: false, errors: ['WORK_GRAPH.json is not a JSON object'], summary: null };
  }
  if (jsonData.schema !== 'elixir-general-agentic-system-work-graph/1') {
    errors.push(`Unexpected schema: ${jsonData.schema}`);
  }
  const nodes = Array.isArray(jsonData.nodes) ? jsonData.nodes : [];
  const plans = Array.isArray(jsonData.strategicPlans) ? jsonData.strategicPlans : [];
  const nodeMap = new Map();

  for (const node of nodes) {
    if (!node?.id || typeof node.id !== 'string') {
      errors.push('Node missing string id');
      continue;
    }
    if (nodeMap.has(node.id)) {
      errors.push(`Duplicate node id: ${node.id}`);
      continue;
    }
    if (!(node.status in STATUS_CLASS_MAP)) {
      errors.push(`Unknown status "${node.status}" on ${node.id}`);
    }
    nodeMap.set(node.id, node);
  }

  const seenInPlans = new Set();
  for (const plan of plans) {
    for (const unitId of plan.units || []) {
      if (!nodeMap.has(unitId)) {
        errors.push(`Scheme ${plan.scheme} references unknown unit: ${unitId}`);
      }
      if (seenInPlans.has(unitId)) {
        errors.push(`Unit assigned to multiple schemes: ${unitId}`);
      }
      seenInPlans.add(unitId);
    }
  }
  for (const id of nodeMap.keys()) {
    if (!seenInPlans.has(id)) {
      errors.push(`Orphan unit not assigned to any scheme: ${id}`);
    }
  }

  const adj = new Map();
  const indeg = new Map();
  const jsonEdges = [];
  for (const id of nodeMap.keys()) {
    adj.set(id, []);
    indeg.set(id, 0);
  }
  let hardCount = 0;
  let softCount = 0;
  for (const node of nodes) {
    for (const dep of node.dependsOn || []) {
      if (!nodeMap.has(dep)) {
        errors.push(`Dangling hard dependency "${dep}" on ${node.id}`);
        continue;
      }
      adj.get(dep).push(node.id);
      indeg.set(node.id, indeg.get(node.id) + 1);
      jsonEdges.push({ from: mermaidNodeKey(dep), to: mermaidNodeKey(node.id), type: 'hard' });
      hardCount += 1;
    }
    for (const dep of node.softDependsOn || []) {
      if (!nodeMap.has(dep)) {
        errors.push(`Dangling advisory dependency "${dep}" on ${node.id}`);
        continue;
      }
      adj.get(dep).push(node.id);
      indeg.set(node.id, indeg.get(node.id) + 1);
      jsonEdges.push({ from: mermaidNodeKey(dep), to: mermaidNodeKey(node.id), type: 'soft' });
      softCount += 1;
    }
  }

  const queue = [];
  for (const [id, deg] of indeg.entries()) {
    if (deg === 0) queue.push(id);
  }
  const topo = [];
  while (queue.length > 0) {
    const cur = queue.shift();
    topo.push(cur);
    for (const nxt of adj.get(cur) || []) {
      indeg.set(nxt, indeg.get(nxt) - 1);
      if (indeg.get(nxt) === 0) queue.push(nxt);
    }
  }
  if (topo.length !== nodeMap.size) {
    errors.push(`Cycle detected across dependsOn U softDependsOn (sorted ${topo.length}/${nodeMap.size})`);
  }

  const statusCounts = {};
  for (const node of nodes) {
    statusCounts[node.status] = (statusCounts[node.status] || 0) + 1;
  }

  // Lockstep parity with WORK_GRAPH.md and WORK_GRAPH.html
  const jsonEdgeKeys = edgeSetKey(jsonEdges);
  for (const [label, text, kind, expectedDir] of [
    ['WORK_GRAPH.md', mdText, 'md', 'LR'],
    ['WORK_GRAPH.html', htmlText, 'html', 'TB'],
  ]) {
    if (text === null || text === undefined) continue;
    const mermaid = extractMermaidBlock(text, kind);
    if (!mermaid) {
      errors.push(`${label}: missing Mermaid diagram block`);
      continue;
    }
    const parsed = parseMermaidGraph(mermaid);
    if (parsed.direction !== expectedDir) {
      errors.push(`${label}: expected flowchart ${expectedDir}, got ${parsed.direction}`);
    }
    for (const [id, node] of nodeMap.entries()) {
      const key = mermaidNodeKey(id);
      const mNode = parsed.nodes.get(key);
      if (!mNode) {
        errors.push(`${label}: missing node ${id} (${key})`);
        continue;
      }
      if (mNode.id !== id) errors.push(`${label}: label id mismatch for ${key} (${mNode.id} !== ${id})`);
      if (mNode.title !== node.title) errors.push(`${label}: title drift on ${id} ("${mNode.title}" !== "${node.title}")`);
      if (mNode.status !== node.status) errors.push(`${label}: status drift on ${id} ("${mNode.status}" !== "${node.status}")`);
      const expectedClass = STATUS_CLASS_MAP[node.status];
      if (parsed.classes.get(key) !== expectedClass) {
        errors.push(`${label}: class drift on ${id} ("${parsed.classes.get(key)}" !== "${expectedClass}")`);
      }
    }
    for (const key of parsed.nodes.keys()) {
      const match = [...nodeMap.keys()].some(id => mermaidNodeKey(id) === key);
      if (!match) errors.push(`${label}: extra diagram node key ${key}`);
    }
    const diagEdgeKeys = edgeSetKey(parsed.edges);
    if (diagEdgeKeys.length !== jsonEdgeKeys.length || diagEdgeKeys.some((e, i) => e !== jsonEdgeKeys[i])) {
      errors.push(`${label}: Mermaid edge set does not match WORK_GRAPH.json`);
    }
    if (kind === 'md') {
      for (const id of nodeMap.keys()) {
        if (!text.includes(`| \`${id}\` |`)) {
          errors.push(`${label}: missing Work Unit Register row for ${id}`);
        }
      }
    }
    if (kind === 'html') {
      for (const [status, count] of Object.entries(statusCounts)) {
        const needle = `data-status="${status}"><strong>${status} (${count})</strong>`;
        if (!text.includes(needle)) {
          errors.push(`${label}: legend count drift for ${status} (expected ${count})`);
        }
      }
    }
  }

  return {
    ok: errors.length === 0,
    errors,
    summary: {
      schema: jsonData.schema,
      nodeCount: nodeMap.size,
      schemeCount: plans.length,
      hardEdges: hardCount,
      softEdges: softCount,
      totalEdges: hardCount + softCount,
      topologicalCount: topo.length,
      statusCounts,
    },
  };
}

function buildReachability(nodes) {
  const forward = new Map();
  for (const n of nodes) forward.set(n.id, new Set());
  for (const n of nodes) {
    for (const dep of [...(n.dependsOn || []), ...(n.softDependsOn || [])]) {
      if (forward.has(dep)) forward.get(dep).add(n.id);
    }
  }
  const reachable = new Map();
  for (const n of nodes) {
    const seen = new Set();
    const stack = [...forward.get(n.id)];
    while (stack.length > 0) {
      const cur = stack.pop();
      if (seen.has(cur)) continue;
      seen.add(cur);
      for (const nxt of forward.get(cur) || []) {
        if (!seen.has(nxt)) stack.push(nxt);
      }
    }
    reachable.set(n.id, seen);
  }
  return reachable;
}

export function classifyPair(a, b, reachable) {
  const reasons = [];
  if (a.track === b.track) reasons.push(`same-track:${a.track}`);
  if ((a.softDependsOn || []).includes(b.id)) reasons.push(`direct-soft:${b.id}->${a.id}`);
  if ((b.softDependsOn || []).includes(a.id)) reasons.push(`direct-soft:${a.id}->${b.id}`);
  if ((a.dependsOn || []).includes(b.id)) reasons.push(`direct-hard:${b.id}->${a.id}`);
  if ((b.dependsOn || []).includes(a.id)) reasons.push(`direct-hard:${a.id}->${b.id}`);
  if (!reasons.some(r => r.startsWith('direct-')) && reachable.get(a.id)?.has(b.id)) {
    reasons.push(`transitive-path:${a.id}~>${b.id}`);
  }
  if (!reasons.some(r => r.startsWith('direct-')) && reachable.get(b.id)?.has(a.id)) {
    reasons.push(`transitive-path:${b.id}~>${a.id}`);
  }
  return {
    pair: [a.id, b.id],
    classification: reasons.length === 0 ? 'high-confidence-parallel' : 'coupled-serialize-by-default',
    reasons,
  };
}

function maximalIndependentCliques(items, pairMap) {
  const adj = new Map();
  for (const item of items) adj.set(item.id, new Set());
  for (const entry of pairMap) {
    if (entry.classification === 'high-confidence-parallel') {
      const [u, v] = entry.pair;
      adj.get(u).add(v);
      adj.get(v).add(u);
    }
  }
  const cliques = [];
  const bronKerbosch = (r, p, x) => {
    if (p.size === 0 && x.size === 0) {
      if (r.size > 0) cliques.push([...r].sort());
      return;
    }
    const pArr = [...p];
    for (const v of pArr) {
      const nbrs = adj.get(v);
      bronKerbosch(
        new Set([...r, v]),
        new Set([...p].filter(u => nbrs.has(u))),
        new Set([...x].filter(u => nbrs.has(u))),
      );
      p.delete(v);
      x.add(v);
    }
  };
  bronKerbosch(new Set(), new Set(items.map(i => i.id)), new Set());
  return cliques.sort((a, b) => b.length - a.length || a.join(',').localeCompare(b.join(',')));
}

export function analyzeFrontier(jsonData, assumedDone = []) {
  const nodes = jsonData.nodes || [];
  const nodeMap = new Map(nodes.map(n => [n.id, n]));
  const satisfied = new Set(assumedDone);
  for (const n of nodes) {
    if (TERMINAL_SATISFIED.has(n.status)) satisfied.add(n.id);
  }
  const unblocked = nodes.filter(
    n => !satisfied.has(n.id) && (n.dependsOn || []).every(dep => satisfied.has(dep)),
  );
  const reachable = buildReachability(nodes);
  const pairs = [];
  for (let i = 0; i < unblocked.length; i += 1) {
    for (let j = i + 1; j < unblocked.length; j += 1) {
      pairs.push(classifyPair(unblocked[i], unblocked[j], reachable));
    }
  }
  const executable = unblocked.filter(n => n.status !== 'decision-gated').map(n => n.id);
  const decisionGated = unblocked.filter(n => n.status === 'decision-gated').map(n => n.id);
  const parallelSets = maximalIndependentCliques(unblocked, pairs);
  const coupledPairs = pairs.filter(p => p.classification === 'coupled-serialize-by-default');
  const independentPairs = pairs.filter(p => p.classification === 'high-confidence-parallel');
  return {
    assumedDone: [...assumedDone].filter(id => nodeMap.has(id)),
    unblocked: unblocked.map(n => ({ id: n.id, title: n.title, track: n.track, owner: n.owner, status: n.status, gates: n.gates })),
    executable,
    decisionGated,
    highConfidenceParallelPairs: independentPairs,
    coupledSerializePairs: coupledPairs,
    maximalHighConfidenceParallelSets: parallelSets,
  };
}

export function analyzeAllWaves(jsonData) {
  return {
    current: analyzeFrontier(jsonData, []),
    afterGov04: analyzeFrontier(jsonData, ['WU-GOV-04']),
    afterGov04AndPers00: analyzeFrontier(jsonData, ['WU-GOV-04', 'WU-PERS-00']),
  };
}

function formatWave(label, wave) {
  const lines = [`=== ${label} ===`];
  lines.push(`Unblocked (${wave.unblocked.length}): ${wave.unblocked.map(u => `${u.id}[${u.status}]`).join(', ') || 'none'}`);
  lines.push(`  Executable: ${wave.executable.join(', ') || 'none'}`);
  lines.push(`  Decision-gated: ${wave.decisionGated.join(', ') || 'none'}`);
  lines.push(`  Maximal high-confidence parallel sets (${wave.maximalHighConfidenceParallelSets.length}):`);
  for (const set of wave.maximalHighConfidenceParallelSets.slice(0, 6)) {
    lines.push(`    - { ${set.join(', ')} }`);
  }
  if (wave.coupledSerializePairs.length > 0) {
    lines.push(`  Coupled (serialize by default, ${wave.coupledSerializePairs.length} pairs):`);
    for (const c of wave.coupledSerializePairs) {
      lines.push(`    - ${c.pair[0]} <-> ${c.pair[1]} (${c.reasons.join(', ')})`);
    }
  }
  return lines.join('\n');
}

function parseArgs(argv) {
  const opts = { docsDir: DEFAULT_DOCS_DIR, parallelReady: false, json: false };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--parallel-ready') opts.parallelReady = true;
    else if (arg === '--json') opts.json = true;
    else if (arg === '--docs-dir') {
      if (i + 1 >= argv.length) throw new Error('Missing value for --docs-dir');
      i += 1;
      opts.docsDir = resolve(argv[i]);
    } else if (arg === '--help' || arg === '-h') {
      opts.help = true;
    } else {
      throw new Error(`Unknown option: ${arg}`);
    }
  }
  return opts;
}

function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.help) {
    process.stdout.write(
      'Usage: node scripts/validate-work-graph.mjs [--docs-dir <dir>] [--parallel-ready] [--json]\n',
    );
    return;
  }
  const jsonData = JSON.parse(readFileSync(join(opts.docsDir, 'WORK_GRAPH.json'), 'utf8'));
  const mdText = readFileSync(join(opts.docsDir, 'WORK_GRAPH.md'), 'utf8');
  const htmlText = readFileSync(join(opts.docsDir, 'WORK_GRAPH.html'), 'utf8');
  const result = validateWorkGraph({ jsonData, mdText, htmlText });

  const waves = opts.parallelReady ? analyzeAllWaves(jsonData) : null;
  if (opts.json) {
    process.stdout.write(JSON.stringify({ ...result, ...(waves ? { waves } : {}) }, null, 2) + '\n');
  } else if (!result.ok) {
    for (const err of result.errors) process.stderr.write(`FAIL ${err}\n`);
  } else {
    const s = result.summary;
    process.stdout.write(
      `PASS ${s.schema} | ${s.nodeCount} nodes | ${s.schemeCount} schemes | ${s.hardEdges} hard + ${s.softEdges} soft = ${s.totalEdges} edges | topo ${s.topologicalCount}/${s.nodeCount} | 0 cycles | JSON/MD/HTML lockstep\n`,
    );
    if (waves) {
      process.stdout.write('\n' + formatWave('Current Frontier', waves.current) + '\n');
      process.stdout.write('\n' + formatWave('Simulated Wave After WU-GOV-04', waves.afterGov04) + '\n');
      process.stdout.write('\n' + formatWave('Simulated Wave After WU-GOV-04 + WU-PERS-00', waves.afterGov04AndPers00) + '\n');
    }
  }
  if (!result.ok) process.exitCode = 1;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try {
    main();
  } catch (error) {
    process.stderr.write(`${error.message}\n`);
    process.exitCode = 1;
  }
}
