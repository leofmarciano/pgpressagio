'use strict'

// End-to-end checks of the in-process Edge with the native binding, a real Gate and
// PostgreSQL. Skipped unless these are set:
//   PRESSAGIO_TEST_INPROC_GATE    the Gate's PostgreSQL URL (the wrapped client connects here)
//   PRESSAGIO_TEST_INPROC_STREAM  the Gate's (or a Relay's) stream address, host:port
//   PRESSAGIO_TEST_INPROC_DIRECT  PostgreSQL itself (the reference of the differential test)
//   PRESSAGIO_TEST_DIFF_STEPS     steps of the differential test (default 300)
// The native binding is found as in src/inprocess.js (PRESSAGIO_NATIVE_PATH, the package
// @pressagio/edge-native, or crates/pressagio-node of this repository).

const { test } = require('node:test')
const assert = require('node:assert/strict')

const gateUrl = process.env.PRESSAGIO_TEST_INPROC_GATE
const stream = process.env.PRESSAGIO_TEST_INPROC_STREAM
const directUrl = process.env.PRESSAGIO_TEST_INPROC_DIRECT
const skip = gateUrl && stream && directUrl ? false : 'PRESSAGIO_TEST_INPROC_GATE/_STREAM/_DIRECT not set'
const STEPS = Number(process.env.PRESSAGIO_TEST_DIFF_STEPS ?? 300)

let edge
async function getEdge () {
  if (!edge) {
    const { createEdge } = require('../src/inprocess')
    edge = createEdge({ mode: 'standalone', stream })
    await edge.whenReady(10000)
  }
  return edge
}

async function connect (url, wrap) {
  const { Client } = require('pg')
  const { wrapClient } = require('../src/inprocess')
  const c = new Client({ connectionString: url })
  if (wrap) wrapClient(c, await getEdge())
  await c.connect()
  return c
}

function metric (text, name) {
  const line = text.split('\n').find((l) => l.startsWith(`pressagio_edge_${name} `))
  return line ? Number(line.split(' ')[1]) : 0
}

// A tiny deterministic generator (the differential test is reproducible).
function rng (seed) {
  let x = BigInt(seed) | 1n
  return (n) => {
    x ^= x << 13n; x &= (1n << 64n) - 1n
    x ^= x >> 7n
    x ^= x << 17n; x &= (1n << 64n) - 1n
    return Number(x % BigInt(n))
  }
}

test('in process: fill, local hit, invalidation by a write through the Gate', { skip }, async () => {
  const c = await connect(gateUrl, true)
  try {
    await c.query('CREATE TABLE IF NOT EXISTS inproc_kv (id int PRIMARY KEY, ver bigint NOT NULL, tenant_id int NOT NULL)')
    const tracked = await c.query("SELECT 1 FROM pressagio.tracked WHERE root = 'inproc_kv'::regclass")
    if (tracked.rowCount === 0) await c.query("SELECT pressagio.track('inproc_kv', '{tenant_id}')")
    await c.query('INSERT INTO inproc_kv VALUES (1, 0, 1) ON CONFLICT (id) DO UPDATE SET ver = 0')
    const e = await getEdge()
    const m0 = e.metrics()
    const read = 'SELECT ver FROM inproc_kv WHERE id = $1'
    assert.equal(Number((await c.query(read, [1])).rows[0].ver), 0)
    const local0 = c.__pressagio.counts.local
    assert.equal(Number((await c.query(read, [1])).rows[0].ver), 0)
    assert.equal(c.__pressagio.counts.local, local0 + 1, 'answered in process')
    await c.query('UPDATE inproc_kv SET ver = ver + 1 WHERE id = 1')
    assert.equal(Number((await c.query(read, [1])).rows[0].ver), 1, 'a write invalidates the cached entry')
    const m1 = e.metrics()
    assert.ok(metric(m1, 'hits') > metric(m0, 'hits'))
    assert.ok(metric(m1, 'fills') > metric(m0, 'fills'))
  } finally {
    await c.end()
  }
})

test('in process: differential against PostgreSQL (0 mismatches)', { skip, timeout: 600000 }, async () => {
  const via = await connect(gateUrl, true)
  const direct = await connect(directUrl, false)
  try {
    await via.query(`DROP TABLE IF EXISTS diffn_t; DROP TABLE IF EXISTS diffn_e;
      CREATE TABLE diffn_t (id bigint PRIMARY KEY, tenant_id int NOT NULL, name text, flag bool, u uuid,
        amount numeric(12,2), created timestamptz, doc jsonb);
      SELECT pressagio.track('diffn_t', '{tenant_id,name}');
      INSERT INTO diffn_t SELECT g, g % 7, 'n' || (g % 13), g % 2 = 0, md5(g::text)::uuid, g * 1.25,
        '2026-01-01T00:00:00Z'::timestamptz + g * interval '1 hour', jsonb_build_object('g', g)
        FROM generate_series(1, 200) g;
      CREATE TABLE diffn_e (id bigint PRIMARY KEY, t_id bigint NOT NULL, amount int NOT NULL, note text);
      SELECT pressagio.track('diffn_e', '{t_id}', 0, '{amount}');
      INSERT INTO diffn_e SELECT g, g % 200 + 1, (g * 37) % 1000 - 500, 'e' || (g % 5) FROM generate_series(1, 600) g`)
    const reads = [
      ['SELECT * FROM diffn_t WHERE id = $1', 'i'],
      ['SELECT id, name, amount FROM diffn_t WHERE id = $1', 'i'],
      ['SELECT * FROM diffn_t WHERE tenant_id = $1 ORDER BY id', 't'],
      ['SELECT id, flag, u FROM diffn_t WHERE tenant_id = $1 AND id > $2 ORDER BY id LIMIT 5', 'ti'],
      ["SELECT id FROM diffn_t WHERE name = 'n3' ORDER BY id", ''],
      ['SELECT * FROM diffn_t ORDER BY id LIMIT 10 OFFSET 3', ''],
      ['SELECT created, doc FROM diffn_t WHERE id = $1', 'i'],
      ['SELECT count(*) FROM diffn_t WHERE tenant_id = $1', 't'],
      ['SELECT d.id, e.id FROM diffn_t d JOIN diffn_t e ON e.id = d.id + 1 WHERE d.id = $1', 'i'],
      ['SELECT * FROM diffn_t WHERE id IN ($1, $2, 7) ORDER BY id', 'ii'],
      ['SELECT tenant_id, count(*), sum(amount), min(name), max(id) FROM diffn_t WHERE tenant_id IN ($1, 3) GROUP BY tenant_id ORDER BY tenant_id', 't'],
      ['SELECT d.id, d.name, e.amount FROM diffn_t d JOIN diffn_e e ON e.t_id = d.id WHERE d.id = $1 ORDER BY e.id', 'i'],
      ['SELECT id, amount FROM diffn_e WHERE amount BETWEEN $1 AND $2 ORDER BY id', 'aa'],
      ['SELECT count(*), sum(amount) FROM diffn_e WHERE amount > $1 AND amount <= $2', 'aa'],
      ["SELECT * FROM diffn_t WHERE (id = $1 OR name = 'n4') AND tenant_id = 2 ORDER BY id", 'i']
    ]
    const r = rng(7)
    let compared = 0
    let mismatches = 0
    const local0 = via.__pressagio.counts.local
    for (let step = 0; step < STEPS; step++) {
      if (r(4) === 0) {
        const id = r(220) + 1
        const w = [
          () => `UPDATE diffn_t SET name = 'n${r(13)}', amount = amount + 1 WHERE id = ${id}`,
          () => `UPDATE diffn_t SET tenant_id = ${r(7)} WHERE id = ${id}`,
          () => `DELETE FROM diffn_t WHERE id = ${id}`,
          () => `INSERT INTO diffn_t VALUES (${id}, ${r(7)}, 'n${r(13)}', true, md5('${id}')::uuid, 1.5, now(), '{}') ON CONFLICT (id) DO UPDATE SET flag = NOT diffn_t.flag`,
          () => `BEGIN; UPDATE diffn_t SET doc = jsonb_build_object('s', ${step}) WHERE tenant_id = ${r(7)}; COMMIT`,
          () => `UPDATE diffn_e SET amount = ${r(1000) - 500} WHERE id = ${r(620) + 1}`,
          () => `UPDATE diffn_e SET t_id = ${r(220) + 1} WHERE id = ${r(620) + 1}`,
          () => { const eid = r(620) + 1; return `DELETE FROM diffn_e WHERE id = ${eid}; INSERT INTO diffn_e VALUES (${eid}, ${r(220) + 1}, ${r(1000) - 500}, 'w') ON CONFLICT (id) DO NOTHING` }
        ][r(8)]()
        await via.query(w)
      }
      const [sql, kinds] = reads[r(reads.length)]
      const lo = r(1000) - 500
      const bounds = [lo, lo + r(120)]
      const params = [...kinds].map((k) => k === 't' ? r(7) : k === 'a' ? bounds.shift() : r(220) + 1)
      const want = JSON.stringify((await direct.query(sql, params)).rows)
      for (let i = 0; i < 2; i++) {
        const got = JSON.stringify((await via.query(sql, params)).rows)
        compared++
        if (got !== want) {
          mismatches++
          if (mismatches <= 5) console.error(`MISMATCH ${sql} ${JSON.stringify(params)}\n  via:    ${got}\n  direct: ${want}`)
        }
      }
      // The same statement with literals (simple protocol).
      let lit = sql
      for (let i = params.length; i >= 1; i--) lit = lit.replaceAll('$' + i, String(params[i - 1]))
      const wantLit = JSON.stringify((await direct.query(lit)).rows)
      for (let i = 0; i < 2; i++) {
        const got = JSON.stringify((await via.query(lit)).rows)
        compared++
        if (got !== wantLit) {
          mismatches++
          if (mismatches <= 5) console.error(`MISMATCH ${lit}\n  via:    ${got}\n  direct: ${wantLit}`)
        }
      }
    }
    const local = via.__pressagio.counts.local - local0
    console.log(JSON.stringify({ steps: STEPS, compared, mismatches, local_answers: local, fills: via.__pressagio.counts.fills }))
    assert.equal(mismatches, 0)
    assert.ok(local > 0, 'some reads were answered in process')
  } finally {
    await via.end()
    await direct.end()
  }
})

test('close the Edge', { skip }, async () => {
  if (edge) edge.close()
})
