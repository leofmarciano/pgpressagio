'use strict'

// The in-process interceptor against a fake native Edge and a fake pg client: which
// statements are answered locally, filled, forwarded, and when the session is re-probed.

const { test } = require('node:test')
const assert = require('node:assert/strict')
const { createEdge, wrapClient, PROBE_SQL } = require('../src/inprocess')

const pgUtils = require('pg/lib/utils')

class FakeNative {
  constructor () {
    this.store = new Map() // key -> result id
    this.fills = new Map()
    this.next = 1
    this.override = null // force a lookup code
    this.calls = []
    this.Edge = class {}
  }

  key (ns, sql, params) {
    return ns.toString('hex') + '|' + sql + '|' + JSON.stringify(params.map((p) => Buffer.isBuffer(p) ? 'b:' + p.toString('hex') : p))
  }

  lookup (sql, ns, params) {
    this.calls.push(['lookup', sql])
    if (!/^\s*select/i.test(sql)) return -2
    if (this.override !== null) return this.override
    const id = this.store.get(this.key(ns, sql, params))
    return id === undefined ? 0 : id
  }

  async waitFor (ns, sql, params) {
    this.calls.push(['waitFor', sql])
    this.override = null
    return this.lookup(sql, ns, params)
  }

  async prepareFill (ns, sql, params) {
    this.calls.push(['prepareFill', sql])
    const id = this.next++
    this.fills.set(id, this.key(ns, sql, params))
    return id
  }

  completeFill (fill, types) {
    this.calls.push(['completeFill', types])
    const k = this.fills.get(fill)
    this.fills.delete(fill)
    if (k === undefined || types.includes(700)) return 0
    this.store.set(k, fill)
    return fill
  }

  abortFill (fill) {
    this.calls.push(['abortFill', fill])
    this.fills.delete(fill)
  }

  ready () { return true }
  metrics () { return '' }
  close () {}
}

function edgeWith (native) {
  const e = createEdge({ native: { Edge: function () { return native } } })
  return e
}

class FakeClient {
  constructor () {
    this.tx = 'I'
    this.sent = []
    this.searchPath = '"$user", public'
    this.temp = '0'
    this.delay = 0
    this.fail = null
  }

  getTransactionStatus () { return this.tx }

  query (text, values, cb) {
    if (typeof values === 'function') { cb = values; values = undefined }
    const p = this._run(text, values)
    if (cb) { p.then((r) => cb(null, r), (e) => cb(e)); return undefined }
    return p
  }

  async _run (text, values) {
    if (typeof text === 'object') { values = text.values; text = text.text }
    this.sent.push(text)
    if (this.delay) await new Promise((resolve) => setTimeout(resolve, this.delay))
    if (this.fail) throw this.fail
    if (text === PROBE_SQL) {
      return {
        command: 'SELECT',
        rowCount: 1,
        fields: [],
        rows: [{ temp: this.temp, search_path: this.searchPath, usr: 'app', isolation: 'read committed', enc: 'UTF8' }]
      }
    }
    if (/^BEGIN/i.test(text)) { this.tx = 'T'; return { command: 'BEGIN', rows: [], fields: [] } }
    if (/^(COMMIT|ROLLBACK)/i.test(text)) { this.tx = 'I'; return { command: 'COMMIT', rows: [], fields: [] } }
    if (/^SET search_path/i.test(text)) { this.searchPath = 'other'; return { command: 'SET', rows: [], fields: [] } }
    if (/^select/i.test(text)) {
      return {
        command: 'SELECT',
        rowCount: 1,
        oid: null,
        fields: [{ name: 'v', dataTypeID: /float/.test(text) ? 700 : 23 }],
        rows: [{ v: values ? values[0] : 1, at: { n: 1 } }]
      }
    }
    return { command: 'UPDATE', rowCount: 1, rows: [], fields: [] }
  }
}

function setup () {
  const native = new FakeNative()
  const edge = edgeWith(native)
  const client = new FakeClient()
  wrapClient(client, edge, { pgUtils })
  return { native, edge, client, s: client.__pressagio }
}

const READ = 'SELECT v FROM t WHERE id = $1'

test('first read probes and fills, the second is answered locally', async () => {
  const { client, native, s } = setup()
  const a = await client.query(READ, [7])
  assert.deepEqual(client.sent, [PROBE_SQL, READ])
  assert.equal(a.rows[0].v, 7)
  const b = await client.query(READ, [7])
  assert.deepEqual(client.sent, [PROBE_SQL, READ], 'no statement sent for the hit')
  assert.equal(b.rows[0].v, 7)
  assert.equal(s.counts.local, 1)
  assert.equal(s.counts.fills, 1)
  assert.ok(native.calls.some((c) => c[0] === 'prepareFill'))
  // Another parameter is another key.
  await client.query(READ, [8])
  assert.equal(client.sent.at(-1), READ)
})

test('hits return frozen rows', async () => {
  const { client } = setup()
  await client.query(READ, [1])
  const r = await client.query(READ, [1])
  assert.ok(Object.isFrozen(r.rows))
  assert.ok(Object.isFrozen(r.rows[0]))
  assert.ok(Object.isFrozen(r.rows[0].at))
  assert.throws(() => { 'use strict'; r.rows[0].v = 5 })
})

test('a statement that may change the session makes the next read re-probe', async () => {
  const { client, s } = setup()
  await client.query(READ, [1])
  await client.query('UPDATE t SET v = 2 WHERE id = 1')
  assert.equal(s.checked, false)
  const n = client.sent.length
  await client.query(READ, [1])
  assert.deepEqual(client.sent.slice(n), [PROBE_SQL], 're-probe, then a local answer')
  assert.equal(s.counts.probes, 2)
  assert.equal(s.counts.local, 1)
})

test('a changed session context makes the session opaque (never local again)', async () => {
  const { client, s } = setup()
  await client.query(READ, [1])
  await client.query('SET search_path = other')
  await client.query(READ, [1])
  assert.equal(s.opaque, true)
  const n = client.sent.length
  await client.query(READ, [1])
  assert.deepEqual(client.sent.slice(n), [READ])
  assert.equal(s.counts.local, 0)
})

test('temporary objects or another isolation level: opaque from the start', async () => {
  const native = new FakeNative()
  const client = new FakeClient()
  client.temp = '12345'
  wrapClient(client, edgeWith(native), { pgUtils })
  await client.query(READ, [1])
  await client.query(READ, [1])
  assert.equal(client.__pressagio.opaque, true)
  assert.equal(client.__pressagio.counts.local, 0)
  assert.ok(!native.calls.some((c) => c[0] === 'prepareFill'))
})

test('inside a transaction nothing is answered locally', async () => {
  const { client, s } = setup()
  await client.query(READ, [1])
  await client.query('BEGIN')
  const n = client.sent.length
  await client.query(READ, [1])
  assert.deepEqual(client.sent.slice(n), [READ])
  await client.query('COMMIT')
  await client.query(READ, [1])
  assert.equal(s.counts.local, 1, 'local again after COMMIT and a re-probe')
})

test('while a statement of the application is in flight, reads are forwarded', async () => {
  const { client, s } = setup()
  await client.query(READ, [1])
  client.delay = 5
  const w = client.query('UPDATE t SET v = 3')
  const r = client.query(READ, [1])
  await Promise.all([w, r])
  assert.equal(s.counts.local, 0)
  assert.equal(client.sent.filter((x) => x === READ).length, 2)
})

test('callback style (as pg.Pool calls it)', async () => {
  const { client } = setup()
  await client.query(READ, [4])
  const r = await new Promise((resolve, reject) => {
    client.query(READ, [4], (err, res) => err ? reject(err) : resolve(res))
  })
  assert.equal(r.rows[0].v, 4)
  assert.equal(client.__pressagio.counts.local, 1)
})

test('configs it cannot key (rowMode, named statements) are not intercepted', async () => {
  const { client, s } = setup()
  await client.query({ text: READ, values: [1], rowMode: 'array' })
  await client.query({ text: READ, values: [1], name: 'q' })
  assert.equal(s.counts.fills, 0)
  assert.equal(s.checked, false)
})

test('a failed fill query aborts its ticket and rethrows', async () => {
  const { client, native } = setup()
  await client.query(READ, [9]) // probe + fill
  client.fail = new Error('boom')
  await assert.rejects(client.query(READ, [10]), /boom/)
  assert.ok(native.calls.some((c) => c[0] === 'abortFill'))
})

test('uncacheable output types are not kept', async () => {
  const { client, s } = setup()
  const q = 'SELECT float_v FROM t WHERE id = $1'
  await client.query(q, [1])
  await client.query(q, [1])
  assert.equal(s.counts.local, 0)
  assert.equal(s.counts.fills, 0)
})

test('serve rule, condition 2: a wait resolves to a local answer', async () => {
  const { client, native, s } = setup()
  await client.query(READ, [2])
  native.override = -1
  const r = await client.query(READ, [2])
  assert.equal(r.rows[0].v, 2)
  assert.ok(native.calls.some((c) => c[0] === 'waitFor'))
  assert.equal(s.counts.local, 1)
})

test('fenced / unavailable: forwarded without dirtying the session', async () => {
  const { client, native, s } = setup()
  await client.query(READ, [2])
  native.override = -3
  const n = client.sent.length
  await client.query(READ, [2])
  assert.deepEqual(client.sent.slice(n), [READ])
  assert.equal(s.checked, true)
})
