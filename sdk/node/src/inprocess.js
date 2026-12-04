'use strict'

// The Edge in process: a `pg` client keeps talking to the Gate, and its reads of cacheable
// statements are answered from a cache in this process when the Edge's serve rules (run by the
// native binding `@pressagio/edge-native`) prove them current.
//
//   const { createEdge, wrapClient } = require('@pressagio/node/inprocess')
//   const edge = createEdge({ stream: 'gate-or-relay:7432' })           // or { mode: 'pod' }
//   const client = wrapClient(new pg.Client({ connectionString: GATE_URL }), edge)
//   await client.connect()
//   const { rows } = await client.query('SELECT * FROM posts WHERE id = $1', [7])
//
// With a pool: `pool.on('connect', (c) => wrapClient(c, edge))`.
//
// What this module guarantees, and the proxy Edge guarantees at the wire level:
// * a result is only answered locally on a session that is idle (no transaction open,
//   nothing of the application in flight) whose user, search path and output settings were
//   probed and are unchanged since the first probe (any statement that is not a cacheable
//   read makes the next local answer re-probe first; a change makes the session opaque);
// * a result is cached only from a fill: the ticket is taken before the query is sent,
//   the query runs on this session through the Gate, outside any transaction, and only
//   text-format results of the cacheable output types are kept;
// * the key covers the statement, its parameters as `pg` sends them, the probed session
//   context and `namespace` (set it when the client decodes types differently: custom type
//   parsers, `rowMode`).
// Results answered locally have frozen rows (they are shared by every hit of the entry).

const { createHash } = require('node:crypto')
const path = require('node:path')

const PROBE_SQL =
  "SELECT pg_my_temp_schema()::int8::text AS temp, current_setting('search_path') AS search_path, " +
  "current_user::text AS usr, current_setting('default_transaction_isolation') AS isolation, " +
  "current_setting('client_encoding') AS enc, current_setting('DateStyle') AS datestyle, " +
  "current_setting('IntervalStyle') AS intervalstyle, current_setting('TimeZone') AS tz, " +
  "current_setting('extra_float_digits') AS efd, current_setting('bytea_output') AS bytea, " +
  "current_setting('standard_conforming_strings') AS scs, current_setting('server_version_num') AS ver"

// Result codes of the binding's `lookup` / `waitFor`.
const FILL = 0
const WAIT = -1
const NOT_CACHEABLE = -2
const UNAVAILABLE = -3

function loadNative () {
  const tried = []
  for (const p of [process.env.PRESSAGIO_NATIVE_PATH, '@pressagio/edge-native',
    path.join(__dirname, '..', '..', '..', 'crates', 'pressagio-node')]) {
    if (!p) continue
    try {
      return require(p)
    } catch (e) {
      tried.push(`${p}: ${e.message}`)
    }
  }
  throw new Error('pressagio: the native binding @pressagio/edge-native is not available\n' + tried.join('\n'))
}

function deepFreeze (o) {
  if (o && typeof o === 'object' && !Object.isFrozen(o)) {
    Object.freeze(o)
    for (const v of Object.values(o)) deepFreeze(v)
  }
  return o
}

// A bounded map of results (least recently stored first out). The native side keeps one entry
// per result id; ids are never reused, so a missing result is only a miss.
class Results {
  constructor (capacity) {
    this.capacity = capacity
    this.map = new Map()
  }

  get (id) {
    return this.map.get(id)
  }

  set (id, r) {
    this.map.set(id, r)
    if (this.map.size > this.capacity) {
      this.map.delete(this.map.keys().next().value)
    }
  }
}

function createEdge (opts = {}) {
  const native = opts.native ?? loadNative()
  const capacity = opts.capacity ?? 100000
  const edge = new native.Edge({ ...opts, native: undefined, capacity })
  return {
    native: edge,
    results: new Results(capacity),
    ready: () => edge.ready(),
    metrics: () => edge.metrics(),
    close: () => edge.close(),
    // Resolves once the Edge is subscribed (or after `timeoutMs`).
    async whenReady (timeoutMs = 5000) {
      const end = Date.now() + timeoutMs
      while (!edge.ready()) {
        if (Date.now() > end) throw new Error('pressagio: the Edge did not subscribe in time')
        await new Promise((resolve) => setTimeout(resolve, 10))
      }
    }
  }
}

function prepareParams (values, prepareValue) {
  if (values === undefined) return []
  const out = new Array(values.length)
  for (let i = 0; i < values.length; i++) {
    const v = prepareValue(values[i])
    out[i] = v === undefined ? null : v
  }
  return out
}

// `query(text | {text, values}, values?, callback?)` as `pg` accepts it; anything else (named
// statements, row modes, custom types, cursors) is not intercepted.
function parseArgs (a, b, c) {
  let text
  let values
  let cb
  if (typeof a === 'string') {
    text = a
    if (typeof b === 'function') cb = b
    else {
      values = b
      cb = c
    }
  } else if (a && typeof a === 'object' && typeof a.text === 'string' &&
             typeof a.submit !== 'function' &&
             Object.keys(a).every((k) => k === 'text' || k === 'values')) {
    text = a.text
    values = a.values
    cb = typeof b === 'function' ? b : c
  } else {
    return null
  }
  if (values !== undefined && !Array.isArray(values)) return null
  return { text, values, cb }
}

function wrapClient (client, edge, opts = {}) {
  if (client.__pressagio) return client
  const pgUtils = opts.pgUtils ?? require('pg/lib/utils')
  const original = client.query.bind(client)
  const namespace = String(opts.namespace ?? '')
  const s = {
    baseline: null, // the first probe
    checked: false, // probed since the last statement that may change the session
    opaque: false,
    pending: 0, // statements of the application in flight (not fills)
    ns: null,
    searchPath: '',
    counts: { local: 0, fills: 0, forwarded: 0, probes: 0 }
  }

  async function probe () {
    s.counts.probes++
    const r = await original(PROBE_SQL)
    const row = r.rows[0]
    const text = JSON.stringify(row)
    if (s.baseline === null) {
      s.baseline = text
      s.searchPath = row.search_path
      // Every key starts with the session's namespace: hash it once here, so that a lookup
      // hashes 32 bytes of it instead of the whole probe.
      s.ns = createHash('sha256').update(namespace + '\u0000' + text).digest()
      if (row.temp !== '0' || row.isolation !== 'read committed') s.opaque = true
    } else if (text !== s.baseline) {
      s.opaque = true
    }
    s.checked = true
  }

  const idle = () => s.pending === 0 && client.getTransactionStatus() === 'I'

  async function forward (text, values, mayChangeSession) {
    s.pending++
    s.counts.forwarded++
    try {
      return await original(text, values)
    } finally {
      s.pending--
      if (mayChangeSession) s.checked = false
    }
  }

  function local (id) {
    const r = edge.results.get(id)
    if (r === undefined) return undefined
    s.counts.local++
    return { command: r.command, rowCount: r.rowCount, oid: r.oid, fields: r.fields, rows: r.rows, rowAsArray: false }
  }

  async function slow (text, values, params, code) {
    if (!s.checked) {
      // Not known to be a cacheable read: it may change the session.
      if (!idle()) return forward(text, values, true)
      await probe()
      if (s.opaque) return forward(text, values, false)
      code = edge.native.lookup(text, s.ns, params)
      if (code > 0) {
        const r = local(code)
        if (r !== undefined) return r
        code = FILL
      }
    }
    if (code === WAIT) {
      code = await edge.native.waitFor(s.ns, text, params)
      if (code > 0) {
        const r = local(code)
        if (r !== undefined) return r
        code = FILL
      }
    }
    if (code === NOT_CACHEABLE) return forward(text, values, true)
    if (code !== FILL || !idle()) return forward(text, values, false)
    // The ticket is taken before the query is sent, on an idle session.
    const fill = await edge.native.prepareFill(s.ns, text, params, s.searchPath)
    if (fill <= 0) return forward(text, values, false)
    if (!idle() || !s.checked || s.opaque) {
      edge.native.abortFill(fill)
      return forward(text, values, false)
    }
    let res
    try {
      res = await original(text, values)
    } catch (e) {
      edge.native.abortFill(fill)
      throw e
    }
    if (Array.isArray(res) || res.command !== 'SELECT' || client.getTransactionStatus() !== 'I' ||
        !Array.isArray(res.fields)) {
      edge.native.abortFill(fill)
      return res
    }
    const id = edge.native.completeFill(fill, res.fields.map((f) => f.dataTypeID))
    if (id > 0) {
      s.counts.fills++
      edge.results.set(id, deepFreeze({
        command: res.command, rowCount: res.rowCount, oid: res.oid, fields: res.fields, rows: res.rows
      }))
    }
    return res
  }

  function run (text, values) {
    if (s.opaque) return forward(text, values, false)
    const params = prepareParams(values, pgUtils.prepareValue)
    if (s.checked && idle()) {
      const code = edge.native.lookup(text, s.ns, params)
      if (code > 0) {
        const r = local(code)
        if (r !== undefined) return Promise.resolve(r)
        return slow(text, values, params, FILL)
      }
      return slow(text, values, params, code)
    }
    if (s.checked) return forward(text, values, true) // busy session: not intercepted
    return slow(text, values, params, FILL)
  }

  client.query = function query (a, b, c) {
    const q = parseArgs(a, b, c)
    if (q === null) {
      // Not intercepted: it may change the session.
      s.checked = false
      return original(a, b, c)
    }
    const p = run(q.text, q.values)
    if (q.cb) {
      p.then((r) => q.cb(null, r), (e) => q.cb(e))
      return undefined
    }
    return p
  }
  client.__pressagio = s
  return client
}

module.exports = {
  createEdge,
  wrapClient,
  PROBE_SQL,
  loadNative,
  codes: { FILL, WAIT, NOT_CACHEABLE, UNAVAILABLE }
}
