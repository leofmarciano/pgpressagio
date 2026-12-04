'use strict'

// A pg.Pool-like fake that emulates the Pressagio Edge semantics for the SDK tests.

const SID_RE = /^\/\* prs_sid=([A-Za-z0-9_-]{1,64}) \*\/ /

class FakeEdge {
  /**
   * @param {object} script
   * @param {string[]} [script.commit]   successive pressagio_commit() answers (default 'ok')
   * @param {string[]} [script.barrier]  successive pressagio_barrier() answers (default 'ok')
   * @param {boolean[]} [script.writeFail] successive "does this draft write fail verification?" answers
   * @param {string|function} [script.seal] pressagio_seal() result (default '')
   * @param {function} [script.rows] (statement, values, conn) => rows for ordinary queries
   * @param {function} [script.onCommit] async hook awaited before answering pressagio_commit()
   * @param {function} [script.fail] (statement, conn) => Error|undefined, to inject errors
   */
  constructor (script = {}) {
    this.script = {
      commit: [],
      barrier: [],
      writeFail: [],
      seal: '',
      ...script
    }
    this.log = [] // { conn, text, statement, sid, values, name, draft }
    this.connections = []
    this.pool = { connect: async () => this.connect() }
  }

  connect () {
    const edge = this
    const conn = {
      id: this.connections.length + 1,
      draft: false,
      released: false,
      releases: [],
      async query (config, values) {
        if (conn.released) throw new Error('fake-edge: query on a released client')
        let text = config
        let name
        if (config && typeof config === 'object') {
          text = config.text
          name = config.name
          if (config.values !== undefined) values = config.values
        }
        const m = SID_RE.exec(text)
        const sid = m ? m[1] : null
        const statement = m ? text.slice(m[0].length) : text
        edge.log.push({ conn: conn.id, text, statement, sid, values, name, draft: conn.draft })
        await new Promise((resolve) => setImmediate(resolve))
        return edge.answer(conn, statement, values)
      },
      release (err) {
        conn.releases.push(err)
        conn.released = true
      }
    }
    this.connections.push(conn)
    return conn
  }

  async answer (conn, statement, values) {
    const s = this.script
    const injected = s.fail && s.fail(statement, conn)
    if (injected) throw injected
    const one = (col, v) => ({ rows: [{ [col]: v }], rowCount: 1, fields: [{ name: col }] })
    if (statement === 'SELECT pressagio_draft()') {
      conn.draft = true
      return one('pressagio_draft', 'ok')
    }
    if (statement === 'SELECT pressagio_barrier()') {
      const v = s.barrier.length ? s.barrier.shift() : 'ok'
      if (v === 'retry') conn.draft = false
      return one('pressagio_barrier', v)
    }
    if (statement === 'SELECT pressagio_commit()') {
      if (s.onCommit) await s.onCommit()
      const v = s.commit.length ? s.commit.shift() : 'ok'
      conn.draft = false
      return one('pressagio_commit', v)
    }
    if (statement === 'SELECT pressagio_open($1)') {
      return one('pressagio_open', '2')
    }
    if (statement === 'SELECT pressagio_seal()') {
      const v = typeof s.seal === 'function' ? s.seal() : s.seal
      return one('pressagio_seal', v)
    }
    if (/^\s*(INSERT|UPDATE|DELETE)\b/i.test(statement) && conn.draft) {
      const fail = s.writeFail.length ? s.writeFail.shift() : false
      if (fail) {
        conn.draft = false
        const err = new Error('pressagio: draft verification failed; statement not executed')
        err.code = '40001'
        err.severity = 'ERROR'
        throw err
      }
    }
    const rows = s.rows ? s.rows(statement, values, conn) : [{ n: 1 }]
    return { rows, rowCount: rows.length, fields: [] }
  }

  statements () {
    return this.log.map((e) => e.statement)
  }

  count (statement) {
    return this.log.filter((e) => e.statement === statement).length
  }
}

const DRAFT = 'SELECT pressagio_draft()'
const COMMIT = 'SELECT pressagio_commit()'
const BARRIER = 'SELECT pressagio_barrier()'
const OPEN = 'SELECT pressagio_open($1)'
const SEAL = 'SELECT pressagio_seal()'

module.exports = { FakeEdge, DRAFT, COMMIT, BARRIER, OPEN, SEAL }
