'use strict'

const { describe, test } = require('node:test')
const assert = require('node:assert/strict')
const { createPressagio } = require('..')
const { FakeEdge, DRAFT, COMMIT, OPEN, SEAL, BARRIER } = require('./helpers/fake-edge')
const { listen, rawGet, gate, tick, until } = require('./helpers/http')

const quiet = () => {}

const versions = [
  ['express 5', require('express')],
  ['express 4', require('express4')]
]

for (const [label, express] of versions) {
  describe(label, () => {
    async function setup (script, prsOptions = {}, routes) {
      const edge = new FakeEdge(script)
      const prs = createPressagio({ pool: edge.pool, sid: 'sess1', onError: quiet, ...prsOptions })
      const app = express()
      app.use(prs.express())
      routes(app, prs)
      app.use((err, req, res, next) => { // eslint-disable-line no-unused-vars
        res.status(500).json({ error: err.message })
      })
      const srv = await listen(app)
      return { edge, prs, srv }
    }

    test('draft route: sid prefix, open, draft, commit, seal cookie, single connection released', async () => {
      const { edge, srv } = await setup({ seal: 'newPack_1' }, {}, (app, prs) => {
        app.get('/items', prs.draft(async (req, res) => {
          const { rows } = await req.pressagio.query('SELECT * FROM items')
          res.json({ rows, draft: req.pressagio.draft })
        }))
      })
      try {
        const res = await fetch(srv.url + '/items', { headers: { cookie: '__Host-prs=oldPack_0' } })
        assert.equal(res.status, 200)
        assert.deepEqual(await res.json(), { rows: [{ n: 1 }], draft: true })
        assert.deepEqual(res.headers.getSetCookie(), ['__Host-prs=newPack_1; Path=/; HttpOnly; Secure; SameSite=Lax'])
        assert.deepEqual(edge.statements(), [OPEN, DRAFT, 'SELECT * FROM items', COMMIT, SEAL])
        assert.deepEqual(edge.log[0].values, ['oldPack_0'])
        assert.ok(edge.log.every((e) => e.sid === 'sess1' && e.conn === 1))
        await until(() => edge.connections[0].releases.length === 1)
        assert.deepEqual(edge.connections[0].releases, [undefined])
      } finally {
        await srv.close()
      }
    })

    test('commit happens before any byte of the response is sent', async () => {
      const g = gate()
      let commitCalled = false
      const { srv } = await setup({ onCommit: async () => { commitCalled = true; await g.promise } }, {}, (app, prs) => {
        app.get('/x', prs.draft(async (req, res) => {
          await req.pressagio.query('SELECT 1')
          res.set('x-early', 'yes').send('body')
        }))
      })
      try {
        let settled = false
        const p = fetch(srv.url + '/x').then((r) => { settled = true; return r })
        await until(() => commitCalled)
        await tick(80)
        assert.equal(settled, false, 'headers must not reach the client while commit is pending')
        g.open()
        const res = await p
        assert.equal(await res.text(), 'body')
        assert.equal(res.headers.get('x-early'), 'yes')
      } finally {
        await srv.close()
      }
    })

    test('retry: handler runs again and the client only sees the final attempt', async () => {
      let runs = 0
      const { edge, srv } = await setup({ commit: ['retry', 'ok'] }, {}, (app, prs) => {
        app.get('/r', prs.draft(async (req, res) => {
          runs++
          await req.pressagio.query('SELECT 1')
          const n = req.pressagio.attempt
          if (n === 0) {
            res.set('x-first-only', 'leak')
            res.cookie('first', 'leak')
            res.status(404)
          }
          res.set('x-attempt', String(n))
          res.send(`attempt-${n}`)
        }))
      })
      try {
        const res = await fetch(srv.url + '/r')
        assert.equal(runs, 2)
        assert.equal(res.status, 200)
        assert.equal(await res.text(), 'attempt-1')
        assert.equal(res.headers.get('x-attempt'), '1')
        assert.equal(res.headers.get('x-first-only'), null)
        assert.ok(!res.headers.getSetCookie().some((c) => c.startsWith('first=')))
        assert.equal(edge.count(COMMIT), 2)
        assert.equal(edge.count(DRAFT), 2)
      } finally {
        await srv.close()
      }
    })

    test('raw socket view of a retried response contains nothing from the discarded attempt', async () => {
      const { srv } = await setup({ commit: ['retry'] }, {}, (app, prs) => {
        app.get('/raw', prs.draft(async (req, res) => {
          await req.pressagio.query('SELECT 1')
          const n = req.pressagio.attempt
          if (n === 0) res.set('x-discarded', 'attempt-0-header')
          res.type('text').send(`attempt-${n}-body`)
        }))
      })
      try {
        const raw = await rawGet(srv.url + '/raw')
        assert.equal(raw.status, 200)
        assert.equal(raw.body, 'attempt-1-body')
        assert.ok(!raw.rawHeaders.join('\n').includes('attempt-0'))
      } finally {
        await srv.close()
      }
    })

    test('40001 on a write re-executes the handler', async () => {
      let runs = 0
      const { edge, srv } = await setup({ writeFail: [true] }, {}, (app, prs) => {
        app.post('/w', prs.draft(async (req, res) => {
          runs++
          await req.pressagio.query('SELECT 1')
          await req.pressagio.query('INSERT INTO t VALUES (1)')
          res.status(201).send(`ok-${req.pressagio.attempt}`)
        }))
      })
      try {
        const res = await fetch(srv.url + '/w', { method: 'POST' })
        assert.equal(res.status, 201)
        assert.equal(await res.text(), 'ok-1')
        assert.equal(runs, 2)
        assert.equal(edge.count('INSERT INTO t VALUES (1)'), 2)
      } finally {
        await srv.close()
      }
    })

    test('barrier retry aborts and re-runs before the external effect', async () => {
      const sent = []
      const { edge, srv } = await setup({ barrier: ['retry'] }, {}, (app, prs) => {
        app.post('/mail', prs.draft(async (req, res) => {
          await req.pressagio.query('SELECT email FROM users')
          await req.pressagio.barrier()
          sent.push(req.pressagio.attempt)
          res.send('sent')
        }))
      })
      try {
        const res = await fetch(srv.url + '/mail', { method: 'POST' })
        assert.equal(await res.text(), 'sent')
        assert.deepEqual(sent, [1])
        assert.equal(edge.count(BARRIER), 2)
      } finally {
        await srv.close()
      }
    })

    test('after maxRetries it runs once without draft', async () => {
      const modes = []
      const { edge, srv } = await setup({ commit: ['retry', 'retry'] }, { maxRetries: 1 }, (app, prs) => {
        app.get('/m', prs.draft(async (req, res) => {
          await req.pressagio.query('SELECT 1')
          modes.push(req.pressagio.draft)
          res.send('final')
        }))
      })
      try {
        const res = await fetch(srv.url + '/m')
        assert.equal(await res.text(), 'final')
        assert.deepEqual(modes, [true, true, false])
        assert.equal(edge.count(DRAFT), 2)
      } finally {
        await srv.close()
      }
    })

    test('handler error: verified, Express error handler responds, connection released', async () => {
      const { edge, srv } = await setup({}, {}, (app, prs) => {
        app.get('/e', prs.draft(async (req, res) => {
          await req.pressagio.query('SELECT 1')
          res.set('x-partial', 'should-not-leak')
          throw new Error('kaput')
        }))
      })
      try {
        const res = await fetch(srv.url + '/e')
        assert.equal(res.status, 500)
        assert.deepEqual(await res.json(), { error: 'kaput' })
        assert.equal(res.headers.get('x-partial'), null)
        assert.equal(edge.count(COMMIT), 1)
        await until(() => edge.connections[0].releases.length === 1)
      } finally {
        await srv.close()
      }
    })

    test('client disconnect mid-handler: release waits for the attempt loop, then happens once', async () => {
      const g = gate()
      let entered = false
      let finished = false
      const { edge, srv } = await setup({}, {}, (app, prs) => {
        app.get('/slow', prs.draft(async (req, res) => {
          await req.pressagio.query('SELECT 1')
          entered = true
          await g.promise
          await req.pressagio.query('SELECT 2')
          finished = true
          res.send('late')
        }))
      })
      try {
        const ac = new AbortController()
        const p = fetch(srv.url + '/slow', { signal: ac.signal }).catch((e) => e)
        await until(() => entered)
        ac.abort()
        await p
        await tick(50)
        assert.deepEqual(edge.connections[0].releases, [], 'not released while the handler still runs')
        g.open()
        await until(() => edge.connections[0].releases.length === 1)
        assert.equal(finished, true)
        assert.deepEqual(edge.connections[0].releases, [undefined])
        assert.equal(edge.count(COMMIT), 1)
      } finally {
        await srv.close()
      }
    })

    test('callback-style handler (no promise) works', async () => {
      const { srv } = await setup({ commit: ['retry'] }, {}, (app, prs) => {
        app.get('/cb', prs.draft((req, res) => {
          req.pressagio.query('SELECT 1', (err) => {
            if (err) return res.status(500).end()
            setTimeout(() => res.send(`cb-${req.pressagio.attempt}`), 5)
          })
        }))
      })
      try {
        const res = await fetch(srv.url + '/cb')
        assert.equal(await res.text(), 'cb-1')
      } finally {
        await srv.close()
      }
    })

    test('non-draft routes (middleware only) never call pressagio_draft; empty seal sets no cookie', async () => {
      const { edge, srv } = await setup({ seal: '' }, {}, (app) => {
        app.get('/plain', async (req, res, next) => {
          try {
            const { rows } = await req.pressagio.query('SELECT 1')
            res.json(rows)
          } catch (err) { next(err) }
        })
        app.get('/static', (req, res) => res.send('no db'))
      })
      try {
        const res = await fetch(srv.url + '/plain', { headers: { cookie: '__Host-prs=p' } })
        assert.deepEqual(await res.json(), [{ n: 1 }])
        assert.deepEqual(res.headers.getSetCookie(), [])
        assert.deepEqual(edge.statements(), [OPEN, 'SELECT 1', SEAL])
        assert.ok(edge.log.every((e) => e.sid === 'sess1'))

        const s = await fetch(srv.url + '/static')
        assert.equal(await s.text(), 'no db')
        assert.equal(edge.connections.length, 1, 'no connection for requests that do not query')
        await until(() => edge.connections[0].releases.length === 1)
      } finally {
        await srv.close()
      }
    })

    test('prs.route(handler) without draft runs a single attempt', async () => {
      const { edge, srv } = await setup({ seal: 'pk' }, {}, (app, prs) => {
        app.get('/nd', prs.route(async (req, res) => {
          await req.pressagio.query('SELECT 1')
          res.send('nd')
        }))
      })
      try {
        const res = await fetch(srv.url + '/nd')
        assert.equal(await res.text(), 'nd')
        assert.equal(edge.count(DRAFT), 0)
        assert.equal(edge.count(COMMIT), 0)
        assert.deepEqual(res.headers.getSetCookie(), ['__Host-prs=pk; Path=/; HttpOnly; Secure; SameSite=Lax'])
      } finally {
        await srv.close()
      }
    })
  })
}
