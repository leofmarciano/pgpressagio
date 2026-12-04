'use strict'

const { describe, test } = require('node:test')
const assert = require('node:assert/strict')
const { createPressagio } = require('..')
const { FakeEdge, DRAFT, COMMIT, OPEN, SEAL, BARRIER } = require('./helpers/fake-edge')
const { rawGet, gate, tick, until } = require('./helpers/http')

const quiet = () => {}

const versions = [
  ['fastify 5', require('fastify')],
  ['fastify 4', require('fastify4')]
]

for (const [label, Fastify] of versions) {
  describe(label, () => {
    async function setup (script, prsOptions = {}, routes) {
      const edge = new FakeEdge(script)
      const prs = createPressagio({ pool: edge.pool, sid: 'sess1', onError: quiet, ...prsOptions })
      const app = Fastify()
      await app.register(prs.fastify)
      routes(app, prs)
      const url = await app.listen({ port: 0, host: '127.0.0.1' })
      return { edge, prs, url, close: () => app.close() }
    }

    const draft = { config: { pressagio: { draft: true } } }

    test('draft route: sid prefix, open, draft, commit, seal cookie, single connection released', async () => {
      const { edge, url, close } = await setup({ seal: 'newPack_1' }, {}, (app) => {
        app.get('/items', draft, async (request) => {
          const { rows } = await request.pressagio.query('SELECT * FROM items')
          return { rows, draft: request.pressagio.draft }
        })
      })
      try {
        const res = await fetch(url + '/items', { headers: { cookie: '__Host-prs=oldPack_0' } })
        assert.equal(res.status, 200)
        assert.deepEqual(await res.json(), { rows: [{ n: 1 }], draft: true })
        assert.deepEqual(res.headers.getSetCookie(), ['__Host-prs=newPack_1; Path=/; HttpOnly; Secure; SameSite=Lax'])
        assert.deepEqual(edge.statements(), [OPEN, DRAFT, 'SELECT * FROM items', COMMIT, SEAL])
        assert.deepEqual(edge.log[0].values, ['oldPack_0'])
        assert.ok(edge.log.every((e) => e.sid === 'sess1' && e.conn === 1))
        await until(() => edge.connections[0].releases.length === 1)
        assert.deepEqual(edge.connections[0].releases, [undefined])
      } finally {
        await close()
      }
    })

    test('commit happens before any byte of the response is sent', async () => {
      const g = gate()
      let commitCalled = false
      const { url, close } = await setup({ onCommit: async () => { commitCalled = true; await g.promise } }, {}, (app) => {
        app.get('/x', draft, async (request, reply) => {
          await request.pressagio.query('SELECT 1')
          reply.header('x-early', 'yes')
          return 'body'
        })
      })
      try {
        let settled = false
        const p = fetch(url + '/x').then((r) => { settled = true; return r })
        await until(() => commitCalled)
        await tick(80)
        assert.equal(settled, false, 'headers must not reach the client while commit is pending')
        g.open()
        const res = await p
        assert.equal(await res.text(), 'body')
        assert.equal(res.headers.get('x-early'), 'yes')
      } finally {
        await close()
      }
    })

    test('retry: handler runs again and the client only sees the final attempt', async () => {
      let runs = 0
      const { edge, url, close } = await setup({ commit: ['retry', 'ok'] }, {}, (app) => {
        app.get('/r', draft, async (request, reply) => {
          runs++
          await request.pressagio.query('SELECT 1')
          const n = request.pressagio.attempt
          if (n === 0) {
            reply.header('x-first-only', 'attempt-0-header')
            reply.header('set-cookie', 'first=attempt-0-cookie')
            reply.code(404)
          }
          reply.header('x-attempt', String(n))
          reply.type('text/plain')
          return reply.send(`attempt-${n}-body`)
        })
      })
      try {
        const res = await fetch(url + '/r')
        assert.equal(runs, 2)
        assert.equal(res.status, 200)
        assert.equal(await res.text(), 'attempt-1-body')
        assert.equal(res.headers.get('x-attempt'), '1')
        assert.equal(res.headers.get('x-first-only'), null)
        assert.deepEqual(res.headers.getSetCookie(), [])
        assert.equal(edge.count(COMMIT), 2)
      } finally {
        await close()
      }
    })

    test('raw socket view of a retried response contains nothing from the discarded attempt', async () => {
      const { url, close } = await setup({ commit: ['retry'] }, {}, (app) => {
        app.get('/raw', draft, async (request, reply) => {
          await request.pressagio.query('SELECT 1')
          const n = request.pressagio.attempt
          if (n === 0) reply.header('x-discarded', 'attempt-0-header')
          reply.type('text/plain')
          return `attempt-${n}-body`
        })
      })
      try {
        const raw = await rawGet(url + '/raw')
        assert.equal(raw.status, 200)
        assert.equal(raw.body, 'attempt-1-body')
        assert.ok(!raw.rawHeaders.join('\n').includes('attempt-0'))
      } finally {
        await close()
      }
    })

    test('40001 on a write re-executes the handler', async () => {
      let runs = 0
      const { edge, url, close } = await setup({ writeFail: [true] }, {}, (app) => {
        app.post('/w', draft, async (request, reply) => {
          runs++
          await request.pressagio.query('SELECT 1')
          await request.pressagio.query('INSERT INTO t VALUES (1)')
          reply.code(201)
          return `ok-${request.pressagio.attempt}`
        })
      })
      try {
        const res = await fetch(url + '/w', { method: 'POST' })
        assert.equal(res.status, 201)
        assert.equal(await res.text(), 'ok-1')
        assert.equal(runs, 2)
        assert.equal(edge.count('INSERT INTO t VALUES (1)'), 2)
      } finally {
        await close()
      }
    })

    test('barrier retry aborts and re-runs before the external effect', async () => {
      const sent = []
      const { edge, url, close } = await setup({ barrier: ['retry'] }, {}, (app) => {
        app.post('/mail', draft, async (request) => {
          await request.pressagio.query('SELECT email FROM users')
          await request.pressagio.barrier()
          sent.push(request.pressagio.attempt)
          return 'sent'
        })
      })
      try {
        const res = await fetch(url + '/mail', { method: 'POST' })
        assert.equal(await res.text(), 'sent')
        assert.deepEqual(sent, [1])
        assert.equal(edge.count(BARRIER), 2)
      } finally {
        await close()
      }
    })

    test('after maxRetries it runs once without draft', async () => {
      const modes = []
      const { edge, url, close } = await setup({ commit: ['retry', 'retry'] }, { maxRetries: 1 }, (app) => {
        app.get('/m', draft, async (request) => {
          await request.pressagio.query('SELECT 1')
          modes.push(request.pressagio.draft)
          return 'final'
        })
      })
      try {
        const res = await fetch(url + '/m')
        assert.equal(await res.text(), 'final')
        assert.deepEqual(modes, [true, true, false])
        assert.equal(edge.count(DRAFT), 2)
      } finally {
        await close()
      }
    })

    test('handler error: verified, Fastify error response, connection released', async () => {
      const { edge, url, close } = await setup({}, {}, (app) => {
        app.get('/e', draft, async (request, reply) => {
          await request.pressagio.query('SELECT 1')
          reply.header('x-partial', 'should-not-leak')
          throw new Error('kaput')
        })
      })
      try {
        const res = await fetch(url + '/e')
        assert.equal(res.status, 500)
        assert.equal((await res.json()).message, 'kaput')
        assert.equal(res.headers.get('x-partial'), null)
        assert.equal(edge.count(COMMIT), 1)
        await until(() => edge.connections[0].releases.length === 1)
        assert.deepEqual(edge.connections[0].releases, [undefined])
      } finally {
        await close()
      }
    })

    test('client disconnect mid-handler: release waits for the attempt loop, then happens once', async () => {
      const g = gate()
      let entered = false
      let finished = false
      const { edge, url, close } = await setup({}, {}, (app) => {
        app.get('/slow', draft, async (request) => {
          await request.pressagio.query('SELECT 1')
          entered = true
          await g.promise
          await request.pressagio.query('SELECT 2')
          finished = true
          return 'late'
        })
      })
      try {
        const ac = new AbortController()
        const p = fetch(url + '/slow', { signal: ac.signal }).catch((e) => e)
        await until(() => entered)
        ac.abort()
        await p
        await tick(50)
        assert.deepEqual(edge.connections[0].releases, [], 'not released while the handler still runs')
        g.open()
        await until(() => edge.connections[0].releases.length === 1)
        assert.equal(finished, true)
        assert.deepEqual(edge.connections[0].releases, [undefined])
      } finally {
        await close()
      }
    })

    test('callback-style handler using reply.send works', async () => {
      const { url, close } = await setup({ commit: ['retry'] }, {}, (app) => {
        app.get('/cb', draft, (request, reply) => {
          request.pressagio.query('SELECT 1').then(() => {
            setTimeout(() => reply.code(202).send({ n: request.pressagio.attempt }), 5)
          })
        })
      })
      try {
        const res = await fetch(url + '/cb')
        assert.equal(res.status, 202)
        assert.deepEqual(await res.json(), { n: 1 })
      } finally {
        await close()
      }
    })

    test('non-draft routes never call pressagio_draft; empty seal sets no cookie', async () => {
      const { edge, url, close } = await setup({ seal: '' }, {}, (app) => {
        app.get('/plain', async (request) => {
          const { rows } = await request.pressagio.query('SELECT 1')
          return rows
        })
        app.get('/off', { config: { pressagio: { draft: false } } }, async (request) => {
          await request.pressagio.query('SELECT 2')
          return 'off'
        })
        app.get('/static', async () => 'no db')
      })
      try {
        const res = await fetch(url + '/plain', { headers: { cookie: '__Host-prs=p' } })
        assert.deepEqual(await res.json(), [{ n: 1 }])
        assert.deepEqual(res.headers.getSetCookie(), [])
        const off = await fetch(url + '/off')
        assert.equal(await off.text(), 'off')
        assert.deepEqual(edge.statements(), [OPEN, 'SELECT 1', SEAL, 'SELECT 2', SEAL])
        assert.ok(edge.log.every((e) => e.sid === 'sess1'))
        const s = await fetch(url + '/static')
        assert.equal(await s.text(), 'no db')
        assert.equal(edge.connections.length, 2, 'no connection for requests that do not query')
        await until(() => edge.connections.every((c) => c.releases.length === 1))
      } finally {
        await close()
      }
    })

    test('routes declared before the plugin loaded run without draft and are reported once', async () => {
      const edge = new FakeEdge()
      const reports = []
      const prs = createPressagio({ pool: edge.pool, sid: 's', onError: (err, phase) => reports.push([phase, err.message]) })
      const app = Fastify()
      app.register(prs.fastify) // deliberately not awaited
      app.get('/early', draft, async (request) => {
        await request.pressagio.query('SELECT 1')
        return 'early'
      })
      const url = await app.listen({ port: 0, host: '127.0.0.1' })
      try {
        for (let i = 0; i < 2; i++) assert.equal(await (await fetch(url + '/early')).text(), 'early')
        assert.equal(edge.count(DRAFT), 0)
        assert.equal(reports.length, 1)
        assert.equal(reports[0][0], 'fastify')
        assert.match(reports[0][1], /GET \/early .*await fastify\.register/)
      } finally {
        await app.close()
      }
    })

    test('global draft: true applies to routes without config', async () => {
      const { edge, url, close } = await setup({}, { draft: true }, (app) => {
        app.get('/g', async (request) => {
          await request.pressagio.query('SELECT 1')
          return 'g'
        })
      })
      try {
        const res = await fetch(url + '/g')
        assert.equal(await res.text(), 'g')
        assert.equal(edge.count(DRAFT), 1)
        assert.equal(edge.count(COMMIT), 1)
      } finally {
        await close()
      }
    })
  })
}
