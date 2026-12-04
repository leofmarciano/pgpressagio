'use strict'

const { test } = require('node:test')
const assert = require('node:assert/strict')
const { createPressagio, RetrySignal, SID_PATTERN } = require('..')
const { FakeEdge, DRAFT, COMMIT, BARRIER, OPEN, SEAL } = require('./helpers/fake-edge')

const quiet = () => {}

test('every query carries the sid prefix; named statements are untouched', async () => {
  const edge = new FakeEdge()
  const prs = createPressagio({ pool: edge.pool, sid: 'user_42', onError: quiet })
  await prs.run(async (db) => {
    await db.query('SELECT 1')
    await db.query('SELECT $1::int', [2])
    await db.query({ text: 'SELECT $1::text', values: ['x'], rowMode: 'array' })
    await db.query({ name: 'by-id', text: 'SELECT * FROM t WHERE id = $1', values: [1] })
    const client = await db.getClient()
    await client.query('SELECT 3')
    await db.query('/* prs_sid=user_42 */ SELECT 4')
  }, { draft: true, cookieHeader: '__Host-prs=abc' })

  for (const e of edge.log) {
    if (e.name === 'by-id') {
      assert.equal(e.text, 'SELECT * FROM t WHERE id = $1')
    } else {
      assert.ok(e.text.startsWith('/* prs_sid=user_42 */ '), e.text)
      assert.ok(!e.statement.startsWith('/*'), 'prefix is not duplicated: ' + e.text)
    }
  }
  assert.deepEqual(edge.statements(), [
    OPEN, DRAFT, 'SELECT 1', 'SELECT $1::int', 'SELECT $1::text',
    'SELECT * FROM t WHERE id = $1', 'SELECT 3', 'SELECT 4', COMMIT, SEAL
  ])
  const cfg = edge.log.find((e) => e.statement === 'SELECT $1::text')
  assert.deepEqual(cfg.values, ['x'])
})

test('sid from a function: invalid values are hashed into the allowed alphabet', async () => {
  const edge = new FakeEdge()
  const prs = createPressagio({ pool: edge.pool, sid: (req) => req.user, onError: quiet })
  await prs.run((db) => db.query('SELECT 1'), { req: { user: 'user:42@example' } })
  const sid = edge.log[0].sid
  assert.ok(sid && SID_PATTERN.test(sid), String(sid))
  assert.equal(sid.length, 43)
})

test('default sid is a random id kept in the __Host-prs-sid cookie', async () => {
  const edge = new FakeEdge()
  const prs = createPressagio({ pool: edge.pool, onError: quiet })
  const r1 = await prs.run((db) => db.query('SELECT 1'))
  const sidCookie = r1.setCookies.find((c) => c.startsWith('__Host-prs-sid='))
  assert.ok(sidCookie)
  assert.match(sidCookie, /; Path=\/; HttpOnly; Secure; SameSite=Lax$/)
  const sid = sidCookie.split(';')[0].split('=')[1]
  assert.equal(edge.log[0].sid, sid)

  const r2 = await prs.run((db) => db.query('SELECT 2'), { cookieHeader: `__Host-prs-sid=${sid}` })
  assert.equal(r2.setCookies.length, 0, 'existing sid cookie is reused, not re-set')
  assert.ok(edge.log.every((e) => e.sid === sid))
})

test('one connection per request, released once, also when the handler throws', async () => {
  const edge = new FakeEdge()
  const prs = createPressagio({ pool: edge.pool, sid: 's', onError: quiet })
  await prs.run(async (db) => {
    await db.query('SELECT 1')
    await Promise.all([db.query('SELECT 2'), db.query('SELECT 3')])
  }, { draft: true })
  assert.equal(edge.connections.length, 1)
  assert.ok(edge.log.every((e) => e.conn === 1))
  assert.deepEqual(edge.connections[0].releases, [undefined])

  await assert.rejects(prs.run(async (db) => {
    await db.query('SELECT 1')
    throw new Error('boom')
  }, { draft: true }), /boom/)
  assert.equal(edge.connections.length, 2)
  assert.deepEqual(edge.connections[1].releases, [undefined])
  // the error was verified before propagating
  assert.equal(edge.log.filter((e) => e.conn === 2 && e.statement === COMMIT).length, 1)
})

test('a request that never queries never checks out a connection', async () => {
  const edge = new FakeEdge()
  const prs = createPressagio({ pool: edge.pool, sid: 's', onError: quiet })
  const { value } = await prs.run(() => 'nothing')
  assert.equal(value, 'nothing')
  assert.equal(edge.connections.length, 0)
})

test('non-draft runs never call pressagio_draft or pressagio_commit; barrier is local', async () => {
  const edge = new FakeEdge()
  const prs = createPressagio({ pool: edge.pool, sid: 's', onError: quiet })
  await prs.run(async (db) => {
    await db.query('SELECT 1')
    assert.equal(await db.barrier(), 'ok')
    assert.equal(db.draft, false)
  })
  assert.deepEqual(edge.statements(), ['SELECT 1', SEAL])
})

test('commit retry re-runs the handler from scratch; the final value wins', async () => {
  const edge = new FakeEdge({ commit: ['retry', 'ok'] })
  const retries = []
  const prs = createPressagio({ pool: edge.pool, sid: 's', onError: quiet, onRetry: (i) => retries.push(i) })
  let runs = 0
  const { value } = await prs.run(async (db, attempt) => {
    runs++
    await db.query('SELECT 1')
    return `attempt-${attempt.index}`
  }, { draft: true })
  assert.equal(runs, 2)
  assert.equal(value, 'attempt-1')
  assert.deepEqual(edge.statements(), [DRAFT, 'SELECT 1', COMMIT, DRAFT, 'SELECT 1', COMMIT, SEAL])
  assert.equal(retries.length, 1)
})

test('the 40001 draft error on a write triggers re-execution, even if the handler swallows it', async () => {
  const edge = new FakeEdge({ writeFail: [true] })
  const prs = createPressagio({ pool: edge.pool, sid: 's', onError: quiet })
  let runs = 0
  let afterWrite = 0
  const { value } = await prs.run(async (db) => {
    runs++
    await db.query('SELECT 1')
    try {
      await db.query('INSERT INTO t VALUES (1)')
    } catch (err) {
      assert.equal(err.code, '40001')
      // swallowing it must not let the attempt continue
    }
    afterWrite++
    await db.query('UPDATE t SET x = 1') // rejected locally in the aborted attempt
    return 'done'
  }, { draft: true })
  assert.equal(value, 'done')
  assert.equal(runs, 2)
  assert.equal(afterWrite, 2)
  // attempt 1: no commit (draft already ended by the Edge); the UPDATE never reached the Edge
  assert.deepEqual(edge.statements(), [
    DRAFT, 'SELECT 1', 'INSERT INTO t VALUES (1)',
    DRAFT, 'SELECT 1', 'INSERT INTO t VALUES (1)', 'UPDATE t SET x = 1', COMMIT, SEAL
  ])
})

test('barrier retry aborts the attempt (code after it does not run) and re-runs', async () => {
  const edge = new FakeEdge({ barrier: ['retry'] })
  const prs = createPressagio({ pool: edge.pool, sid: 's', onError: quiet })
  const effects = []
  const { value } = await prs.run(async (db, attempt) => {
    await db.query('SELECT 1')
    await db.barrier()
    effects.push(`email-${attempt.index}`)
    return attempt.index
  }, { draft: true })
  assert.equal(value, 1)
  assert.deepEqual(effects, ['email-1'])
  assert.deepEqual(edge.statements(), [
    DRAFT, 'SELECT 1', BARRIER,
    DRAFT, 'SELECT 1', BARRIER, COMMIT, SEAL
  ])
})

test('after maxRetries draft attempts fail, it runs once more without draft mode', async () => {
  const edge = new FakeEdge({ commit: ['retry', 'retry', 'retry'] })
  const prs = createPressagio({ pool: edge.pool, sid: 's', maxRetries: 2, onError: quiet })
  const seen = []
  const { value } = await prs.run(async (db, attempt) => {
    seen.push({ index: attempt.index, draft: db.draft })
    await db.query('SELECT 1')
    return attempt.index
  }, { draft: true })
  assert.equal(value, 3)
  assert.deepEqual(seen, [
    { index: 0, draft: true }, { index: 1, draft: true }, { index: 2, draft: true }, { index: 3, draft: false }
  ])
  assert.equal(edge.count(DRAFT), 3)
  assert.equal(edge.count(COMMIT), 3)
  const last = edge.log.filter((e) => e.statement === 'SELECT 1').at(-1)
  assert.equal(last.draft, false)
})

test('backpack: cookie is opened with its value, seal sets a __Host- cookie, empty seal sets none', async () => {
  const edge = new FakeEdge({ seal: 'bP_new-1' })
  const prs = createPressagio({ pool: edge.pool, sid: 's', onError: quiet })
  const r = await prs.run((db) => db.query('SELECT 1'), { draft: true, cookieHeader: 'a=1; __Host-prs=old_Value-9; b=2' })
  const open = edge.log.find((e) => e.statement === OPEN)
  assert.deepEqual(open.values, ['old_Value-9'])
  assert.equal(edge.log[0].statement, OPEN, 'open happens before anything else')
  assert.deepEqual(r.setCookies, ['__Host-prs=bP_new-1; Path=/; HttpOnly; Secure; SameSite=Lax'])

  const edge2 = new FakeEdge({ seal: '' })
  const prs2 = createPressagio({ pool: edge2.pool, sid: 's', onError: quiet })
  const r2 = await prs2.run((db) => db.query('SELECT 1'))
  assert.equal(edge2.count(OPEN), 0, 'no cookie, no open')
  assert.equal(edge2.count(SEAL), 1)
  assert.deepEqual(r2.setCookies, [])
})

test('backpack: false disables open and seal', async () => {
  const edge = new FakeEdge({ seal: 'x' })
  const prs = createPressagio({ pool: edge.pool, sid: 's', backpack: false, onError: quiet })
  const r = await prs.run((db) => db.query('SELECT 1'), { cookieHeader: '__Host-prs=abc' })
  assert.deepEqual(edge.statements(), ['SELECT 1'])
  assert.deepEqual(r.setCookies, [])
})

test('__Host- cookie names refuse insecure attributes', () => {
  const pool = new FakeEdge().pool
  assert.throws(() => createPressagio({ pool, backpack: { secure: false } }), /__Host-/)
  assert.doesNotThrow(() => createPressagio({ pool, backpack: { cookieName: 'prs', secure: false } }))
})

test('a handler error that was based on stale reads is re-executed', async () => {
  const edge = new FakeEdge({ commit: ['retry', 'ok'] })
  const prs = createPressagio({ pool: edge.pool, sid: 's', onError: quiet })
  const { value } = await prs.run(async (db, attempt) => {
    await db.query('SELECT 1')
    if (attempt.index === 0) throw new Error('not found (stale)')
    return 'found'
  }, { draft: true })
  assert.equal(value, 'found')
})

test('if commit fails (outcome unknown) nothing is returned and the connection is destroyed', async () => {
  const boom = new Error('connection terminated')
  const edge = new FakeEdge({ fail: (s) => (s === COMMIT ? boom : undefined) })
  const prs = createPressagio({ pool: edge.pool, sid: 's', onError: quiet })
  await assert.rejects(prs.run(async (db) => { await db.query('SELECT 1'); return 'speculative' }, { draft: true }), /connection terminated/)
  assert.deepEqual(edge.connections[0].releases, [boom])
})

test('RetrySignal is exported and identifiable', () => {
  const s = new RetrySignal('barrier')
  assert.equal(s.code, '40001')
  assert.ok(s instanceof Error)
})
