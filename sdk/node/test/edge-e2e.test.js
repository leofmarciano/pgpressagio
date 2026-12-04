'use strict'

// Optional end-to-end checks of drafts and backpacks against real Edges.
// Needs the `kv` table of `pressagio-bench setup` and:
//   PRESSAGIO_TEST_URL   far Edge (drafts verified by a remote certifier), with backpack keys
//   PRESSAGIO_TEST_URL2  another Edge of the same Gate, with the same backpack keys
//   PRESSAGIO_TEST_GATE  the Gate (writes)
//   PRESSAGIO_TEST_METRICS2  metrics address of the second Edge (host:port)

const { test } = require('node:test')
const assert = require('node:assert/strict')
const http = require('node:http')

const far = process.env.PRESSAGIO_TEST_URL
const other = process.env.PRESSAGIO_TEST_URL2
const gate = process.env.PRESSAGIO_TEST_GATE
const metrics2 = process.env.PRESSAGIO_TEST_METRICS2
const skip = far && other && gate && metrics2 ? false : 'PRESSAGIO_TEST_URL/_URL2/_GATE/_METRICS2 not set'

const READ = 'SELECT ver FROM kv WHERE id = $1'

function scalar (res) {
  return Object.values(res.rows[0])[0]
}

function metric (name) {
  return new Promise((resolve, reject) => {
    http.get(`http://${metrics2}/metrics`, (res) => {
      let body = ''
      res.on('data', (c) => { body += c })
      res.on('end', () => {
        const line = body.split('\n').find((l) => l.startsWith(`pressagio_edge_${name} `))
        resolve(line ? Number(line.split(' ')[1]) : 0)
      })
    }).on('error', reject)
  })
}

async function withClient (url, fn) {
  const { Client } = require('pg')
  const c = new Client({ connectionString: url })
  await c.connect()
  try {
    return await fn(c)
  } finally {
    await c.end()
  }
}

test('draft: verified reads commit ok', { skip }, async () => {
  await withClient(far, async (c) => {
    const p = '/* prs_sid=e2e_a */ '
    assert.equal(scalar(await c.query(p + 'SELECT pressagio_draft()')), 'ok')
    const a = await c.query(p + READ, [11])
    const b = await c.query(p + READ, [11])
    assert.equal(a.rows[0].ver, b.rows[0].ver)
    assert.equal(scalar(await c.query(p + 'SELECT pressagio_commit()')), 'ok')
  })
})

test('draft: a write after a draft read fails verification (retry)', { skip }, async () => {
  await withClient(far, async (c) => {
    const p = '/* prs_sid=e2e_b */ '
    await c.query(p + READ, [12]) // warm
    assert.equal(scalar(await c.query(p + 'SELECT pressagio_draft()')), 'ok')
    await c.query(p + READ, [12])
    await withClient(gate, (g) => g.query('UPDATE kv SET ver = ver + 1 WHERE id = 12'))
    assert.equal(scalar(await c.query(p + 'SELECT pressagio_commit()')), 'retry')
  })
})

test('draft: the write barrier refuses a write after a stale draft', { skip }, async () => {
  await withClient(far, async (c) => {
    const p = '/* prs_sid=e2e_c */ '
    const before = await withClient(gate, (g) => g.query(READ, [14]))
    assert.equal(scalar(await c.query(p + 'SELECT pressagio_draft()')), 'ok')
    await c.query(p + READ, [13])
    await withClient(gate, (g) => g.query('UPDATE kv SET ver = ver + 1 WHERE id = 13'))
    await assert.rejects(
      c.query(p + 'UPDATE kv SET ver = ver + 1 WHERE id = 14'),
      (err) => err.code === '40001' && err.message.startsWith('pressagio: draft verification failed')
    )
    const after = await withClient(gate, (g) => g.query(READ, [14]))
    assert.equal(after.rows[0].ver, before.rows[0].ver, 'the write was not executed')
    // Draft mode ended: the same write now goes through.
    await c.query(p + 'UPDATE kv SET ver = ver + 1 WHERE id = 14')
  })
})

test('backpack: sealed on one Edge, served from memory on another', { skip }, async () => {
  const p = '/* prs_sid=e2e_bp */ '
  const cookie = await withClient(far, async (c) => {
    await c.query(p + READ, [15])
    await c.query(p + READ, [16])
    return scalar(await c.query(p + 'SELECT pressagio_seal()'))
  })
  assert.ok(cookie.length > 0, 'a backpack was sealed')
  const hits0 = await metric('backpack_hits')
  await withClient(other, async (c) => {
    assert.equal(scalar(await c.query(p + 'SELECT pressagio_open($1)', [cookie])), '2')
    const r = await c.query(p + READ, [15])
    const direct = await withClient(gate, (g) => g.query(READ, [15]))
    assert.equal(r.rows[0].ver, direct.rows[0].ver)
  })
  assert.equal(await metric('backpack_hits'), hits0 + 1)
  // Tampered: nothing imported.
  const bad = cookie.slice(0, 40) + (cookie[40] === 'A' ? 'B' : 'A') + cookie.slice(41)
  await withClient(other, async (c) => {
    assert.equal(scalar(await c.query(p + 'SELECT pressagio_open($1)', [bad])), '0')
  })
})

test('backpack: a stale backpack entry is never served', { skip }, async () => {
  const p = '/* prs_sid=e2e_stale */ '
  const cookie = await withClient(far, async (c) => {
    await c.query(p + READ, [17])
    return scalar(await c.query(p + 'SELECT pressagio_seal()'))
  })
  await withClient(gate, (g) => g.query('UPDATE kv SET ver = ver + 1 WHERE id = 17'))
  const hits0 = await metric('backpack_hits')
  await withClient(other, async (c) => {
    await c.query(p + 'SELECT pressagio_open($1)', [cookie])
    // Replay of the same cookie imports nothing new.
    await c.query(p + 'SELECT pressagio_open($1)', [cookie])
    const r = await c.query(p + READ, [17])
    const direct = await withClient(gate, (g) => g.query(READ, [17]))
    assert.equal(r.rows[0].ver, direct.rows[0].ver)
  })
  assert.equal(await metric('backpack_hits'), hits0, 'the stale entry was not served')
})
