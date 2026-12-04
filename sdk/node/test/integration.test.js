'use strict'

// Optional: runs only when PRESSAGIO_TEST_URL points at a running Edge (postgres:// URL).
//   PRESSAGIO_TEST_URL=postgres://user:pass@127.0.0.1:6432/db npm test

const { test } = require('node:test')
const assert = require('node:assert/strict')

const url = process.env.PRESSAGIO_TEST_URL
const skip = url ? false : 'PRESSAGIO_TEST_URL is not set'

test('Edge integration: draft, a SELECT in draft mode, commit', { skip }, async () => {
  const { Pool } = require('pg')
  const pool = new Pool({ connectionString: url, max: 2 })
  try {
    const client = await pool.connect()
    try {
      const prefix = '/* prs_sid=sdk_node_test */ '
      const draft = await client.query(prefix + 'SELECT pressagio_draft()')
      assert.equal(Object.values(draft.rows[0])[0], 'ok')

      const sel = await client.query(prefix + 'SELECT 1::int AS one')
      assert.equal(sel.rows[0].one, 1)

      const commit = await client.query(prefix + 'SELECT pressagio_commit()')
      assert.ok(['ok', 'retry'].includes(Object.values(commit.rows[0])[0]))
    } finally {
      client.release()
    }

    // Same flow through the SDK.
    const { createPressagio } = require('..')
    const prs = createPressagio({ pool, sid: 'sdk_node_test', backpack: false })
    const { value } = await prs.run(async (db) => (await db.query('SELECT 2::int AS two')).rows[0].two, { draft: true })
    assert.equal(value, 2)
  } finally {
    await pool.end()
  }
})
