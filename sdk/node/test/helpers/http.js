'use strict'

const http = require('node:http')

/** Starts a node http server for `handler` on an ephemeral port. */
async function listen (handler) {
  const server = http.createServer(handler)
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const { port } = server.address()
  return {
    url: `http://127.0.0.1:${port}`,
    close: () => new Promise((resolve) => { server.closeAllConnections(); server.close(resolve) })
  }
}

/** Raw HTTP GET: returns every header line exactly as received plus the body. */
function rawGet (url, headers = {}) {
  return new Promise((resolve, reject) => {
    const req = http.get(url, { headers, agent: false }, (res) => {
      const chunks = []
      res.on('data', (c) => chunks.push(c))
      res.on('end', () => resolve({ status: res.statusCode, rawHeaders: res.rawHeaders, body: Buffer.concat(chunks).toString() }))
    })
    req.on('error', reject)
  })
}

/** A promise that can be opened from outside. */
function gate () {
  let open
  const p = new Promise((resolve) => { open = resolve })
  return { promise: p, open }
}

const tick = (ms = 30) => new Promise((resolve) => setTimeout(resolve, ms))

/** Waits until `cond()` is true (polling). */
async function until (cond, ms = 2000) {
  const end = Date.now() + ms
  while (!cond()) {
    if (Date.now() > end) throw new Error('timeout waiting for condition')
    await tick(5)
  }
}

module.exports = { listen, rawGet, gate, tick, until }
