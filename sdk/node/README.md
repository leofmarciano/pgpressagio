# @pressagio/node

Usage guide for the Node.js SDK of [Pressagio](../../), a strictly consistent PostgreSQL result
cache, for developers of Express and Fastify applications. The application keeps using the
ordinary `pg` driver, pointed at the Pressagio Edge (which speaks the PostgreSQL wire protocol).
This package adds the HTTP integration that two features need:

- Draft mode: reads may be answered speculatively from the cache. Before any
  response leaves the process, the reads are verified in one round trip. If one was
  stale, the request handler is re-executed from scratch and the client never sees the
  stale attempt.
- Backpack: cached results that the previous request of the same user sealed are
  carried in a cookie and imported at the start of the next request.

It also marks every query with the end-user session (`/* prs_sid=<sid> */`).

Requires Node.js >= 20. License: Apache-2.0.

```sh
npm install @pressagio/node pg
```

## Express (4 and 5)

```js
const { createPressagio } = require('@pressagio/node')
const prs = createPressagio({ pool: new pg.Pool({ connectionString: EDGE_URL }) })

app.use(prs.express())                                   // 1. req.pressagio on every request
app.get('/feed', prs.draft(async (req, res) => {         // 2. draft + re-execution for this route
  const { rows } = await req.pressagio.query('SELECT * FROM posts WHERE author = $1', [req.user.id])
  res.json(rows)
}))
```

- `prs.draft(handler)` is the same as `prs.route(handler, { draft: true })`.
  `prs.route(handler)` uses the global `draft` option.
- Routes that are not wrapped still get `req.pressagio` (sid marking, one connection,
  backpack) but never run in draft mode. Express cannot re-run a middleware chain, so
  re-execution is only possible for the wrapped handler.

### How nothing goes out before verification

The middleware intercepts
`writeHead`, `write`, `end` and `flushHeaders` on the response object. A wrapped route
holds the response in memory: status, headers and body chunks. That covers `res.send`,
`res.json`, `res.redirect`, `res.render` and piped streams. When the handler has finished
(it ended the response and its promise has settled), the SDK runs
`SELECT pressagio_commit()`:

- `ok`: the backpack is sealed, `Set-Cookie` is added and the held response is written
  to the socket.
- `retry`: status, headers (including cookies the handler set) and `res.locals` go back
  to their state before the handler ran. The held body is discarded and the handler runs
  again.

Any write that a discarded attempt makes later (for example from a timer) is dropped.
If the handler throws or calls `next(err)`, the reads are verified before the error is
passed on, so an error based on stale reads is also re-executed. Unwrapped routes
hold the response only when the request queried the database before responding. The
backpack cookie must be added before the headers go out.

## Fastify (4 and 5)

```js
await fastify.register(prs.fastify)                      // 1. register BEFORE declaring routes
fastify.get('/feed', { config: { pressagio: { draft: true } } }, async (request) => {  // 2. opt-in
  const { rows } = await request.pressagio.query('SELECT * FROM posts')
  return rows
})
```

- Route config: `{ pressagio: { draft: true } }` (or `pressagio: true`) opts in.
  `{ draft: false }` or `pressagio: false` opts out. Without config, the global `draft`
  option applies.
- The plugin wraps route handlers in an `onRoute` hook, so it must be loaded before the
  routes are declared. Use `await fastify.register(prs.fastify)`. Routes that existed
  before the plugin loaded run without draft mode. That is correct but slower, and it is
  reported once per route through `onError`.

### How nothing goes out before verification

In a draft route the handler receives a stand-in for `reply`. It records
`code`/`status`, `header`/`headers`/`removeHeader`/`type`, `send` and `redirect`, and
everything else is forwarded to the real reply. `await reply` resolves when the stand-in
was sent. After `pressagio_commit()` returns `ok`, the SDK applies the recorded state to
the real reply and sends it. The backpack is sealed in an `onSend` hook, which runs
before any byte is written. On `retry` the recorded state is discarded and the handler
runs again. Return values, `reply.send()` and callback-style handlers are all supported.

## Protocol semantics

The Edge intercepts these statements. They never reach the database, and each returns
one row with one text column:

| Statement | Result | Meaning |
|---|---|---|
| `SELECT pressagio_draft()` | `ok` | Enter draft mode on this connection. |
| `SELECT pressagio_barrier()` | `ok` / `retry` | Verify the speculative reads so far. On `ok`, draft continues. On `retry`, draft ends. |
| `SELECT pressagio_commit()` | `ok` / `retry` | Verify and end draft mode. Called before the response is sent. |
| `SELECT pressagio_open($1)` | count | Import the backpack from the cookie value. |
| `SELECT pressagio_seal()` | text | The new backpack (base64url, may be `''`). |

A write sent while unverified speculative reads exist is an implicit barrier. If
verification fails, the Edge answers with SQLSTATE `40001` and a message starting with
`pressagio: draft verification failed`. The statement was not executed and draft mode
has ended. The SDK treats this like `retry`.

What the SDK does for every request:

1. On the first query, it checks out one client from the pool. A request that never
   queries never checks one out. Every query of the request goes through this client.
2. It prefixes every query with `/* prs_sid=<sid> */ `, including `pressagio_open` and
   `pressagio_seal`.
3. If the backpack cookie is present, it runs `SELECT pressagio_open($1)` with the cookie
   value. A failure here is reported and ignored.
4. On a draft route: `pressagio_draft()` → handler → `pressagio_commit()`. On `retry`, a
   failed barrier or the `40001` draft error, it re-executes the handler from scratch.
   That allows up to `maxRetries` re-executions, followed by one last run without
   draft mode, which is always correct.
5. It seals the backpack and sets the cookie, skipping it when `seal` returns `''`.
6. It always releases the client: after the response closed and the attempt loop ended,
   including when the handler throws or the client disconnects. The client is destroyed
   instead of being returned to the pool (`release(err)`) if its draft state is unknown
   (for example, `pressagio_commit()` failed) or a connection-level error occurred.

Abort semantics: once a barrier or a write verification fails, the current attempt is
marked aborted. Every further query or `barrier()` of that attempt throws a `RetrySignal`,
even if the handler swallowed the first error. The SDK re-executes no matter what the
handler did with the error. Late async work of a discarded attempt cannot reach the
database or the response, because attempts are tracked with `AsyncLocalStorage`.

### External side effects

Call `await req.pressagio.barrier()` (or `request.pressagio.barrier()`) right before an
external effect such as an e-mail or a third-party API call:

```js
await req.pressagio.barrier()   // throws RetrySignal on 'retry': the SDK re-runs the handler
await sendEmail(user.email)
```

Do not catch `RetrySignal`. If you do, rethrow it: `if (err.name === 'PressagioRetrySignal') throw err`.
Outside draft mode, `barrier()` resolves `'ok'` without a round trip.

## API

```js
const prs = createPressagio({
  pool,              // required: pg.Pool-like ({ connect() } → client with query()/release(err?))
  draft = false,     // default for routes without their own setting: boolean | (req) => boolean
  backpack = true,   // false | true | { cookieName = '__Host-prs', maxAge, sameSite = 'Lax', secure = true, path = '/', domain }
  maxRetries = 3,    // draft re-executions after the first attempt; then one run without draft
  sid,               // undefined (default cookie) | false (no marking) | string | (req) => string | Promise<string>
  sidCookie = true,  // cookie for the default sid: { cookieName = '__Host-prs-sid', ... }
  onError,           // (err, phase) => void, for non-fatal errors (open, seal, late handler errors). Default: process.emitWarning
  onRetry,           // (info) => void, called when an attempt is discarded
})
```

- `prs.express()`: Express middleware.
- `prs.route(handler, { draft? })` / `prs.draft(handler)`: Express route wrappers.
- `prs.fastify`: Fastify plugin.
- `prs.run(fn, { draft?, cookieHeader?, req? })`: framework-agnostic core. It runs
  `fn(session, attempt)` with the full protocol and resolves to `{ value, setCookies }`.
  `fn` must not emit anything itself: send `value` after `run` resolves, with
  `setCookies` as `Set-Cookie` headers.
- The session object (`req.pressagio`, `request.pressagio`, the first argument of the
  `run` callback):
  - `query(text, values)` / `query({ text, values, ... })`: same results as `pg`;
    a node-style callback is also accepted.
  - `barrier()`
  - `getClient()`: resolves to the request's client. It is wrapped so its queries are
    prefixed, and its `release()` is a no-op.
  - `sid`
  - `draft`: true while this attempt is in draft mode.
  - `attempt`: 0-based attempt index.
- Exports: `createPressagio`, `RetrySignal`, `isDraftVerificationError`, `DRAFT_ERROR_PREFIX`,
  `SID_PATTERN`, `normalizeSid`.

### Session id

By default, the SDK generates a random id (128 bits, base64url) and keeps
it in the `__Host-prs-sid` cookie (`HttpOnly; Secure; Path=/; SameSite=Lax`). If you pass
`sid: (req) => ...`, values that match `[A-Za-z0-9_-]{1,64}` are used as they are. Any
other value (for example `user:42`) is mapped to its SHA-256 digest in base64url (43 chars).

### Cookies

The backpack cookie is `__Host-prs=<value>; Path=/; HttpOnly; Secure; SameSite=Lax`
and its value is opaque. The `__Host-` prefix requires `Secure`, `Path=/` and no `Domain`,
and the SDK refuses options that would break it. Browsers do not store `Secure` cookies
received over plain HTTP, except on `localhost` in most browsers. For plain-HTTP setups,
use a different name with `secure: false`, for example `{ cookieName: 'prs', secure: false }`.

## Limitations

- Named prepared statements (`{ name, text }`) are sent without the sid comment. `pg`
  caches statement text per connection and name, and pooled connections serve many
  sessions, so a per-session prefix would make `pg` reject the reuse. Use unnamed queries
  on paths where session marking matters.
- Cursors and streams (`pg-cursor`, `pg-query-stream`) get the prefix, but their errors
  are not inspected. A `40001` draft error on them is not converted into a retry.
- Draft responses are fully buffered in memory, both in Express and in Fastify. Do not use
  draft mode for very large or streaming responses (SSE, file downloads).
- Express: only handlers wrapped with `prs.route` / `prs.draft` can be re-executed.
  Middleware that runs before the wrapper runs once, so keep speculative reads inside the
  wrapped handler. `res.locals` is restored with a shallow copy.
- Fastify: in draft routes, do not write to `reply.raw` or call `reply.hijack()`. The raw
  socket bypasses the stand-in reply, and the SDK throws on `hijack()`.
- All database work of a request must finish before its response completes. The client
  is released when the response closes.
- Transactions are not managed. A handler that opens one must close it within the same
  attempt.

## Tests

```sh
npm test                                            # fake Edge, real Express 4/5 and Fastify 4/5 servers
PRESSAGIO_TEST_URL=postgres://... npm test          # also runs the optional test against a live Edge
```
