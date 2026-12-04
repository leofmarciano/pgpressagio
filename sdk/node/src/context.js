'use strict'

const { AsyncLocalStorage } = require('node:async_hooks')
const { RetrySignal, isDraftVerificationError, isRetry } = require('./errors')
const { SID_PATTERN, normalizeSid, randomSid, sidPrefix, applyPrefix } = require('./sid')
const { isValidCookieValue } = require('./cookies')

/**
 * The attempt whose code is currently running. Lets the SDK attribute queries and
 * response writes to the attempt that issued them, so late async work of a discarded
 * attempt can neither reach the database nor the response.
 */
const attemptStorage = new AsyncLocalStorage()

function scalar (result, what) {
  const row = result && Array.isArray(result.rows) ? result.rows[0] : undefined
  if (row === undefined || row === null) throw new Error(`pressagio: ${what} returned no row`)
  const value = Array.isArray(row) ? row[0] : Object.values(row)[0]
  return value === null || value === undefined ? value : String(value)
}

/** Errors without a SQLSTATE come from the driver/socket, not the server: the connection is suspect. */
function isConnectionLevelError (err) {
  return !(err && typeof err.code === 'string' && /^[0-9A-Z]{5}$/.test(err.code))
}

class Attempt {
  constructor (ctx, index, draft) {
    this.ctx = ctx
    this.index = index
    this.draft = draft
    this.poisoned = false // a barrier/write verification failed: the attempt must be re-executed
    this.discarded = false // a newer attempt replaced this one
  }
}

/** The object handlers see as `req.pressagio` / `request.pressagio`. */
class Session {
  constructor (ctx) {
    this.query = (...args) => ctx.sessionQuery(args)
    this.barrier = () => ctx.barrier()
    this.getClient = () => ctx.getClient()
    Object.defineProperties(this, {
      sid: { get: () => ctx.sid, enumerable: true },
      draft: {
        get: () => { const a = ctx.currentAttempt(); return Boolean(a && a.draft && ctx.draftOpen) },
        enumerable: true
      },
      attempt: {
        get: () => { const a = ctx.currentAttempt(); return a ? a.index : 0 },
        enumerable: true
      }
    })
  }
}

/**
 * Per-HTTP-request state: one lazily checked-out connection, the sid, the backpack,
 * draft-mode bookkeeping and the attempt loop.
 */
class RequestContext {
  constructor (core, req, cookies) {
    this.core = core
    this.req = req
    this.cookies = cookies
    this.sid = null
    this.prefix = ''
    this.newSid = null
    this.raw = null
    this.client = null
    this.acquiring = null
    this.draftOpen = false
    this.broken = null
    this.released = false
    this.releaseRequested = false
    this.busy = 0
    this.attempt = null
    this.cookiesCollected = false
    this.session = new Session(this)
  }

  /** True once a connection was (or is being) checked out for this request. */
  get used () {
    return this.acquiring !== null
  }

  currentAttempt () {
    const a = attemptStorage.getStore()
    return a && a.ctx === this ? a : this.attempt
  }

  acquire () {
    if (!this.acquiring) this.acquiring = this.doAcquire()
    return this.acquiring
  }

  async doAcquire () {
    if (this.released) throw new Error('pressagio: the request context was already released')
    this.sid = await this.resolveSid()
    this.prefix = sidPrefix(this.sid)
    const raw = await this.core.pool.connect()
    if (this.released) {
      raw.release()
      throw new Error('pressagio: the request ended while a connection was being checked out')
    }
    this.raw = raw
    this.client = this.makeClientProxy(raw)
    const bp = this.core.backpack ? this.cookies[this.core.backpack.name] : undefined
    if (bp) {
      try {
        await this.internal('SELECT pressagio_open($1)', [bp])
      } catch (err) {
        // A backpack is only a cache warm-up; failing to open it never fails the request.
        this.core.report(err, 'open')
      }
    }
    return this.client
  }

  async resolveSid () {
    const opt = this.core.sid
    if (typeof opt === 'function') return normalizeSid(await opt(this.req))
    if (typeof opt === 'string') return normalizeSid(opt)
    if (opt === false || !this.core.sidCookie) return null
    const existing = this.cookies[this.core.sidCookie.name]
    if (existing && SID_PATTERN.test(existing)) return existing
    this.newSid = randomSid()
    return this.newSid
  }

  makeClientProxy (raw) {
    const ctx = this
    return new Proxy(raw, {
      get (target, prop) {
        if (prop === 'query') return (...args) => ctx.clientQuery(args)
        // The SDK owns the connection lifecycle; releasing it from a handler is a no-op.
        if (prop === 'release') return () => {}
        const v = Reflect.get(target, prop)
        return typeof v === 'function' ? v.bind(target) : v
      },
      set (target, prop, value) {
        return Reflect.set(target, prop, value)
      }
    })
  }

  async getClient () {
    this.guard(this.currentAttempt())
    return this.acquire()
  }

  async sessionQuery (args) {
    const attempt = this.currentAttempt()
    this.guard(attempt)
    await this.acquire()
    return this.clientQuery(args, attempt)
  }

  clientQuery (args, attempt = this.currentAttempt()) {
    args = args.slice()
    const cb = typeof args[args.length - 1] === 'function' ? args.pop() : null
    const first = args[0]
    if (first && typeof first.submit === 'function') {
      // Submittable (cursor/stream): pg returns it synchronously; errors surface on it.
      this.guard(attempt)
      args[0] = applyPrefix(this.prefix, first)
      return this.raw.query(...args)
    }
    const p = this.userQuery(args, attempt)
    if (cb) {
      p.then((r) => cb(null, r), (e) => cb(e))
      return undefined
    }
    return p
  }

  async userQuery (args, attempt) {
    this.guard(attempt)
    args[0] = applyPrefix(this.prefix, args[0])
    try {
      return await this.raw.query(...args)
    } catch (err) {
      if (isDraftVerificationError(err)) {
        // The statement was not executed and the Edge ended draft mode.
        this.draftOpen = false
        if (attempt) attempt.poisoned = true
        throw new RetrySignal('write', err)
      }
      if (isConnectionLevelError(err) && !this.broken) this.broken = err
      throw err
    }
  }

  guard (attempt) {
    if (this.released) throw new Error('pressagio: the request connection was already released')
    if (attempt && attempt.ctx === this && (attempt.poisoned || attempt.discarded)) {
      throw new RetrySignal(attempt.discarded ? 'attempt discarded' : 'attempt aborted')
    }
  }

  /** Runs an SDK statement (never guarded) and returns its single text value. */
  async internal (text, values) {
    try {
      const res = values === undefined
        ? await this.raw.query(this.prefix + text)
        : await this.raw.query(this.prefix + text, values)
      return scalar(res, text)
    } catch (err) {
      if (!isDraftVerificationError(err) && isConnectionLevelError(err) && !this.broken) this.broken = err
      throw err
    }
  }

  async enterDraft () {
    await this.acquire()
    const v = await this.internal('SELECT pressagio_draft()')
    if (v !== 'ok') throw new Error(`pressagio: unexpected pressagio_draft() result ${JSON.stringify(v)}`)
    this.draftOpen = true
  }

  /** Verifies and ends draft mode. Returns 'ok' or 'retry'; throws if the outcome is unknown. */
  async commit () {
    let v
    try {
      v = await this.internal('SELECT pressagio_commit()')
    } catch (err) {
      if (isDraftVerificationError(err)) {
        this.draftOpen = false
        return 'retry'
      }
      throw err
    }
    if (v !== 'ok' && v !== 'retry') throw new Error(`pressagio: unexpected pressagio_commit() result ${JSON.stringify(v)}`)
    this.draftOpen = false
    return v
  }

  /**
   * Verifies the speculative reads made so far. Resolves 'ok' (draft mode continues);
   * on 'retry' throws a RetrySignal so the SDK re-executes the handler.
   * Outside draft mode there is nothing to verify and it resolves 'ok' locally.
   */
  async barrier () {
    const attempt = this.currentAttempt()
    this.guard(attempt)
    if (!attempt || !attempt.draft || !this.draftOpen) return 'ok'
    let v
    try {
      v = await this.internal('SELECT pressagio_barrier()')
    } catch (err) {
      if (!isDraftVerificationError(err)) throw err
      v = 'retry'
    }
    if (v === 'ok') return 'ok'
    if (v === 'retry') {
      this.draftOpen = false
      attempt.poisoned = true
      throw new RetrySignal('barrier')
    }
    throw new Error(`pressagio: unexpected pressagio_barrier() result ${JSON.stringify(v)}`)
  }

  /**
   * The attempt loop. `runOnce(attempt)` executes the handler once and resolves with
   * whatever the integration needs to emit the response later; it must not emit anything.
   * Draft attempts: 1 + maxRetries; then one final attempt without draft mode.
   */
  async run (draftEnabled, runOnce) {
    this.busy++
    try {
      const { maxRetries } = this.core
      for (let n = 0; ; n++) {
        const draft = Boolean(draftEnabled) && n <= maxRetries
        const attempt = new Attempt(this, n, draft)
        this.attempt = attempt
        let outcome
        try {
          if (draft) await this.enterDraft()
          outcome = { ok: true, value: await attemptStorage.run(attempt, () => runOnce(attempt)) }
        } catch (error) {
          outcome = { ok: false, error }
        }

        let retry = attempt.poisoned || (!outcome.ok && isRetry(outcome.error))
        if (draft && this.draftOpen) {
          // Verify before anything (a response or an error) can leave the process.
          let verdict
          try {
            verdict = await this.commit()
          } catch (err) {
            if (!this.broken) this.broken = err
            throw err
          }
          if (verdict === 'retry') retry = true
        }

        if (!retry) {
          if (outcome.ok) return outcome.value
          throw outcome.error
        }
        if (!draft) {
          // Cannot happen with a well-behaved Edge: nothing is speculative outside draft mode.
          throw outcome.ok ? new RetrySignal('retry outside draft mode') : outcome.error
        }
        attempt.discarded = true
        this.core.notifyRetry({ attempt: n, nextDraft: n + 1 <= maxRetries, sid: this.sid })
      }
    } finally {
      this.busy--
      if (this.busy === 0 && this.releaseRequested) this.release()
    }
  }

  /**
   * Seals the backpack and returns the Set-Cookie values to add to the response
   * (the backpack cookie, and the sid cookie when a new sid was generated).
   */
  async collectCookies () {
    if (this.cookiesCollected) return []
    this.cookiesCollected = true
    const out = []
    if (this.acquiring) {
      try { await this.acquiring } catch { /* surfaced to the handler already */ }
    }
    if (this.newSid && this.core.sidCookie) out.push(this.core.sidCookie.serialize(this.newSid))
    if (this.core.backpack && this.raw && !this.released && !this.broken && !this.draftOpen) {
      try {
        const v = await this.internal('SELECT pressagio_seal()')
        if (v) {
          if (isValidCookieValue(v)) out.push(this.core.backpack.serialize(v))
          else this.core.report(new Error('pressagio: pressagio_seal() returned a value that is not a valid cookie value'), 'seal')
        }
      } catch (err) {
        this.core.report(err, 'seal')
      }
    }
    return out
  }

  /** Releases the connection now, or as soon as the attempt loop finishes. */
  requestRelease () {
    this.releaseRequested = true
    if (this.busy === 0) this.release()
  }

  release () {
    if (this.released) return
    this.released = true
    if (!this.raw) return
    let err = this.broken || undefined
    if (!err && this.draftOpen) err = new Error('pressagio: connection released while still in draft mode')
    try {
      this.raw.release(err)
    } catch (e) {
      this.core.report(e, 'release')
    }
  }
}

module.exports = { RequestContext, Session, Attempt, attemptStorage, isRetry }
