'use strict'

const { attemptStorage, isRetry } = require('./context')

const kState = Symbol('pressagio.express')

/**
 * Holds an Express/Node response in memory so nothing reaches the socket before
 * verification. Interception happens on the response instance (writeHead/write/end/
 * flushHeaders), so it works for res.send/json/redirect/sendStatus/render and piped
 * streams alike, on Express 4 and 5.
 *
 * Modes:
 *  - undecided: nothing written yet;
 *  - hold: everything is buffered until finalize() (draft routes always; other routes
 *    when the request touched the database before responding, so the backpack can be
 *    sealed into a cookie before the headers go out);
 *  - pass: plain pass-through (the request never used the database before responding).
 */
class ResponseHold {
  constructor (res, ctx, core) {
    this.res = res
    this.ctx = ctx
    this.core = core
    this.mode = 'undecided'
    this.controlled = false
    this.onEnd = null
    this.finalizing = null
    this.clear()
    const orig = {
      writeHead: res.writeHead,
      write: res.write,
      end: res.end,
      flushHeaders: res.flushHeaders
    }
    this.orig = orig
    const self = this
    res.writeHead = function pressagioWriteHead (...args) {
      if (self.isStale()) return this
      if (!self.holding()) return orig.writeHead.apply(this, args)
      self.holdWriteHead(args)
      return this
    }
    res.write = function pressagioWrite (chunk, encoding, cb) {
      if (typeof encoding === 'function') { cb = encoding; encoding = undefined }
      if (self.isStale()) { if (cb) process.nextTick(cb); return true }
      if (!self.holding()) return cb ? orig.write.call(this, chunk, encoding, cb) : orig.write.call(this, chunk, encoding)
      if (!self.ended && chunk !== undefined && chunk !== null) self.chunks.push({ chunk, encoding })
      if (cb) process.nextTick(cb)
      return true
    }
    res.end = function pressagioEnd (chunk, encoding, cb) {
      if (typeof chunk === 'function') { cb = chunk; chunk = undefined; encoding = undefined }
      if (typeof encoding === 'function') { cb = encoding; encoding = undefined }
      if (self.isStale()) return this
      if (!self.holding()) return orig.end.call(this, chunk, encoding, cb)
      if (self.ended) return this
      self.ended = true
      if (chunk !== undefined && chunk !== null) self.endChunk = { chunk, encoding }
      if (cb) self.endCallbacks.push(cb)
      if (self.controlled) {
        if (self.onEnd) self.onEnd()
      } else {
        self.finalize()
      }
      return this
    }
    res.flushHeaders = function pressagioFlushHeaders () {
      if (self.isStale() || self.holding()) return undefined
      return orig.flushHeaders.call(this)
    }
  }

  clear () {
    this.chunks = []
    this.endChunk = undefined
    this.ended = false
    this.endCallbacks = []
  }

  holding () {
    if (this.mode === 'undecided') this.mode = (this.controlled || this.ctx.used) ? 'hold' : 'pass'
    return this.mode === 'hold'
  }

  /** Writes coming from a discarded attempt are dropped. */
  isStale () {
    const a = attemptStorage.getStore()
    return Boolean(a && a.ctx === this.ctx && a.discarded)
  }

  holdWriteHead (args) {
    if (this.ended) return
    const res = this.res
    let [status, reason, headers] = args
    if (typeof reason !== 'string') { headers = reason; reason = undefined }
    if (status !== undefined) res.statusCode = status
    if (reason) res.statusMessage = reason
    if (!headers) return
    if (Array.isArray(headers)) {
      const pairs = Array.isArray(headers[0]) ? headers : []
      if (!pairs.length) for (let i = 0; i + 1 < headers.length; i += 2) pairs.push([headers[i], headers[i + 1]])
      const merged = new Map()
      for (const [k, v] of pairs) {
        const key = String(k).toLowerCase()
        merged.set(key, merged.has(key) ? [].concat(merged.get(key), v) : v)
      }
      for (const [k, v] of merged) res.setHeader(k, v)
    } else {
      for (const k of Object.keys(headers)) res.setHeader(k, headers[k])
    }
  }

  snapshot () {
    const res = this.res
    return {
      statusCode: res.statusCode,
      statusMessage: res.statusMessage,
      headers: res.getHeaders(),
      locals: res.locals && typeof res.locals === 'object' ? { ...res.locals } : undefined
    }
  }

  /** Throws away everything an attempt did to the response. */
  reset (snap) {
    const res = this.res
    this.clear()
    res.statusCode = snap.statusCode
    res.statusMessage = snap.statusMessage
    for (const name of res.getHeaderNames()) res.removeHeader(name)
    for (const [k, v] of Object.entries(snap.headers)) res.setHeader(k, v)
    if (snap.locals && res.locals && typeof res.locals === 'object') {
      for (const k of Object.keys(res.locals)) delete res.locals[k]
      Object.assign(res.locals, snap.locals)
    }
  }

  /** Seals the backpack, adds the cookies, then emits the held response. */
  finalize () {
    if (this.finalizing) return this.finalizing
    this.finalizing = (async () => {
      let cookies = []
      try {
        cookies = await this.ctx.collectCookies()
      } catch (err) {
        this.core.report(err, 'seal')
      }
      const res = this.res
      this.mode = 'pass'
      if (cookies.length && !res.headersSent) {
        const prev = res.getHeader('set-cookie')
        const list = prev === undefined ? [] : [].concat(prev)
        res.setHeader('set-cookie', list.concat(cookies))
      }
      for (const { chunk, encoding } of this.chunks) this.orig.write.call(res, chunk, encoding)
      const cbs = this.endCallbacks
      const done = cbs.length ? () => { for (const cb of cbs) cb() } : undefined
      if (this.endChunk) this.orig.end.call(res, this.endChunk.chunk, this.endChunk.encoding, done)
      else this.orig.end.call(res, done)
    })()
    return this.finalizing
  }
}

function attach (core, req, res) {
  if (req[kState]) return req[kState]
  const ctx = core.createContext(req, req.headers && req.headers.cookie)
  const hold = new ResponseHold(res, ctx, core)
  const state = { ctx, hold }
  req[kState] = state
  req.pressagio = ctx.session
  res.once('close', () => ctx.requestRelease())
  return state
}

/**
 * Runs the handler once. Resolves when the handler has both produced its response
 * (res.end, held) or called next(), and settled its returned promise (if any).
 */
function runOnce (handler, req, res, hold, attempt) {
  return new Promise((resolve, reject) => {
    let signal = null
    let handlerSettled = false
    let settled = false
    const finish = () => {
      if (settled || !signal || !handlerSettled) return
      settled = true
      if (signal.kind === 'error') reject(signal.error)
      else resolve(signal)
    }
    const fail = (err) => {
      if (settled) return
      if (signal && signal.kind === 'end' && !isRetry(err)) {
        // Error after the response was produced: keep the response, report the error.
        signal.lateError = err
        handlerSettled = true
        finish()
        return
      }
      settled = true
      reject(err)
    }
    hold.onEnd = () => {
      if (!signal) signal = { kind: 'end' }
      finish()
    }
    const next = (arg) => {
      if (attempt.discarded || settled || signal) return
      signal = (arg === undefined || arg === null || arg === 'route' || arg === 'router')
        ? { kind: 'next', arg: arg === null ? undefined : arg }
        : { kind: 'error', error: arg }
      finish()
    }
    let ret
    try {
      ret = handler(req, res, next)
    } catch (err) {
      fail(err)
      return
    }
    if (ret && typeof ret.then === 'function') {
      ret.then(() => { handlerSettled = true; finish() }, fail)
    } else {
      handlerSettled = true
      finish()
    }
  })
}

function createExpress (core) {
  function middleware () {
    return function pressagioMiddleware (req, res, next) {
      attach(core, req, res)
      next()
    }
  }

  function route (handler, opts = {}) {
    if (typeof handler !== 'function') throw new TypeError('pressagio: route(handler) expects a function')
    const routeDraft = opts.draft
    return function pressagioRoute (req, res, next) {
      const { ctx, hold } = attach(core, req, res)
      const draft = routeDraft !== undefined ? Boolean(routeDraft) : core.draftFor(req)
      if (hold.mode === 'pass' || res.headersSent) {
        // Something already streamed the response out: re-execution is impossible.
        next(new Error('pressagio: the response was already started before the pressagio route ran'))
        return
      }
      hold.mode = 'hold'
      hold.controlled = true
      const snap = hold.snapshot()
      ctx.run(draft, (attempt) => {
        if (attempt.index > 0) hold.reset(snap)
        return runOnce(handler, req, res, hold, attempt)
      }).then((signal) => {
        hold.controlled = false
        hold.onEnd = null
        if (signal.kind === 'end') {
          hold.finalize()
          if (signal.lateError) core.report(signal.lateError, 'handler')
        } else {
          next(signal.arg)
        }
      }, (err) => {
        hold.controlled = false
        hold.onEnd = null
        // Never emit what the failed attempt produced; let Express error handling respond.
        hold.reset(snap)
        next(err)
      })
    }
  }

  return { middleware, route }
}

module.exports = { createExpress, ResponseHold }
