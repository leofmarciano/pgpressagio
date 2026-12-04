'use strict'

const { RequestContext } = require('./context')
const { parseCookies, cookieSpec } = require('./cookies')
const { createExpress } = require('./express')
const { createFastifyPlugin } = require('./fastify')

function defaultReport (err, phase) {
  process.emitWarning(`pressagio ${phase}: ${err && err.message ? err.message : String(err)}`, {
    code: 'PRESSAGIO_' + String(phase).toUpperCase()
  })
}

/**
 * Creates a Pressagio integration bound to a pg.Pool-like object.
 *
 * @param {object} options
 * @param {{ connect(): Promise<object> }} options.pool  pg.Pool (or compatible) pointing at the Edge.
 * @param {boolean|((req) => boolean)} [options.draft=false]  Default draft setting for routes that do not set it.
 * @param {boolean|object} [options.backpack=true]  Backpack cookie: false to disable, or
 *   { cookieName = '__Host-prs', maxAge, sameSite = 'Lax', secure = true, path = '/', domain }.
 * @param {number} [options.maxRetries=3]  Draft re-executions after the first attempt; then one run without draft.
 * @param {string|false|((req) => string|null|Promise<string|null>)} [options.sid]  Session id. Default: random id kept
 *   in the `sidCookie` cookie. Values outside [A-Za-z0-9_-]{1,64} are hashed (SHA-256, base64url).
 * @param {boolean|object} [options.sidCookie=true]  Cookie for the default sid ({ cookieName = '__Host-prs-sid', ... }).
 * @param {(err: Error, phase: string) => void} [options.onError]  Non-fatal errors (open/seal/late handler errors).
 * @param {(info: object) => void} [options.onRetry]  Called each time an attempt is discarded.
 */
function createPressagio (options = {}) {
  const {
    pool,
    draft = false,
    backpack = true,
    maxRetries = 3,
    sid,
    sidCookie = true,
    onError = defaultReport,
    onRetry
  } = options
  if (!pool || typeof pool.connect !== 'function') {
    throw new TypeError('pressagio: options.pool must be a pg.Pool-like object with connect()')
  }
  if (!Number.isInteger(maxRetries) || maxRetries < 0) {
    throw new TypeError('pressagio: options.maxRetries must be a non-negative integer')
  }
  if (typeof draft !== 'boolean' && typeof draft !== 'function') {
    throw new TypeError('pressagio: options.draft must be a boolean or a function (req) => boolean')
  }
  if (sid !== undefined && sid !== false && typeof sid !== 'string' && typeof sid !== 'function') {
    throw new TypeError('pressagio: options.sid must be a string, false or a function (req) => string')
  }

  const core = {
    pool,
    draft,
    maxRetries,
    sid,
    backpack: cookieSpec(backpack, '__Host-prs', 'backpack'),
    sidCookie: sid === undefined ? cookieSpec(sidCookie, '__Host-prs-sid', 'sidCookie') : null,
    draftFor (req) {
      return typeof draft === 'function' ? Boolean(draft(req)) : draft
    },
    report (err, phase) {
      try { onError(err, phase) } catch { /* never let reporting break a request */ }
    },
    notifyRetry (info) {
      if (onRetry) {
        try { onRetry(info) } catch { /* ignore */ }
      }
    },
    createContext (req, cookieHeader) {
      return new RequestContext(core, req, parseCookies(cookieHeader))
    }
  }

  const express = createExpress(core)
  const fastify = createFastifyPlugin(core)

  return {
    /**
     * Framework-agnostic entry point. Runs `fn(session, attempt)` with the full protocol
     * (checkout, open, draft, commit, retries, seal, release). `fn` must not emit any
     * response itself: return a value and send it after `run` resolves.
     * Resolves to { value, setCookies } where setCookies are Set-Cookie header values.
     */
    async run (fn, opts = {}) {
      const ctx = core.createContext(opts.req ?? null, opts.cookieHeader)
      const useDraft = opts.draft !== undefined ? Boolean(opts.draft) : core.draftFor(opts.req ?? null)
      try {
        const value = await ctx.run(useDraft, (attempt) => fn(ctx.session, attempt))
        const setCookies = await ctx.collectCookies()
        return { value, setCookies }
      } finally {
        ctx.requestRelease()
      }
    },
    /** Express middleware: `app.use(prs.express())`. Exposes `req.pressagio` on every request. */
    express: express.middleware,
    /** Express route wrapper with re-execution: `prs.route(handler, { draft })`. */
    route: express.route,
    /** Shorthand for `prs.route(handler, { draft: true })`. */
    draft: (handler) => express.route(handler, { draft: true }),
    /** Fastify plugin: `await fastify.register(prs.fastify)`. */
    fastify
  }
}

module.exports = { createPressagio }
