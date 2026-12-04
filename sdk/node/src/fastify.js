'use strict'

const kCtx = Symbol('pressagio.fastify')
const kSeen = Symbol('pressagio.fastify.route-seen')

/**
 * A stand-in for the Fastify reply given to a draft handler. It records status,
 * headers and the payload instead of sending them; the SDK replays the winning
 * attempt on the real reply after verification. Everything it does not override
 * (reply.request, reply.log, decorators, ...) is forwarded to the real reply, and
 * decorators that call `this.send()` (e.g. view engines) are captured as well.
 */
function createReplyCapture (reply) {
  const state = {
    statusCode: undefined,
    headers: new Map(),
    removed: new Set(),
    sent: false,
    payload: undefined,
    redirect: null
  }
  let resolveSent
  const sentPromise = new Promise((resolve) => { resolveSent = resolve })
  const markSent = () => { state.sent = true; resolveSent() }
  let proxy
  const own = {
    code (c) { state.statusCode = c; return proxy },
    status (c) { state.statusCode = c; return proxy },
    header (k, v) {
      const key = String(k).toLowerCase()
      if (key === 'set-cookie' && state.headers.has(key)) {
        state.headers.set(key, [].concat(state.headers.get(key), v))
      } else {
        state.headers.set(key, v)
      }
      state.removed.delete(key)
      return proxy
    },
    headers (obj) {
      for (const k of Object.keys(obj)) own.header(k, obj[k])
      return proxy
    },
    getHeader (k) {
      const key = String(k).toLowerCase()
      if (state.headers.has(key)) return state.headers.get(key)
      if (state.removed.has(key)) return undefined
      return reply.getHeader(key)
    },
    getHeaders () {
      const out = { ...reply.getHeaders() }
      for (const k of state.removed) delete out[k]
      for (const [k, v] of state.headers) out[k] = v
      return out
    },
    hasHeader (k) { return own.getHeader(k) !== undefined },
    removeHeader (k) {
      const key = String(k).toLowerCase()
      state.headers.delete(key)
      state.removed.add(key)
      return proxy
    },
    type (ct) { return own.header('content-type', ct) },
    send (payload) {
      if (state.sent) return proxy
      state.payload = payload
      markSent()
      return proxy
    },
    redirect (...args) {
      if (state.sent) return proxy
      state.redirect = args
      markSent()
      return proxy
    },
    hijack () {
      throw new Error('pressagio: reply.hijack() is not supported in draft routes')
    },
    // `await reply` must not wait for the real response (only sent after verification).
    then (onFulfilled, onRejected) {
      return sentPromise.then(() => undefined).then(onFulfilled, onRejected)
    }
  }
  proxy = new Proxy(reply, {
    get (target, prop, receiver) {
      if (prop === 'statusCode') return state.statusCode ?? target.statusCode
      if (prop === 'sent') return state.sent
      if (Object.prototype.hasOwnProperty.call(own, prop)) return own[prop]
      return Reflect.get(target, prop, receiver)
    },
    set (target, prop, value) {
      if (prop === 'statusCode') { state.statusCode = value; return true }
      return Reflect.set(target, prop, value)
    }
  })

  function replay () {
    if (state.statusCode !== undefined) reply.code(state.statusCode)
    for (const k of state.removed) reply.removeHeader(k)
    for (const [k, v] of state.headers) {
      if (k === 'set-cookie' && Array.isArray(v)) for (const c of v) reply.header(k, c)
      else reply.header(k, v)
    }
    if (state.redirect) {
      reply.redirect(...state.redirect)
      return reply
    }
    reply.send(state.payload)
    return reply
  }

  return { proxy, state, sentPromise, replay }
}

function routeDraftSetting (config) {
  const cfg = config && config.pressagio
  if (cfg === false) return false
  if (cfg === true) return true
  if (cfg && typeof cfg === 'object' && cfg.draft !== undefined) return Boolean(cfg.draft)
  return undefined
}

function createFastifyPlugin (core) {
  const warned = new Set()

  function pressagioFastify (fastify, _opts, done) {
    fastify.decorateRequest('pressagio', null)

    fastify.addHook('onRequest', (request, reply, next) => {
      warnIfNotWrapped(request)
      const ctx = core.createContext(request, request.headers.cookie)
      request[kCtx] = ctx
      request.pressagio = ctx.session
      reply.raw.once('close', () => ctx.requestRelease())
      next()
    })

    fastify.addHook('onRoute', (routeOptions) => {
      routeOptions.config = Object.assign({}, routeOptions.config, { [kSeen]: true })
      const routeDraft = routeDraftSetting(routeOptions.config)
      if (routeDraft === false) return
      if (routeDraft === undefined && !core.draft) return
      const handler = routeOptions.handler
      if (typeof handler !== 'function' || handler[kCtx]) return
      const wrapped = function pressagioHandler (request, reply) {
        const ctx = request[kCtx]
        const draft = routeDraft !== undefined ? routeDraft : core.draftFor(request)
        if (!draft || !ctx) return handler.call(this, request, reply)
        return runDraft(this, handler, request, reply, ctx)
      }
      wrapped[kCtx] = true
      routeOptions.handler = wrapped
    })

    // Runs after the handler (and verification) and before any byte is written.
    fastify.addHook('onSend', async (request, reply, payload) => {
      const ctx = request[kCtx]
      if (ctx && ctx.used) {
        const cookies = await ctx.collectCookies()
        for (const c of cookies) reply.header('set-cookie', c)
      }
      return payload
    })

    fastify.addHook('onResponse', (request, reply, next) => {
      const ctx = request[kCtx]
      if (ctx) ctx.requestRelease()
      next()
    })

    done()
  }

  // Routes added before the plugin finished loading (e.g. `fastify.register(prs.fastify)`
  // without await, followed by route declarations) cannot be wrapped: they run without
  // draft mode. That is still correct, only slower, so it is reported once per route.
  function warnIfNotWrapped (request) {
    const cfg = request.routeOptions && request.routeOptions.config
    if (!cfg || cfg[kSeen] || request.is404) return
    const routeDraft = routeDraftSetting(cfg)
    if (routeDraft === false || (routeDraft === undefined && !core.draft)) return
    const key = `${request.method} ${request.routeOptions.url}`
    if (warned.has(key)) return
    warned.add(key)
    core.report(new Error(`route ${key} was registered before the pressagio plugin was loaded and runs without draft mode; use \`await fastify.register(prs.fastify)\` before declaring routes`), 'fastify')
  }

  // Equivalent of fastify-plugin: hooks apply to the whole instance, not an encapsulated child.
  pressagioFastify[Symbol.for('skip-override')] = true
  pressagioFastify[Symbol.for('fastify.display-name')] = '@pressagio/node'
  pressagioFastify[Symbol.for('plugin-meta')] = { name: '@pressagio/node', fastify: '>=4' }
  return pressagioFastify
}

async function runDraft (thisArg, handler, request, reply, ctx) {
  const capture = await ctx.run(true, async () => {
    const c = createReplyCapture(reply)
    const ret = handler.call(thisArg, request, c.proxy)
    if (ret && typeof ret.then === 'function') {
      const value = await ret
      if (!c.state.sent && value !== c.proxy && value !== reply) {
        // Async handler: the resolved value is the payload (as Fastify does).
        c.state.payload = value
        c.state.sent = true
      } else if (!c.state.sent) {
        await c.sentPromise
      }
    } else if (!c.state.sent) {
      // Callback-style handler: wait for reply.send().
      await c.sentPromise
    }
    return c
  })
  return capture.replay()
}

module.exports = { createFastifyPlugin, createReplyCapture }
