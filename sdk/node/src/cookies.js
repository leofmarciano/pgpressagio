'use strict'

const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/
// RFC 6265 cookie-octet
const COOKIE_VALUE = /^[\x21\x23-\x2B\x2D-\x3A\x3C-\x5B\x5D-\x7E]*$/

/** Parses a Cookie request header into a plain object (first occurrence of a name wins). */
function parseCookies (header) {
  const out = Object.create(null)
  if (typeof header !== 'string' || header === '') return out
  for (const part of header.split(';')) {
    const eq = part.indexOf('=')
    if (eq <= 0) continue
    const name = part.slice(0, eq).trim()
    if (!name || name in out) continue
    let value = part.slice(eq + 1).trim()
    if (value.length >= 2 && value.startsWith('"') && value.endsWith('"')) value = value.slice(1, -1)
    out[name] = value
  }
  return out
}

/**
 * Builds a cookie spec from `true | false | { cookieName, secure, path, sameSite, maxAge, domain }`.
 * Returns null when disabled. Enforces the `__Host-` / `__Secure-` prefix rules.
 */
function cookieSpec (input, defaultName, label) {
  if (input === false || input === null || input === undefined) return null
  const o = input === true ? {} : input
  if (typeof o !== 'object') throw new TypeError(`pressagio: invalid ${label} option`)
  const name = o.cookieName ?? defaultName
  const secure = o.secure ?? true
  const path = o.path ?? '/'
  const sameSite = o.sameSite ?? 'Lax'
  const httpOnly = o.httpOnly ?? true
  const { maxAge, domain } = o
  if (typeof name !== 'string' || !TOKEN.test(name)) throw new TypeError(`pressagio: invalid ${label} cookie name`)
  if (name.startsWith('__Host-') && (!secure || path !== '/' || domain)) {
    throw new TypeError(`pressagio: cookie "${name}" uses the __Host- prefix, which requires secure: true, path "/" and no domain`)
  }
  if (name.startsWith('__Secure-') && !secure) {
    throw new TypeError(`pressagio: cookie "${name}" uses the __Secure- prefix, which requires secure: true`)
  }
  if (maxAge !== undefined && !Number.isInteger(maxAge)) throw new TypeError(`pressagio: ${label}.maxAge must be an integer (seconds)`)
  return {
    name,
    serialize (value) {
      let s = `${name}=${value}`
      if (domain) s += `; Domain=${domain}`
      s += `; Path=${path}`
      if (maxAge !== undefined) s += `; Max-Age=${maxAge}`
      if (httpOnly) s += '; HttpOnly'
      if (secure) s += '; Secure'
      if (sameSite) s += `; SameSite=${sameSite}`
      return s
    }
  }
}

function isValidCookieValue (value) {
  return typeof value === 'string' && COOKIE_VALUE.test(value)
}

module.exports = { parseCookies, cookieSpec, isValidCookieValue }
