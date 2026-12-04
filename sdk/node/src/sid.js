'use strict'

const { createHash, randomBytes } = require('node:crypto')

const SID_PATTERN = /^[A-Za-z0-9_-]{1,64}$/
const PREFIX_START = '/* prs_sid='

/**
 * Normalizes a session identifier. Valid ids are used verbatim; any other non-empty
 * value (e.g. "user:42") is mapped to a stable SHA-256 base64url digest (43 chars).
 * Returns null for null/undefined/''.
 */
function normalizeSid (value) {
  if (value === null || value === undefined || value === '') return null
  const s = String(value)
  if (SID_PATTERN.test(s)) return s
  return createHash('sha256').update(s).digest('base64url')
}

function randomSid () {
  return randomBytes(16).toString('base64url')
}

function sidPrefix (sid) {
  return sid ? `${PREFIX_START}${sid} */ ` : ''
}

function addPrefix (prefix, text) {
  if (!prefix || typeof text !== 'string' || text.startsWith(PREFIX_START)) return text
  return prefix + text
}

/**
 * Returns the query config with the sid comment prepended.
 * - strings and `{ text, values, ... }` configs are prefixed (configs are shallow-copied);
 * - named prepared statements (`{ name }`) are passed through unchanged: pg caches the
 *   statement text per connection and name, and the connection is shared by requests
 *   of different sessions, so a per-session prefix would make pg reject the reuse;
 * - Submittables (pg-cursor, pg-query-stream) get their `text` prefixed in place.
 */
function applyPrefix (prefix, config) {
  if (!prefix) return config
  if (typeof config === 'string') return addPrefix(prefix, config)
  if (config === null || typeof config !== 'object') return config
  if (typeof config.submit === 'function') {
    if (!config.name && typeof config.text === 'string') config.text = addPrefix(prefix, config.text)
    if (config.cursor && !config.cursor.name && typeof config.cursor.text === 'string') {
      config.cursor.text = addPrefix(prefix, config.cursor.text)
    }
    return config
  }
  if (config.name) return config
  if (typeof config.text !== 'string') return config
  return { ...config, text: addPrefix(prefix, config.text) }
}

module.exports = { SID_PATTERN, normalizeSid, randomSid, sidPrefix, addPrefix, applyPrefix }
