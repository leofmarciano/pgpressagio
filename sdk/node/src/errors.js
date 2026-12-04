'use strict'

/** Message prefix of the error the Edge returns when a write hits a failed draft verification. */
const DRAFT_ERROR_PREFIX = 'pressagio: draft verification failed'

/**
 * Thrown inside a request attempt when speculative reads turned out to be stale.
 * The SDK catches it and re-executes the handler from scratch. Handlers must not
 * swallow it; if they do, the SDK still re-executes (the attempt is marked as aborted
 * and every further query of that attempt throws this signal again).
 */
class RetrySignal extends Error {
  constructor (reason, cause) {
    super(`pressagio: speculative reads were stale (${reason}); the request handler will be re-executed`,
      cause ? { cause } : undefined)
    this.name = 'PressagioRetrySignal'
    this.code = '40001'
    this.reason = reason
  }
}

/** True for the Edge error that a write returns when draft verification failed (statement not executed). */
function isDraftVerificationError (err) {
  return Boolean(err) && err.code === '40001' &&
    typeof err.message === 'string' && err.message.startsWith(DRAFT_ERROR_PREFIX)
}

/** True when an error means "re-execute the request handler". */
function isRetry (err) {
  return err instanceof RetrySignal || isDraftVerificationError(err)
}

module.exports = { DRAFT_ERROR_PREFIX, RetrySignal, isDraftVerificationError, isRetry }
