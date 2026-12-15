const HttpAgent = require('../HttpAgent')
const HttpsAgent = require('../HttpsAgent')

let sharedHttpAgent = null
let sharedHttpsAgent = null

const getSharedAgent = function getSharedAgent(endpoint) {
  if (typeof endpoint == 'string' && endpoint.startsWith('http://')) {
    if (sharedHttpAgent == null) {
      sharedHttpAgent = HttpAgent()
    }
    return sharedHttpAgent
  }
  if (sharedHttpsAgent == null) {
    sharedHttpsAgent = HttpsAgent()
  }
  return sharedHttpsAgent
}

/**
 * @name defaultHttpOptions
 *
 * @synopsis
 * ```coffeescript [specscript]
 * defaultHttpOptions(options? {
 *   endpoint?: string,
 *   httpOptions?: Object,
 * }) -> { httpOptions: Object }
 * ```
 *
 * @description
 * Supplies a shared keep-alive http(s).Agent for aws-sdk v2 clients so calls
 * reuse TCP/TLS connections instead of negotiating a new handshake per request.
 * Preserves any caller-supplied `httpOptions.agent`.
 */
const defaultHttpOptions = function defaultHttpOptions(options) {
  const existing = options?.httpOptions
  if (existing?.agent != null) {
    return { httpOptions: existing }
  }
  return {
    httpOptions: {
      agent: getSharedAgent(options?.endpoint),
      ...existing,
    },
  }
}

defaultHttpOptions.getSharedAgent = getSharedAgent

module.exports = defaultHttpOptions
