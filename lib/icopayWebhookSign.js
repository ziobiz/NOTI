/**
 * ICOPAY 가맹 서버통보 HMAC — NOTI→가맹 릴레이 시 X-Icopay-Signature.
 * additive 전용. 설정 원본은 ICOPAY(본사 OFF·가맹 ON) → provision sync.
 */
'use strict';

const crypto = require('crypto');

function normalizeYn(v) {
  const s = String(v == null ? '' : v).trim().toUpperCase();
  if (s === 'Y' || s === 'YES' || s === 'TRUE' || s === '1') return 'Y';
  return 'N';
}

function isSigningEnabled(merchant) {
  if (!merchant || typeof merchant !== 'object') return false;
  if (normalizeYn(merchant.outboundWebhookSignYn) !== 'Y') return false;
  const sec = merchant.outboundWebhookSignSecret;
  return !!(sec && String(sec).trim());
}

function hmacSha256Hex(secret, raw) {
  const key = String(secret || '');
  const body = Buffer.isBuffer(raw) ? raw : Buffer.from(String(raw == null ? '' : raw), 'utf8');
  return crypto.createHmac('sha256', key).update(body).digest('hex');
}

/**
 * @param {object} headers
 * @param {string|Buffer} rawBodyBytes
 * @param {string} secret
 */
function applySignatureHeader(headers, rawBodyBytes, secret) {
  if (!headers || typeof headers !== 'object') return false;
  if (!secret || !String(secret).trim()) return false;
  const hex = hmacSha256Hex(secret, rawBodyBytes);
  headers['X-Icopay-Signature'] = 'v1=' + hex;
  return true;
}

/**
 * ICOPAY/NOTI 내부 입구 URL에는 서명하지 않음(가맹 callback만).
 */
function shouldSkipUrl(url) {
  const u = String(url || '').toLowerCase();
  if (!u) return true;
  if (u.includes('noti.icopay.net')) return true;
  if (u.includes('test.noti.icopay.net')) return true;
  if (u.includes('/api/middleware/')) return true;
  if (u.includes('/api/pay/notify')) return true;
  return false;
}

/**
 * relayToMerchant 직전: data를 서명 가능한 raw로 맞추고 헤더 부여.
 * @returns {{ data: any, headers: object, signed: boolean }}
 */
function prepareRelayPayload(callbackUrl, data, headers, merchant) {
  const outHeaders = headers && typeof headers === 'object' ? { ...headers } : { 'Content-Type': 'application/json' };
  if (!isSigningEnabled(merchant) || shouldSkipUrl(callbackUrl)) {
    return { data, headers: outHeaders, signed: false };
  }
  let raw;
  if (Buffer.isBuffer(data)) {
    raw = data;
  } else if (typeof data === 'string') {
    raw = data;
  } else if (data && typeof data === 'object') {
    raw = JSON.stringify(data);
    outHeaders['Content-Type'] = 'application/json; charset=utf-8';
  } else {
    raw = data == null ? '' : String(data);
  }
  const ok = applySignatureHeader(outHeaders, raw, String(merchant.outboundWebhookSignSecret).trim());
  return { data: typeof data === 'object' && !Buffer.isBuffer(data) ? raw : data, headers: outHeaders, signed: ok };
}

function maskSecret(secret) {
  const s = String(secret || '').trim();
  if (!s) return '';
  if (s.length <= 8) return '••••••••';
  return s.slice(0, 4) + '…••••…' + s.slice(-4);
}

module.exports = {
  normalizeYn,
  isSigningEnabled,
  hmacSha256Hex,
  applySignatureHeader,
  shouldSkipUrl,
  prepareRelayPayload,
  maskSecret,
};
