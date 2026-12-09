/**
 * PM2 설정 (선택)
 * 사용:
 *   라이브: pm2 start ecosystem.config.cjs --only pg-noti-relay
 *   테스트: pm2 start ecosystem.config.cjs --only pg-noti-relay-dev --env test
 */
module.exports = {
  apps: [
    {
      name: 'pg-noti-relay',
      script: 'server.js',
      instances: 1,
      exec_mode: 'fork',
      env: {
        NODE_ENV: 'production',
        APP_ENV: 'production',
        PORT: 3000,
      },
      env_production: {
        NODE_ENV: 'production',
        APP_ENV: 'production',
        PORT: 3000,
      },
      max_memory_restart: '300M',
    },
    {
      name: 'pg-noti-relay-dev',
      script: 'server.js',
      instances: 1,
      exec_mode: 'fork',
      env: {
        NODE_ENV: 'production',
        APP_ENV: 'test',
        PORT: 3000,
        NOTI_PUBLIC_BASE_URL: 'https://test.noti.icopay.net',
        // INTERNAL_NOTI_URL: set on server (.env / pm2) — never commit live ingress token
        TRUST_PROXY: '1',
        MONITOR_SSL_LE_DOMAIN: 'test.noti.icopay.net',
        MONITOR_SSL_CERT_PATH: '/etc/letsencrypt/live/test.noti.icopay.net/fullchain.pem',
        NODE_TLS_REJECT_UNAUTHORIZED: '0',
      },
      env_test: {
        NODE_ENV: 'production',
        APP_ENV: 'test',
        PORT: 3000,
        NOTI_PUBLIC_BASE_URL: 'https://test.noti.icopay.net',
        // INTERNAL_NOTI_URL: set on server (.env / pm2) — never commit live ingress token
        TRUST_PROXY: '1',
        MONITOR_SSL_LE_DOMAIN: 'test.noti.icopay.net',
        MONITOR_SSL_CERT_PATH: '/etc/letsencrypt/live/test.noti.icopay.net/fullchain.pem',
        NODE_TLS_REJECT_UNAUTHORIZED: '0',
      },
      max_memory_restart: '300M',
    },
  ],
};
