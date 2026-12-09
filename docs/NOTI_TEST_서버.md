# DVN — 개발 Notification 서버

명칭: **DVN** / **dvn** (`.cursor/rules/server-naming-icopay-noti-dv-dvn.mdc`)  
`ICOPAY`/`NOTI` = 라이브 · `DV` = 개발 ICOPAY · `DVN` = 개발 NOTI

## 목표
- 라이브 **NOTI** `https://noti.icopay.net` (`172.235.192.86`) 은 건드리지 않음
- **DVN**: `https://test.noti.icopay.net` → `162.35.57.220`

## 구성 요약
| 항목 | 값 |
|------|-----|
| 경로 | `/srv/pg-noti` |
| 환경 | `APP_ENV=test` → `config-test/` |
| 공개 URL | `NOTI_PUBLIC_BASE_URL=https://test.noti.icopay.net` |
| PM2 | `pg-noti-relay-dev` (라이브 `pg-noti-relay` 과 분리) |
| ICOPAY DEV 사이트 | `https://dev.icopay.co.kr` |
| ICOPAY DEV API | `https://api-dev.icopay.co.kr` (`162.35.57.221`) |
| 방화벽 | 22 / 80 / 443 |

## 로컬 배포 (평소 = 테스트만)
```powershell
.\scripts\deploy\Deploy-Noti-Test.ps1
.\scripts\deploy\Deploy-Noti-Test.ps1 -Files @('server.js','locales.js')
.\scripts\deploy\Run-Remote-Test.ps1 -RemoteCmd "pm2 list"
```
자격증명: `%USERPROFILE%\.noti-deploy\credentials-test.env`

라이브 배포는 명시적으로만:
```powershell
.\scripts\deploy\Deploy-Noti.ps1 -ConfirmLive -Files @('server.js')
```

## ICOPAY DEV 연동
- ICOPAY → NOTI 미러 베이스: `https://test.noti.icopay.net`
- ICOPAY DEV 사이트: `https://dev.icopay.co.kr`
- NOTI → ICOPAY DEV ingress: `https://api-dev.icopay.co.kr/.../pg-notify/{token}/{PGKIND}`
- ICOPAY DEV `PG_NOTIFY_ALLOWED_CIDRS` 에 `162.35.57.220` 포함
- **도메인은 반드시 `.co.kr`** (`api-dev.icopay.co.jp` 금지 — TLS SAN 불일치)
- PM2/`/srv/pg-noti/.env` 에 `INTERNAL_NOTI_URL` =  
  `https://api-dev.icopay.co.kr/api/middleware/notify/v1/pg-notify/{ingressToken}/CHILLPAY`  
  (토큰은 ICOPAY DEV `tb_hq_notify_env_config.ingress_token`)
- `config-test/*-ingress.json` 의 `icopayNotifyUrl` 도 동일 베이스+토큰+PGKIND

## 부트스트랩
```bash
bash /srv/pg-noti/scripts/ops/bootstrap-test-noti-server.sh
```

## 스모크 확인
```bash
curl -sS https://test.noti.icopay.net/health
curl -sS -X POST https://test.noti.icopay.net/noti/omspay \
  -H 'Content-Type: application/json' \
  -d '{"orderId":"TEST","status":"SUCCESS","amount":100,"currency":"JPY","so":"SO-TEST"}'
# 기대: HTTP 200, PM2 로그에 passthrough http=200 (ICOPAY DEV 기동 중일 때)
```

## 참고
- 공개 DNS에 `api-dev.icopay.co.kr` A레코드가 없으면, 테스트 서버 `/etc/hosts` 에 `162.35.57.221 api-dev.icopay.co.kr` 를 둔다.
- 테스트 PM2 는 DEV TLS 정렬 전까지 `NODE_TLS_REJECT_UNAUTHORIZED=0` 을 쓸 수 있다.
- SSH: 로컬 키 로그인 권장. 자격증명 `%USERPROFILE%\.noti-deploy\credentials-test.env`
