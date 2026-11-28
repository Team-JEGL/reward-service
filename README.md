# reward-service

Phase 07의 XP·게임 재화 계정 및 원장 서비스입니다. Java 25, Kotlin, Spring Boot 4 및 PostgreSQL을 사용합니다. HTTP 계약 초안은 `contracts/openapi/reward-service.openapi.yaml`에 있습니다.

| API | 호출 권한 |
| --- | --- |
| `GET /api/v1/rewards/me`, `/experience-ledger-entries`, `/point-ledger-entries` | 사용자 토큰과 `reward:read` |
| `POST /api/v1/point-debits` | 허용된 서비스 클라이언트와 `reward.point:debit` |
| `GET /api/v1/level-policy` | 공개. D-B05 정책 미설정으로 503 반환 |

차감은 UUID v7 `Idempotency-Key`를 요구합니다. 같은 호출 주체와 키가 처리 중이면 409 `IDEMPOTENCY_REQUEST_IN_PROGRESS`를 반환합니다. 성공한 동일 요청은 기존 원장 항목을 반환하며 입력이 바뀌면 422를 반환합니다. 잔액 부족 등 롤백된 요청의 키는 재시도할 수 있습니다. 원장 항목 자체가 멱등성 기록입니다.

조회는 JWT의 `sub`로 제한하며 `aud`의 문자열 및 배열 형식을 허용합니다. 내부 적립과 재화 소비는 양의 금액을 받습니다. 지급은 후속 Kafka 소비자가 내부 적립 유스케이스를 호출할 예정입니다.

D-B05가 확정되기 전 요약은 XP와 재화 잔액을 반환합니다. 초안에는 정책 미설정을 나타낼 레벨·정책 버전 값이 없으며, 다음 레벨 필요 XP의 `null`은 최대 레벨에 해당합니다. 따라서 요약의 레벨 필드 3개는 목표 계약과 달리 생략합니다.

`SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD`, `REWARD_JWT_ISSUER`를 환경에서 주입합니다. JWKS는 발급자 메타데이터로 찾으며 `REWARD_JWT_JWK_SET_URI`로 지정할 수 있습니다. `REWARD_DEBIT_CLIENTS`는 쉼표로 나눈 허용 목록으로, 기본값은 빈 목록입니다. `private_key_jwt`는 호출 클라이언트가 auth-service에 토큰을 요청할 때 사용합니다.

Kafka 소비, 관리자 조정, 보상 회수와 활동별 지급량, 레벨 산정, 운영 권한 매트릭스는 후속 범위입니다. 계정 상태 변경은 현재 JWT 만료 시 반영됩니다.

`./gradlew --no-daemon build`는 PostgreSQL Testcontainers, 서명 JWT 및 모의 JWKS 통합 테스트, Kover(80%), ktlint, detekt를 실행합니다. GitHub Actions에서 별도로 Git 이력의 시크릿을 스캔합니다.
