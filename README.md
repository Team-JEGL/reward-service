# reward-service

Phase 07의 XP·게임 재화 계정 및 원장 서비스입니다. Java 25, Kotlin, Spring Boot 4 및 PostgreSQL을 사용합니다. HTTP 계약 초안은 `contracts/openapi/reward-service.openapi.yaml`에 있습니다.

| API | 호출 권한 |
| --- | --- |
| `GET /api/v1/rewards/me`, `/experience-ledger-entries`, `/point-ledger-entries` | 사용자 토큰과 `reward:read` |
| `POST /api/v1/point-debits` | 허용된 서비스 클라이언트와 `reward.point:debit` |
| `GET /api/v1/level-policy` | 공개. 레벨 정책이 설정되지 않으면 503 `REWARD_LEVEL_POLICY_UNCONFIGURED` |

차감은 UUID v7 `Idempotency-Key`를 요구합니다. 같은 호출 주체와 키가 처리 중이면 409 `IDEMPOTENCY_REQUEST_IN_PROGRESS`를 반환합니다. 성공한 동일 요청은 기존 원장 항목을 반환하며 입력이 바뀌면 422를 반환합니다. 잔액 부족 등 롤백된 요청의 키는 재시도할 수 있습니다. 원장 항목 자체가 멱등성 기록입니다.

조회는 JWT의 `sub`로 제한하며 `aud`의 문자열 및 배열 형식을 허용합니다. 내부 적립과 재화 소비는 양의 금액을 받습니다. 지급은 후속 Kafka 소비자가 내부 적립 유스케이스를 호출할 예정입니다.

레벨 표는 코드에 값을 두지 않고 `reward.level-policy` 설정으로 주입합니다(D-B05 확정 후). 예: `REWARD_LEVELPOLICY_VERSION=1`, `REWARD_LEVELPOLICY_LEVELS_0_LEVEL=1`, `REWARD_LEVELPOLICY_LEVELS_0_REQUIREDTOTALEXPERIENCE=0`. 레벨은 연속이어야 하고 첫 레벨은 0 XP, 필요 XP는 순증가, 최대 레벨은 마지막 항목이며 1 이상이어야 합니다. 일부만 설정했거나 규칙을 어기면 기동에 실패합니다. 정책이 설정되면 요약에 `level`, `levelPolicyVersion`, `nextLevelRequiredTotalExperience`(최대 레벨이면 `null`)를 포함하고 `GET /api/v1/level-policy`가 표를 반환합니다. 정책 미설정 시 요약은 레벨 필드 3개를 생략합니다. OpenAPI의 `RewardSummary`는 설정·미설정 응답을 `oneOf`로 정의합니다. 미설정 상태에서 레벨 표 조회는 503을 반환합니다.

`SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD`, `REWARD_JWT_ISSUER`를 환경에서 주입합니다. JWKS는 발급자 메타데이터로 찾으며 `REWARD_JWT_JWK_SET_URI`로 지정할 수 있습니다. `REWARD_DEBIT_CLIENTS`는 쉼표로 나눈 허용 목록으로, 기본값은 빈 목록입니다. `private_key_jwt`는 호출 클라이언트가 auth-service에 토큰을 요청할 때 사용합니다.

Flyway V2는 양수 금액 및 지급·소비 유형 제약을 기존 원장에도 검증합니다. V1 원장에 정정 행(`XP_ADJUSTMENT` 또는 `POINT_ADJUSTMENT`)이 있으면 V2가 실패합니다. 이 경우 마이그레이션을 적용하기 전에 원장 정합성과 처리 방침을 확인해야 합니다.

Kafka 소비, 관리자 조정, 음수 정정(D-B11), 보상 회수와 활동별 지급량, 레벨 표 값(D-B05), 운영 권한 매트릭스는 후속 범위입니다. 계정 상태 변경은 현재 JWT 만료 시 반영됩니다.

`./gradlew --no-daemon build`는 PostgreSQL Testcontainers, 서명 JWT 및 모의 JWKS 통합 테스트, Kover(80%), ktlint, detekt를 실행합니다. GitHub Actions에서 별도로 Git 이력의 시크릿을 스캔합니다.
