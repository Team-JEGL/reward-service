# reward-service

Phase 07의 XP·게임 재화 계정 및 원장 서비스입니다. Java 25, Kotlin, Spring Boot 4 및 PostgreSQL을 사용합니다. HTTP 계약은 `contracts/openapi/reward-service.openapi.yaml`에 있습니다.

| API | 호출 권한 |
| --- | --- |
| `GET /api/v1/rewards/me`, `/experience-ledger-entries`, `/point-ledger-entries` | 사용자 토큰과 `reward:read` |
| `POST /api/v1/experience-grants`, `/point-credits` | 허용된 서비스 클라이언트와 `reward:credit` |
| `POST /api/v1/point-debits` | 허용된 서비스 클라이언트와 `reward.point:debit` |
| `POST /api/v1/admin/reward-adjustments` | 허용된 역할의 사용자 토큰, `reward:adjust`, MFA |

쓰기 요청은 UUID v7 `Idempotency-Key`를 요구합니다. 호출 주체와 키가 같으면 동시 요청은 첫 트랜잭션이 끝날 때까지 기다립니다. 성공한 동일 요청은 기존 원장 항목을 반환하며 입력이 바뀌면 422를 반환합니다. 잔액 부족 등 롤백된 요청의 키는 재시도할 수 있습니다. 원장 항목 자체가 멱등성 기록이므로 별도 만료 기간을 적용하지 않습니다. 조회는 JWT의 `sub`로 제한합니다. 요약에 레벨 필드는 제공하지 않습니다.

`SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD`, `REWARD_JWT_ISSUER`를 환경에서 주입합니다. JWKS는 발급자 메타데이터로 찾으며 `REWARD_JWT_JWK_SET_URI`로 지정할 수 있습니다. `REWARD_CREDIT_CLIENTS`, `REWARD_DEBIT_CLIENTS`, `REWARD_ADJUSTMENT_ROLES`는 쉼표로 나눈 허용 목록입니다. 목록이 비어 있으면 해당 쓰기 API를 차단합니다. 신규 지급·조정 scope는 auth-service 연동 전에 등록해야 합니다. `private_key_jwt`는 호출 클라이언트가 auth-service에서 토큰을 요청할 때 사용합니다.

관리자 조정은 조정 사유 식별자와 주체를 기록하는 명시적 원장 변경입니다. 원본 보상과 연결한 회수, 활동별 지급량, 레벨 정책·산정, Kafka 연동, 운영 권한 매트릭스는 후속 범위입니다. 계정 상태 변경은 현재 JWT 만료 시 반영됩니다.

`./gradlew --no-daemon build`는 PostgreSQL Testcontainers, 서명 JWT 및 모의 JWKS 통합 테스트, Kover(80%), ktlint, detekt를 실행합니다. GitHub Actions에서 별도로 Git 이력의 시크릿을 스캔합니다.
