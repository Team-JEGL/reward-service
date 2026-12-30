# reward-service

Phase 07의 XP·게임 재화 계정 및 원장 서비스입니다. Java 25, Kotlin, Spring Boot 4 및 PostgreSQL을 사용합니다. HTTP 계약 초안은 `contracts/openapi/reward-service.openapi.yaml`에 있습니다.

| API | 호출 권한 |
| --- | --- |
| `GET /api/v1/rewards/me`, `/experience-ledger-entries`, `/point-ledger-entries` | 사용자 토큰과 `reward:read` |
| `POST /api/v1/point-debits` | 허용된 서비스 클라이언트와 `reward.point:debit` |
| `GET /api/v1/internal/badge-reward-eligibility/{badgeId}` | 허용된 서비스 클라이언트(`REWARD_BADGE_VERIFY_CLIENTS`)와 `reward.badge:verify` |
| `POST /api/v1/admin/badge-awards/{awardId}/revocations` | 사용자 토큰, `badge:manage`, 이번 인증의 MFA(`amr`에 `mfa`). flag `reward.badge.revocation.enabled` 기본 OFF |
| `POST /api/v1/admin/title-awards/{awardId}/revocations` | 배지 회수와 같은 권한(`badge:manage`, MFA). flag `reward.title.revocation.enabled` 기본 OFF |
| `GET /api/v1/level-policy` | 공개. 레벨 정책이 설정되지 않으면 503 `REWARD_LEVEL_POLICY_UNCONFIGURED` |

차감은 UUID v7 `Idempotency-Key`를 요구합니다. 같은 호출 주체와 키가 처리 중이면 409 `IDEMPOTENCY_REQUEST_IN_PROGRESS`를 반환합니다. 성공한 동일 요청은 기존 원장 항목을 반환하며 입력이 바뀌면 422를 반환합니다. 잔액 부족 등 롤백된 요청의 키는 재시도할 수 있습니다. 원장 항목 자체가 멱등성 기록입니다.

조회는 JWT의 `sub`로 제한하며 `aud`의 문자열 및 배열 형식을 허용합니다. 내부 적립과 재화 소비는 양의 금액을 받습니다. 챌린지 완료 보상은 Kafka 이벤트를 통해 지급합니다.

레벨 표는 코드에 값을 두지 않고 `reward.level-policy` 설정으로 주입합니다(D-B05 확정 후). 예: `REWARD_LEVELPOLICY_VERSION=1`, `REWARD_LEVELPOLICY_LEVELS_0_LEVEL=1`, `REWARD_LEVELPOLICY_LEVELS_0_REQUIREDTOTALEXPERIENCE=0`. 레벨은 연속이어야 하고 첫 레벨은 0 XP, 필요 XP는 순증가, 최대 레벨은 마지막 항목이며 1 이상이어야 합니다. 일부만 설정했거나 규칙을 어기면 기동에 실패합니다. 정책이 설정되면 요약에 `level`, `levelPolicyVersion`, `nextLevelRequiredTotalExperience`(최대 레벨이면 `null`)를 포함하고 `GET /api/v1/level-policy`가 표를 반환합니다. 정책 미설정 시 요약은 레벨 필드 3개를 생략합니다. OpenAPI의 `RewardSummary`는 설정·미설정 응답을 `oneOf`로 정의합니다. 미설정 상태에서 레벨 표 조회는 503을 반환합니다.

`SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD`, `REWARD_JWT_ISSUER`를 환경에서 주입합니다. JWKS는 발급자 메타데이터로 찾으며 `REWARD_JWT_JWK_SET_URI`로 지정할 수 있습니다. `REWARD_DEBIT_CLIENTS`는 쉼표로 나눈 허용 목록으로, 기본값은 빈 목록입니다. `REWARD_BADGE_VERIFY_CLIENTS`는 배지 공개 보상 확인 API의 허용 목록으로, 차감 목록과 따로 두며 기본값은 빈 목록입니다(계약상 `svc-challenge` 하나). `private_key_jwt`는 호출 클라이언트가 auth-service에 토큰을 요청할 때 사용합니다.

Flyway V2는 양수 금액 및 지급·소비 유형 제약을 기존 원장에도 검증합니다. V1 원장에 정정 행(`XP_ADJUSTMENT` 또는 `POINT_ADJUSTMENT`)이 있으면 V2가 실패합니다. 이 경우 마이그레이션을 적용하기 전에 원장 정합성과 처리 방침을 확인해야 합니다.

관리자 조정, 음수 정정(D-B11), 보상 회수와 활동별 지급량, 레벨 표 값(D-B05), 운영 권한 매트릭스는 후속 범위입니다. 계정 상태 변경은 현재 JWT 만료 시 반영됩니다.

`./gradlew --no-daemon build`는 Kafka 및 PostgreSQL Testcontainers, 서명 JWT 및 모의 JWKS 통합 테스트, Kover(80%), ktlint, detekt를 실행합니다. GitHub Actions에서 별도로 Git 이력의 시크릿을 스캔합니다.

## Kafka 챌린지 완료 보상

`challenge.participation.events`에서 `challenge.participation.completed.v1`을 `reward-service` 그룹으로 소비합니다. CloudEvents 봉투와 참여 ID 키를 검사하고, 완료 시점의 보상 스냅샷에서 XP와 포인트를 종류별로 합산합니다. 소비자는 미지의 필드와 보상 종류를 건너뜁니다. 스냅샷의 배지 보상도 같은 트랜잭션에서 지급합니다.

Flyway V3의 inbox는 이벤트 ID로 재전달을 제거합니다. 완료 ID별로 정규화한 수령자·XP·포인트·배지 ID를 저장하여 재발행의 지급 내용이 바뀌면 거부합니다. 원장은 자산별 완료 ID로 지급을 한 번만 기록합니다. inbox, 잔액, 원장은 PostgreSQL 트랜잭션 하나에서 커밋하고 Kafka 오프셋은 처리 성공 뒤 커밋합니다.

잘못된 이벤트는 즉시 DLT로 보내고, 처리 실패는 최초 시도 후 1초 간격으로 최대 두 번 재시도합니다. DLT는 공유 소스 토픽의 다른 소비자와 격리하기 위해 `challenge.participation.events.reward-service.dlt`를 사용합니다. DLT 발행이 확인된 뒤 원본 오프셋을 커밋합니다.

`SPRING_KAFKA_BOOTSTRAP_SERVERS`로 브로커를 지정하고, 원본 및 DLT 토픽과 소비 그룹 권한을 미리 준비합니다. 발행 토픽 `reward.experience.events`, `reward.level.events`, `badge.award.events`와 쓰기 권한도 미리 준비합니다. `REWARD_KAFKA_ENABLED=false`는 완료 이벤트 소비와 Outbox 발행을 중지합니다.

XP 지급은 원장과 같은 트랜잭션에 `reward.experience.granted.v1`을 기록합니다. 설정된 레벨 정책에서 레벨이 상승하면 `reward.level.increased.v1`을 한 건 더 기록합니다. Relay는 Kafka 확인 후 발행 완료를 기록합니다. 확인과 DB 커밋 사이에 장애가 발생하면 같은 CloudEvent ID로 재발행할 수 있습니다.

## 배지 지급

reward 내부의 `GrantBadge`에 결정된 배지와 수령자, 등급(없으면 `null`), 공개 여부, 지급 출처를 전달합니다. 호출자는 지급마다 UUIDv7 `awardId`를 정하고 재시도에는 같은 값을 사용합니다. 같은 지급 내용을 다시 제출하면 기존 기록을 반환하고, 동일 ID의 지급 내용 변경은 거부합니다. 지급 이력과 Outbox 기록은 한 트랜잭션에서 커밋합니다.

`badge_definition.max_award_count`의 기본값은 `1`입니다. `NULL`은 무제한이고, 양의 정수 N은 사용자·배지별 최대 N건입니다. 관리자 지급과 챌린지 완료를 포함한 모든 출처를 합산합니다. 배지 정의가 없는 ID는 처음 지급할 때 기본값으로 등록합니다. 상한에 도달하면 새 지급과 배지 Outbox 기록을 생략하며, 챌린지 XP와 포인트는 계속 지급합니다.

챌린지 완료 스냅샷의 `BADGE` 항목을 공개·등급 없음으로 지급합니다. 같은 완료의 재전달은 Inbox로 중복 제거하고, 별도의 반복 완료는 상한 안에서 다시 지급합니다. `badge.award.events`는 `badge.award.granted.v1`의 기존 `/badge-service` 식별자와 스키마 URN을 사용합니다. Kafka 키는 지급 ID입니다. 챌린지 완료와 레벨 상승에서 비롯된 지급에는 원인 이벤트 ID가 필요합니다. 레벨 도달 자동 지급은 후속 작업입니다.

### Flyway V6 배포

1. 배포를 시작하기 전에 모든 기존 Reward 인스턴스에서 `REWARD_KAFKA_ENABLED=false`를 적용하거나 기존 인스턴스를 모두 정지합니다. Kafka `reward-service` 그룹에 기존 소비자가 남아 있지 않은지 확인합니다. Challenge가 새로 발행한 완료는 기존 오프셋 이후 Kafka에 쌓입니다.
2. 소비를 끈 상태에서 새 버전을 기동하고 `flyway_schema_history`에서 V6 성공과 `badge_definition.max_award_count` 생성 여부를 확인합니다. V6는 완료 스냅샷에 배지 ID를 추가하고 기존 이력의 배지마다 상한 `1`로 정의를 초기화합니다. 기존 지급은 모두 보존하며, 이력에 중복이 있어도 V6가 적용됩니다. 잠금 대기는 최대 5초입니다. 잠금 시간 초과 시 차단 트랜잭션이 종료된 뒤 다시 적용합니다.
3. 기존 소비자가 전부 종료되고 새 버전 적용을 확인한 다음 `REWARD_KAFKA_ENABLED=true`로 완료 소비와 Outbox 발행을 재개합니다. 소비 그룹 오프셋을 유지합니다. 이미 구버전이 처리한 완료는 재발행해도 배지가 소급 지급되지 않습니다.

기존 지급 건수가 상한 이상이면 지급 이력은 보존하고 새 배지 지급을 보류합니다. 초기 draft V6가 적용된 테스트 환경은 새 격리 DB로 검증합니다. 초기 draft V6가 공유 DB에 기록된 경우 배포를 중단하고 기존 이력과 인덱스를 보존하는 별도 마이그레이션을 준비합니다. 구버전으로 애플리케이션을 롤백할 때는 지급 이력과 Outbox를 보존하고 완료 소비를 중지한 상태로 유지합니다.

## 공개 카탈로그 노출 기준

`badge_definition`과 `title_definition`의 `condition_visibility`(`PUBLIC`/`HIDDEN`, 기본 `PUBLIC`)는 정의를 얻기 전에 존재를 드러내도 되는지를 나타냅니다. 배지 지급 기록의 `visibility`(보유자의 전시 설정)와는 별개입니다. `launch_flag`(기본 `true`)는 출시 여부입니다.

`GET /api/v1/badges`와 `GET /api/v1/titles`는 `ACTIVE`·`PUBLIC`·`launch_flag = true`인 정의만 나열하고, 커서도 같은 조건으로 확인합니다. 숨김, `INACTIVE`, 미출시 정의와 없는 ID의 커서는 모두 같은 400 `PAGINATION_CURSOR_INVALID`를 반환합니다. 공개 상세 조회 엔드포인트는 없습니다. `/me` 목록은 이 조건을 적용하지 않습니다.

Flyway V10은 두 열을 기본값과 함께 추가하므로 기존 정의는 모두 `PUBLIC`·출시 상태로 남아 공개 동작이 바뀌지 않습니다. 마이그레이션에는 정의 시드가 없어 V10이 숨김이나 미출시로 바꾸는 행은 없습니다. 운영 정의의 값은 정의를 등록할 때 정합니다. 공개 목록의 부분 인덱스는 새 조건으로 교체합니다. 롤백은 애플리케이션만 되돌리며, 구버전은 새 열을 읽지 않으므로 숨김·미출시 정의를 다시 노출합니다.

## 정의 code (Flyway V11)

`badge_definition`과 `title_definition`에 정의 고유 코드 `code`(형식 `^[A-Z][A-Z0-9]{1,15}$`)를 둡니다(D-V41-108). 테이블마다 `UNIQUE`이고, 한 번 정한 값은 트리거가 바꾸거나 지우지 못하게 막습니다. 기존 행과 첫 지급이 암묵적으로 등록한 배지 정의에는 코드가 없으므로 열은 NULL을 허용합니다. 운영에서 카탈로그를 등록할 때 코드를 함께 채우며, 모든 행에 값이 생기고 암묵 등록을 없앤 뒤 별도 마이그레이션으로 `NOT NULL`을 추가합니다. 카탈로그 시드(코드 목록, HIDDEN 여부, 조건)는 이 저장소의 마이그레이션·테스트 픽스처에 넣지 않으며, 테스트는 `BXX`·`TXX` 형태의 가짜 값만 씁니다.

`code`는 공개 응답(공개 목록, 배지 공개 보상 확인 API)에 넣지 않습니다. reward 내부 `RegisterBadge`는 배지 정의를 등록하고 관리자 표현 `AdminBadge`(`code`, `launchFlag`, `conditionVisibility`, `maxAwardCount` 포함)를 반환합니다. `conditionVisibility`는 기본값이 없어 반드시 정해야 하고, `launchFlag`는 계약에 따라 생략하면 `true`, `status`는 생략하면 `INACTIVE`입니다. 같은 ID나 코드가 이미 있으면 거부합니다. 관리자 HTTP API는 운영 권한 매트릭스와 함께 후속 범위입니다.

V11은 열·제약·트리거만 추가하고 기존 값을 바꾸지 않습니다. 잠금 대기는 최대 5초이며, `UNIQUE` 인덱스 생성은 정의 테이블(작은 테이블)을 한 번 읽습니다. 구버전 애플리케이션은 새 열을 읽지 않으므로 혼재 실행과 애플리케이션 롤백이 가능합니다.

### 암묵 등록된 정의의 `code` 운영 SQL 채우기 절차

첫 지급이 정의를 암묵 등록(`INSERT INTO badge_definition (id) ...`)한 행이나 V11 이전 기존 행은 `code`가 `NULL`입니다. `RegisterBadge`는 이미 등록된 ID를 충돌(`BadgeDefinitionConflict`)로 거부하므로, 이러한 행의 `code`는 애플리케이션 등록 경로가 아니라 운영 SQL로 한 번만 채웁니다. 실제 배지·칭호 코드 목록은 공개 저장소에 두지 않고 비공개 운영 카탈로그에서만 참조합니다(D-V41-108).

1. **대상 조회:** `code`가 비어 있는 정의를 확인합니다(칭호는 `title_definition`을 같은 방식으로 확인).
   ```sql
   SELECT id, status, condition_visibility, launch_flag
   FROM badge_definition
   WHERE code IS NULL
   ORDER BY id;
   ```
2. **비공개 운영 카탈로그 대조 및 1회 `UPDATE`:** 트랜잭션 안에서 `code IS NULL` 조건을 함께 걸어 행마다 정확히 한 번 설정합니다. **`condition_visibility`와 `launch_flag`를 `code`와 같은 `UPDATE`에서 반드시 정합니다.** `code`가 있다는 것만으로 분류가 끝난 것이 아니며, 두 열은 기본값이 있어 빠뜨려도 오류가 나지 않습니다. 비공개 운영 카탈로그 기준의 `rarity`도 함께 설정해, V12 기본값 `COMMON`이 그대로 남지 않게 합니다. V11 불변 트리거는 `OLD.code IS NULL`일 때만 최초 설정을 허용하며, 커밋 시점이 아니라 `UPDATE` 문을 실행하는 순간 작동합니다. 따라서 한 번 값이 설정된 뒤에는 커밋 전이라도 같은 트랜잭션 안에서 다시 `UPDATE`해 바로잡는 것도 거부됩니다(수정·`NULL` 초기화 모두). 실행 전에 대상 ID·코드·공개 여부·출시 여부·희귀도를 재확인하고, 갱신 건수가 `1`이 아니거나 값이 틀렸으면 `ROLLBACK`한 뒤 처음부터 다시 실행합니다.
   ```sql
   BEGIN;
   UPDATE badge_definition
   SET code = '<비공개-운영-코드>',
       condition_visibility = '<PUBLIC 또는 HIDDEN>',
       launch_flag = <TRUE 또는 FALSE>,
       rarity = '<비공개-운영-희귀도>'
   WHERE id = '<대상-uuid>' AND code IS NULL;
   -- 갱신 건수가 1이고 값이 맞으면 커밋, 아니면 ROLLBACK 후 처음부터 다시 실행
   COMMIT;
   ```
3. **상태 재발행:** 운영 SQL은 버전만 올리고 이벤트는 만들지 않습니다. 작업을 마치면 [정의 공개 상태](#정의-공개-상태-발행-flyway-v15-d-v41-132)를 재발행합니다.
4. **`NOT NULL` 전환 전제 확인:** 아래 조회 결과가 모두 `0`이고 첫 지급의 암묵 등록을 제거한 애플리케이션 배포가 완료된 뒤, 별도 Flyway 마이그레이션으로 `ALTER TABLE ... ALTER COLUMN code SET NOT NULL`을 적용합니다.
   ```sql
   SELECT count(*) FROM badge_definition WHERE code IS NULL;
   SELECT count(*) FROM title_definition WHERE code IS NULL;
   ```

## 정의 희귀도 5단계 (Flyway V12, D-V41-76 · Duet-D06)

`badge_definition`과 `title_definition` 양쪽에 희귀도 5단계 `rarity` 열(`COMMON` 일반, `UNCOMMON` 고급, `RARE` 희귀, `EPIC` 영웅, `LEGENDARY` 전설, 기본 `COMMON`)을 둡니다. 희귀도는 가설 시뮬레이션 값이므로 코드에 시드를 하드코딩하지 않고 운영 등록·조정 데이터로 관리합니다(불변 트리거 없음).

공개 목록(`GET /api/v1/badges`, `GET /api/v1/titles`), 본인 목록(`GET /api/v1/badges/me`, `GET /api/v1/titles/me`), 관리자 등록 표현(`AdminBadge`)에 `rarity`를 포함합니다. 공개 목록은 기존 노출 기준(`ACTIVE`·`PUBLIC`·`launch_flag = true`)을 그대로 적용하며 희귀도별 개수·합계 필드를 두지 않으므로, 미획득 히든 항목은 희귀도로도 희귀도별 개수로도 존재가 드러나지 않습니다. 내부 배지 보상 확인 API(`GET /api/v1/internal/badge-reward-eligibility/{badgeId}`)는 `rarity`를 반환하지 않습니다. "획득자에게만 보이는 희귀도" 표시는 미결로 이번 범위에서 제외합니다.

Flyway V12는 잠금 대기 최대 5초로 두 테이블에 `NOT NULL DEFAULT 'COMMON'` 열과 CHECK 제약만 추가합니다. 기존 행은 다른 열 변경 없이 `COMMON`으로 채워지며, 구버전 애플리케이션은 `rarity` 열을 읽거나 쓰지 않으므로 혼재 실행과 애플리케이션 롤백이 가능합니다.

## 정의 공개 상태 발행 (Flyway V15, D-V41-132)

배지·칭호 정의마다 공개 상태(`PUBLIC`/`HIDDEN`)와 버전을 발행합니다. 상태는 `ListedDefinitions.kt`의 `EXPOSED` 한 곳에서 계산합니다. 공개 카탈로그 조건(`ACTIVE`·`PUBLIC`·`launch_flag = true`)을 만족하고 `code`가 있으면 `PUBLIC`, 나머지는 `HIDDEN`입니다. 공개 카탈로그의 조건은 그대로입니다.

- **지급 이벤트:** `badge.award.granted.v1`과 `title.award.granted.v1`의 `data.definitionExposure`(`visibility`, `version`)에 지급 시점의 상태를 싣습니다. 그 종류의 설정이 꺼져 있으면 키 자체를 생략합니다. `badgeVisibility`는 보유자의 전시 설정으로 뜻이 다릅니다. 회수 이벤트에는 싣지 않습니다.
- **상태 이벤트:** `badge.award.definition-exposure-changed.v1`, `title.award.definition-exposure-changed.v1`을 기존 `badge.award.events`, `title.award.events` 토픽에 정의 ID를 키로 발행합니다. `RegisterBadge`, `ChangeDefinitionExposure`(조건 공개 여부·출시 여부 변경), `DeactivateBadge`, `DeactivateTitle`이 정의를 바꾸는 트랜잭션에서 Outbox에 기록합니다. 버전이 그대로면 기록하지 않습니다. 모두 내부 진입점이며 HTTP API는 없습니다.
- **버전:** `status`, `condition_visibility`, `launch_flag`, `code` 중 하나라도 바뀌면 DB 트리거가 `exposure_version`을 올리고 `exposure_changed_at`을 갱신합니다. 운영 SQL과 이전 버전 애플리케이션의 변경에도 적용됩니다. 값은 시퀀스 하나에서 받으므로 정의를 지우고 다시 등록해도 되돌아가지 않으며, 1씩 늘지는 않습니다. 버전을 낮추는 `UPDATE`는 거부합니다.
- 상태 계산 규칙을 바꾸는 마이그레이션은 모든 정의를 `SET exposure_version = DEFAULT`로 올리고, 새로 쓰는 열을 트리거에도 넣어야 합니다.

### 설정

| 환경 변수 | 기본값 | 설명 |
| --- | --- | --- |
| `REWARD_BADGE_DEFINITION_EXPOSURE_ENABLED` | `false` | 배지 지급 이벤트의 `definitionExposure`, 배지 상태 이벤트의 기록·릴레이·재발행 |
| `REWARD_TITLE_DEFINITION_EXPOSURE_ENABLED` | `false` | 칭호 지급 이벤트의 `definitionExposure`, 칭호 상태 이벤트의 기록·릴레이·재발행 |
| `REWARD_BADGE_DEFINITION_EXPOSURE_REPUBLISH_ID` | 빈 값 | 배지 재발행 회차 ID(UUID). 빈 값이면 실행하지 않음 |
| `REWARD_TITLE_DEFINITION_EXPOSURE_REPUBLISH_ID` | 빈 값 | 칭호 재발행 회차 ID(UUID). 빈 값이면 실행하지 않음 |
| `REWARD_DEFINITION_EXPOSURE_REPUBLISH_BATCH_SIZE` | `50` | 재발행 묶음 크기 |

켜짐은 정확히 `true`일 때뿐입니다. 회차 ID의 형식이 틀리면 기동에 실패합니다. 꺼져 있는 동안의 변경도 버전에는 남으므로, 켠 뒤 재발행하면 현재 상태가 나갑니다. 두 설정은 서로 영향을 주지 않습니다.

> **끄는 것은 공개를 되돌리는 조치가 아닙니다.** 필드가 없거나 이벤트가 오지 않으면 소비자는 이미 저장한 상태를 유지합니다. `PUBLIC`을 받은 소비자는 `HIDDEN`을 받을 때까지 `PUBLIC`으로 다룹니다. 절차는 [공개를 되돌릴 때](#공개를-되돌릴-때)를 따릅니다.

기존 릴레이는 맨 앞 이벤트가 실패하면 뒤 이벤트를 보내지 않습니다. 상태 이벤트는 `outbox_event.lane`으로 배지·칭호 줄을 따로 두고 전용 스레드에서 보내므로, 한 줄이 막혀도 다른 줄과 기존 이벤트(지급·회수·XP·레벨)는 계속 나갑니다. 끄면 그 줄의 남은 이벤트도 보내지 않습니다. 칭호 지급·회수 이벤트는 지금처럼 기존 줄을 씁니다.

### 재발행

회차 ID를 새 UUID로 정하면 모든 정의의 현재 상태를 ID 순서로 한 번 발행합니다. 이벤트 ID만 새로 만들고 버전과 변경 시각은 유지합니다. 앞 묶음이 모두 나간 뒤에 다음 묶음을 기록하며, 묶음과 진행 위치는 한 트랜잭션에서 커밋합니다. 진행 상황은 `definition_exposure_republish`에 남아 재시작하면 이어서 하고, 여러 인스턴스가 함께 실행해도 같은 회차는 한 번만 발행합니다. `completed_at`이 채워지면 끝난 것입니다.

```sql
SELECT kind, run_id, last_definition_id, completed_at FROM definition_exposure_republish;
```

정의를 운영 SQL로 바꾼 뒤에는(등록, 활성화, `code` 채우기, 공개·출시 여부 변경) 새 회차 ID로 재발행합니다. 두 정의 테이블의 `condition_visibility`와 `launch_flag`는 DB 기본값이 `PUBLIC`·`true`입니다. 운영 SQL로 등록할 때 두 열을 빠뜨리면 `code`가 있는 `ACTIVE` 정의가 `PUBLIC`이 되므로, `INSERT`에 항상 두 값을 적습니다.

### 배포 순서

정의 검증은 **최초 전달 전에** 끝냅니다. 켠 순간부터 지급 이벤트에도 상태가 실리므로, 재발행 전이 아니라 켜기 전에 끝나야 합니다.

1. 상태를 저장하는 user-service를 모든 인스턴스에 먼저 배포하고 소비를 켭니다. 배지는 `USER_BADGE_AWARD_CONSUMER_ENABLED`, 칭호는 `USER_TITLE_AWARD_CONSUMER_ENABLED`를 따릅니다.
2. 두 설정을 끄고 회차 ID를 비운 채로 모든 reward 인스턴스를 이 버전으로 교체합니다. 이 단계에서는 어떤 이벤트에도 상태가 실리지 않습니다. 이전 버전은 `lane`을 구분하지 않으므로, 섞여 있는 동안 켜지 않습니다.
3. **모든 정의를 검증합니다.** 아래 조회는 켜면 `PUBLIC`으로 나갈 정의입니다(칭호는 `title_definition`). `code`가 이미 있던 정의까지 포함해 비공개 운영 카탈로그와 하나씩 대조하고, 틀린 값은 고칩니다. `code`가 있다는 것은 검증을 마쳤다는 뜻이 아닙니다.
   ```sql
   SELECT id, code, exposure_version, exposure_changed_at
   FROM badge_definition
   WHERE status = 'ACTIVE' AND condition_visibility = 'PUBLIC' AND launch_flag AND code IS NOT NULL
   ORDER BY id;
   ```
4. 켤 때까지 정의 등록과 변경을 멈추고, 켜기 직전에 3번을 다시 조회해 검증한 목록과 ID·버전이 같은지 확인합니다. 다르면 3번부터 다시 합니다.
5. 전에 켠 적이 있으면 남은 미발행 상태 이벤트를 확인하고 지웁니다. 끄기 전의 오래된 값이 먼저 나가는 것을 막기 위해서이며, 현재 상태는 7번에서 나갑니다. 켤 종류의 `lane`만 지웁니다(`BADGE_EXPOSURE` 또는 `TITLE_EXPOSURE`).
   ```sql
   SELECT id, lane, created_at FROM outbox_event WHERE published_at IS NULL AND lane = '<대상 lane>';
   DELETE FROM outbox_event WHERE published_at IS NULL AND lane = '<대상 lane>';
   ```
6. 모든 인스턴스에서 배지 설정을 켭니다. 칭호 설정은 `title.award.events` 토픽·ACL과 user-service 칭호 소비자가 준비된 뒤에 3~5번을 칭호로 마치고 따로 켭니다.
7. **모든 인스턴스가 켜진 것을 확인한 뒤 새 회차 ID로 재발행합니다.** 이전 버전이나 아직 꺼져 있던 인스턴스가 바꾼 상태는 이벤트로 나가지 않았기 때문입니다. 교체 중에 이미 재발행했더라도 다시 합니다. `completed_at`이 채워지면 정의 변경을 다시 시작합니다.

껐다가 다시 켤 때도 3~7번을 그대로 따릅니다.

### 공개를 되돌릴 때

`PUBLIC`으로 전달한 정의를 `HIDDEN`으로 바꾸려면 **설정을 켠 채로** 바꾸고 전달을 확인합니다. 먼저 끄지 않습니다.

1. 켜져 있으면 `ChangeDefinitionExposure`로 바꾸거나, 운영 SQL로 바꾼 뒤 새 회차 ID로 재발행합니다.
2. 미발행 상태 이벤트가 `0`건이고, 재발행했다면 `completed_at`이 채워졌는지 확인합니다.
   ```sql
   SELECT lane, count(*) FROM outbox_event WHERE published_at IS NULL AND lane <> 'DEFAULT' GROUP BY lane;
   ```
3. user-service에서 해당 정의가 `HIDDEN`으로 저장되고 버전이 reward의 `exposure_version`과 같은지 확인합니다. 그 뒤에만 설정을 끕니다.

꺼진 동안 이미 `HIDDEN`으로 바꿨다면 소비자에는 `PUBLIC`이 남아 있습니다. [배포 순서](#배포-순서) 3~7번으로 다시 켜고 재발행한 뒤 위 2~3번을 확인합니다. 다시 켜기만 하면 새로 지급되거나 변경된 정의만 맞춰지므로 재발행이 필요합니다.

**한계**

- 꺼져 있거나 Kafka 발행이 멈춘 동안에는 소비자의 `PUBLIC`을 되돌릴 방법이 이 서비스에 없습니다. 다시 켤 때까지 그대로 남습니다.
- `published_at`과 `completed_at`은 Kafka가 받았다는 뜻이며 소비자가 반영했다는 뜻이 아닙니다. 소비가 꺼져 있거나 이벤트가 DLT로 가면 반영되지 않으므로 소비자 쪽 확인이 필요합니다.
- 지급 이벤트의 `definitionExposure`는 기록할 때 정해집니다. 켜져 있을 때 기록한 지급은 끈 뒤에 나가도 상태를 싣습니다. 버전으로 순서를 정하므로 더 새로운 상태를 덮지는 않습니다.
- 삭제한 정의는 재발행되지 않습니다. `PUBLIC`으로 전달한 정의는 `HIDDEN` 전달을 확인하기 전에 삭제하지 않습니다.

### 적용과 롤백

- 무중단 적용: V15는 잠금 대기가 최대 5초이고, 두 정의 테이블(작은 테이블)의 CHECK 검증만 기존 행을 읽습니다. `outbox_event`에는 상수 기본값 열만 추가합니다. 새 열에는 모두 기본값이 있어 이전 버전의 `INSERT`도 그대로 동작합니다.
- 롤백: `HIDDEN`으로 바꿀 정의가 있으면 [공개를 되돌릴 때](#공개를-되돌릴-때)를 먼저 마칩니다. 롤백한 버전은 상태를 발행하지 않아 소비자의 상태가 그대로 남습니다. 두 설정을 끄고, 이전 버전이 상태 이벤트를 기존 줄에서 보내지 않도록 미발행 상태 이벤트를 지운 뒤 애플리케이션만 되돌립니다. 지운 상태는 다시 배포한 뒤 재발행으로 복구합니다. 스키마는 유지합니다.
  ```sql
  DELETE FROM outbox_event WHERE published_at IS NULL AND lane <> 'DEFAULT';
  ```
- DB를 백업에서 복원하면 버전도 과거로 돌아갑니다. 발행을 켜기 전에 시퀀스를 이미 발행한 버전보다 크게 올리고, 모든 정의의 버전을 올린 뒤 재발행합니다.
  ```sql
  SELECT setval('definition_exposure_version_seq', <발행한 최대 버전보다 큰 값>);
  UPDATE badge_definition SET exposure_version = DEFAULT;
  UPDATE title_definition SET exposure_version = DEFAULT;
  ```

새 이벤트 스키마와 예시는 ai-team `777bb6c`의 사본입니다(`contracts/events`).

## 배지 공개 보상 확인

`GET /api/v1/internal/badge-reward-eligibility/{badgeId}`는 challenge-service가 공개 챌린지를 생성·게시할 때 배지 보상마다 호출합니다(D-V41-105~107). 서비스 토큰(`sub` = `client_id`, 사용자 클레임 없음), `aud: reward-service`, scope `reward.badge:verify`, 허용 목록의 클라이언트를 모두 요구합니다. 토큰 오류는 401, scope 부족·허용되지 않은 클라이언트·사용자 토큰은 403입니다.

응답은 `200 {"badgeId", "eligible"}`와 `Cache-Control: no-store`뿐입니다. ACTIVE·PUBLIC·출시(`launch_flag`)를 모두 만족할 때만 `true`이고, 숨김·INACTIVE·미출시·없는 ID는 같은 기본 키 조회 한 번으로 같은 `false`를 돌려줍니다(상태 코드·본문·헤더 동일, 404 없음). 형식이 잘못된 UUID는 400 `VALIDATION_FAILED`입니다.

## 미출시 배지 지급 제한 (D-V41-110)

자동 지급과 SYSTEM 지급은 진입점부터 분리합니다.

- **자동 지급 (`GrantBadge`):** `CHALLENGE_COMPLETION`·`LEVEL_INCREASE` 등 자동 지급 전용입니다. `ADMIN_GRANT` 출처를 전달하면 런타임 검사(`require`)로 거부(`IllegalArgumentException`)하고, non-null UUIDv7 `causationId`를 요구합니다. `launch_flag = false`인 배지를 만나면 예외 없이 그 배지만 건너뛰고 `null`을 반환합니다. 같은 트랜잭션의 XP·포인트, Inbox 기록과 다른 배지는 그대로 커밋되며 재시도나 DLT로 가지 않습니다. 예외를 던지고 잡는 방식은 트랜잭션을 rollback-only로 만들기 때문에 쓰지 않습니다.
- **SYSTEM 지급 (`GrantSystemBadge`):** `SystemBadgeGrant`를 받아 출처를 `ADMIN_GRANT`로 고정하는 전용 진입점입니다. 미출시 배지도 숨김 여부와 무관하게 지급합니다. 자동 지급 경로는 `GrantSystemBadge`를 주입하지 않는다는 진입점 분리 규칙으로 `ADMIN_GRANT` 오용을 막습니다. 이는 타입이나 의존성 검사로 강제되는 구조적 차단이 아닙니다. `BadgeGrant`에 `ADMIN_GRANT`를 담아 만들 수 있고 `GrantSystemBadge`도 어느 빈에서나 주입할 수 있으므로, 자동 경로의 실제 방어선은 `GrantBadge`의 런타임 거부입니다.

미출시 판정은 `launch_flag`만 봅니다. 숨김(`condition_visibility`)은 지급 여부에 영향이 없어, 출시된 숨은 배지는 자동 지급할 수 있습니다. 정의가 없는 ID는 첫 지급이 기본값(출시)으로 등록하므로 출시로 봅니다.

건너뛴 건은 배지 ID와 출처로만 INFO 로그(`Skipped unlaunched badge grant`)와 Micrometer 카운터 `reward.badge.grant.skipped`(태그 `reason=UNLAUNCHED`, `source`, `badgeId`)에 남깁니다. `code`는 기록하지 않습니다. `GrantBadge`는 `ObjectProvider<MeterRegistry>`로 Spring 컨텍스트의 `MeterRegistry` 빈이 있으면 우선 주입받고 없으면 `Metrics.globalRegistry`로 폴백합니다. 플랫폼 공통 지표 수집 스택(Actuator·Prometheus/OTLP 백엔드·엔드포인트 접근 정책 및 OCI 메모리 예산 Q-28)이 아직 서비스 전반에 도입되지 않았으므로 `reward-service` 단독으로 Actuator나 수집 레지스트리를 추가하지 않습니다. 그 전까지는 INFO 로그로 D-V41-110 기록 요건을 충족하며, 추후 서비스 공통 `MeterRegistry` 빈을 도입하면 코드 변경 없이 카운터가 수집됩니다. 소급 지급은 하지 않습니다. 나중에 출시해도 건너뛴 이벤트로 다시 지급하지 않으며(같은 완료는 Inbox로 중복 제거), 필요하면 운영자가 SYSTEM 지급으로 개별 처리합니다.

## 칭호 회수 (D-V41-59, DL-R02)

> **flag: `reward.title.revocation.enabled` (환경 변수 `REWARD_TITLE_REVOCATION_ENABLED`), 기본 OFF.**
>
> **활성화 순서 주의:** `title.award.events` 토픽·ACL이 준비되고, 모든 user-service 인스턴스가 칭호 소비자를 켠(`USER_TITLE_AWARD_CONSUMER_ENABLED=true`, 기본 OFF) 뒤에 이 flag를 켭니다. 끌 때는 이 flag를 먼저 끕니다.

flag 판정은 배지 회수와 같습니다. 정확히 `true`일 때만 켜지고, OFF이면 `RevokeTitle`과 `DeactivateTitle`이 DB를 읽거나 쓰기 전에 거부합니다. HTTP API는 지급 건 존재와 관계없이 같은 503 `TITLE_REVOCATION_DISABLED`를 반환합니다.

관리자는 `POST /api/v1/admin/title-awards/{awardId}/revocations`에 `{"revocationId", "reasonCode", "evidenceId"}`를 보냅니다. 권한·MFA, 필수 값, 허용 사유(`OPERATOR_REVOKED`, `POLICY_VIOLATION`), 멱등 규칙, 응답 형태는 아래 배지 회수와 같고, 없는 지급 건은 404 `TITLE_AWARD_NOT_FOUND`입니다. 응답과 오류에는 정의 속성이 없어 칭호 종류와 관계없이 같은 형태입니다.

**근거 ID(`evidenceId`)는 모든 칭호 회수에 필수이며 감사 기록(`admin_audit_record`)에만 남깁니다.** 지급 건의 종료 상태, `title.award.revoked.v1` Outbox 기록, 감사 기록(`TITLE_AWARD_REVOKED`, 대상 `reward/title-award/<awardId>`)은 한 트랜잭션에서 커밋합니다. `title_award` 행, 이벤트, HTTP 응답에는 근거 ID와 행위자를 넣지 않습니다. 같은 `revocationId`로 다른 지급 건·사유·근거 ID를 제출하면 거부합니다. 이 변경 전에 회수된 지급 건에는 감사 기록이 없으므로, 그 `revocationId`를 다시 제출해도 불일치로 거부합니다.

`title.award.revoked.v1`은 지급과 같은 `title.award.events` 토픽에 Kafka 키 `awardId`로 발행합니다. `data.version`은 2이고 봉투 `id`는 회수마다 저장된 값을 재사용합니다. 스키마는 common-contracts 1.6.0 JAR의 `schemas/events/title.award.revoked.v1.schema.json`을 참조합니다.

`DeactivateTitle`은 칭호 정의를 `INACTIVE`로 바꿔 새 지급을 막은 뒤, 활성 지급 건을 ID 순으로 배치(`REWARD_TITLE_DEACTIVATION_BATCH_SIZE`, 기본 500건)마다 별도 트랜잭션으로 회수합니다. 지급 건마다 `DEFINITION_DEACTIVATED` 이벤트를 한 건씩 기록하고, 비활성화를 유발한 이벤트 또는 명령 ID를 `causationid`로 넣습니다. 호출자는 근거 ID와 행위자도 넘기며, 회수마다 감사 기록을 남기고 correlation ID는 `causationid`와 같은 값으로 묶습니다. 중간에 실패하면 같은 인자로 다시 호출하여 남은 활성 지급 건부터 이어서 회수합니다.

회수된 지급 건은 본인 목록에 "회수됨"으로 남습니다([본인 컬렉션](#본인-컬렉션의-회수됨-표시-d-v41-59)). 회수 뒤 같은 사용자에게 같은 칭호를 새 멱등 키로 지급하면 새 `awardId`로 `title.award.granted.v1`을 발행합니다. 회수된 `awardId`는 다시 쓰지 않습니다.

### Flyway V9 배포와 롤백

V9는 `title_award`에 회수 열(모두 NULL 허용, 기본값 없음)을 추가하고, 사용자·칭호 유일성을 활성 지급 건(`revoked_at IS NULL`)에만 거는 부분 유니크 인덱스로 바꿉니다. 새 인덱스를 먼저 만든 뒤 기존 `UNIQUE (user_id, title_id)` 제약을 제거하므로 적용 중에도 활성 중복은 생기지 않습니다. 기존 지급 건은 모두 활성 상태로 남습니다.

- 무중단 적용: V9는 Flyway 트랜잭션 하나로 실행합니다. 첫 `ALTER TABLE`이 `title_award`에 `ACCESS EXCLUSIVE` 잠금을 잡고 마이그레이션이 끝날 때까지 유지하므로, 그동안 이 테이블의 쓰기뿐 아니라 읽기(내 칭호 목록 조회 포함)도 막힙니다. 열 추가 자체는 카탈로그만 바꾸지만, 같은 문장에서 추가하는 CHECK 제약(`reason_code`, `title_award_revocation_complete`)은 기존 행 전체를 검증하는 스캔을 하고, 이어지는 유니크·부분 인덱스 생성(`CONCURRENTLY` 없음)도 테이블 전체를 읽습니다. 칭호 지급 이력은 P1-04에서 새로 생긴 작은 테이블이라 현재 규모에서는 이 잠금 구간이 짧습니다. 잠금 대기는 최대 5초이며, 시간 초과 시 차단 트랜잭션이 끝난 뒤 다시 적용합니다. 이력이 커진 뒤라면 CHECK 제약을 `NOT VALID`로 추가한 뒤 별도로 `VALIDATE CONSTRAINT`하고, 인덱스를 `CONCURRENTLY`로 미리 만드는 비트랜잭션 마이그레이션으로 나눕니다.
- 혼재 실행: 구버전 애플리케이션은 새 열을 읽지 않고 지급만 하므로 V9 스키마에서 그대로 동작합니다. 다만 구버전은 회수된 지급 건도 내 칭호 목록에 보여 주므로, 회수 호출은 모든 인스턴스가 새 버전이 된 뒤 시작합니다.
- 롤백: 애플리케이션만 구버전으로 되돌리고 스키마는 유지합니다. 회수 이벤트는 이미 발행되었을 수 있으므로 회수 열과 이력은 지우지 않습니다. 스키마까지 되돌려야 하면 재지급이 없는 경우(사용자·칭호별 행이 하나)에만 `UNIQUE (user_id, title_id)`를 다시 만들 수 있으며, 재지급 행의 처리 방침을 먼저 정해야 합니다.

## 배지 회수 (DL-R02, D-V41-59)

> **flag: `reward.badge.revocation.enabled` (환경 변수 `REWARD_BADGE_REVOCATION_ENABLED`), 기본 OFF.**
>
> **활성화 순서 주의:** user-service의 배지 회수 소비자(DL-U03)를 모든 인스턴스에 배포하고 `USER_BADGE_REVOCATION_CONSUMER_ENABLED=true`(기본 OFF)까지 적용한 뒤에 이 flag를 켭니다. 소비자 flag가 꺼져 있으면 user-service는 `badge.award.revoked.v1`을 적용하지 않고 오프셋을 커밋하므로, 배포만 하고 발행을 켜면 그 사이의 회수 이벤트가 유실됩니다. 끌 때는 반대로 이 flag를 먼저 끕니다.

flag는 정확히 `true`일 때만 켜집니다. 누락·빈 값·`TRUE`·`yes` 등 다른 값은 모두 OFF입니다(V41-C2). OFF이면 `RevokeBadge`와 `DeactivateBadge`가 DB를 읽거나 쓰기 전에 거부하므로 회수·이벤트·감사 기록이 하나도 생기지 않고, HTTP API는 지급 건 존재와 관계없이 같은 503 `BADGE_REVOCATION_DISABLED`를 반환합니다. 회수만 하고 발행을 미루는 상태는 두지 않습니다(user-service가 모르는 회수 상태가 생기지 않도록).

관리자는 `POST /api/v1/admin/badge-awards/{awardId}/revocations`에 `{"revocationId", "reasonCode", "evidenceId"}`를 보냅니다. 세 값 모두 필수이고 ID는 소문자 UUID v7입니다. `reasonCode`는 `OPERATOR_REVOKED`, `POLICY_VIOLATION`만 받습니다. `DEFINITION_DEACTIVATED`는 정의 비활성화 흐름(`causationId` 필수) 전용입니다.

- 지급 건 회수, `badge.award.revoked.v1` Outbox 기록, V41-C2 감사 기록(`admin_audit_record`)을 한 트랜잭션에서 커밋합니다. 감사 기록에는 행위자(`USER`, JWT `sub`), `BADGE_AWARD_REVOKED`, 대상(`reward/badge-award/<awardId>`), 사유 코드, 전후 상태 코드(`AWARD_ACTIVE` → `AWARD_REVOKED`), 근거 ID, 요청 ID, correlation ID(회수 이벤트 ID, 정의 비활성화면 `causationId`)를 남깁니다.
- **근거 ID(`evidenceId`)는 감사 기록에만 남깁니다.** `badge_award` 행, 이벤트, HTTP 응답에는 넣지 않습니다. 이벤트에는 자유 텍스트도 싣지 않습니다.
- 이벤트: 토픽 `badge.award.events`, `source=/badge-service`, `subject=award/<awardId>`, Kafka 키·`partitionkey`는 `data.awardId`, `data.version`은 2, `time`은 `data.revokedAt`입니다. 봉투 `id`는 회수마다 저장된 값을 재사용합니다. 스키마는 common-contracts 1.7.0 JAR의 `schemas/events/badge.award.revoked.v1.schema.json`(봉투 1.6.0)으로 테스트에서 검증합니다.
- 멱등: 같은 `revocationId`로 같은 요청을 다시 보내면 저장된 결과를 반환합니다. 이미 회수된 지급 건을 다른 `revocationId`로 회수해도 새 이벤트·감사 기록 없이 처음 결과를 반환합니다. 같은 `revocationId`에 다른 지급 건·사유·근거 ID를 보내면 422 `IDEMPOTENCY_KEY_MISMATCH`, 없는 지급 건은 404 `BADGE_AWARD_NOT_FOUND`입니다.
- 응답 `{"awardId", "revocationId", "reasonCode", "revokedAt"}`과 모든 오류 응답에는 정의의 code·공개 여부·출시 여부·희귀도가 없고, 배지 종류와 관계없이 같은 형태입니다.
- 회수된 지급 건은 본인 목록에 "회수됨"으로 남습니다([본인 컬렉션](#본인-컬렉션의-회수됨-표시-d-v41-59)). `max_award_count`는 활성 지급 건만 셉니다. 다시 지급하면 새 `awardId`와 다음 `awardSequence`로 `badge.award.granted.v1`을 발행합니다. 회수된 `awardId`는 다시 쓰지 않습니다.

### Flyway V13 배포와 롤백

V13은 `badge_award`에 회수 열(모두 NULL 허용, 기본값 없음)과 `revocation_id` 유니크 인덱스를 추가하고, `admin_audit_record` 테이블을 만듭니다. 기존 지급 건은 모두 활성 상태로 남습니다.

- 무중단 적용: V13은 Flyway 트랜잭션 하나로 실행합니다. 첫 `ALTER TABLE`이 `badge_award`에 `ACCESS EXCLUSIVE` 잠금을 잡고 마이그레이션이 끝날 때까지 유지하므로, 그동안 이 테이블의 쓰기뿐 아니라 읽기(`/badges/me`, 배지 지급 포함)도 막힙니다. 열 추가 자체는 카탈로그만 바꾸지만, 같은 문장에서 추가하는 CHECK 제약(`reason_code`, `badge_award_revocation_complete`, `NOT VALID` 없음)은 기존 행 전체를 검증하는 스캔을 하고, 이어지는 `revocation_id` 유니크 인덱스 생성(`CONCURRENTLY` 없음)도 테이블 전체를 읽습니다. `admin_audit_record`는 새 테이블이라 잠금 영향이 없습니다. 잠금 대기는 최대 5초(`lock_timeout = '5s'`)이며, 시간 초과 시 차단 트랜잭션이 끝난 뒤 다시 적용합니다. 지급 이력이 커진 뒤라면 CHECK 제약을 `NOT VALID`로 추가한 뒤 별도로 `VALIDATE CONSTRAINT`하고, 인덱스를 `CONCURRENTLY`로 미리 만드는 비트랜잭션 마이그레이션으로 나눕니다.
- 혼재 실행: 구버전은 회수 열을 읽지 않으므로 V13 스키마에서 동작합니다. 다만 구버전은 회수된 지급 건을 `/badges/me`에 보여 주고 `max_award_count`에 포함하므로, flag는 모든 인스턴스가 새 버전이 된 뒤 켭니다.
- 롤백: flag를 끄고 애플리케이션만 되돌립니다. 이벤트가 이미 발행되었을 수 있으므로 회수 열·감사 기록은 지우지 않습니다.

### 배지 정의 비활성화 일괄 회수 (Flyway V14)

reward 내부의 `DeactivateBadge`는 `DeactivateTitle`과 같은 방식입니다. 배지 정의를 비활성화해 새 지급을 막은 뒤, 활성 지급 건을 ID 순으로 배치(`REWARD_BADGE_DEACTIVATION_BATCH_SIZE`, 기본 500건)마다 별도 트랜잭션으로 회수합니다. 회수마다 `DEFINITION_DEACTIVATED` 이벤트와 감사 기록을 한 건씩 남기고, 유발한 이벤트 또는 명령 ID를 `causationid`로 넣습니다. 근거 ID와 행위자가 필수이며, 중간에 실패하면 같은 인자로 다시 호출해 남은 지급 건부터 이어서 회수합니다. 배지 회수 flag가 OFF이면 정의도 바꾸지 않고 거부합니다. HTTP API는 없습니다.

- 새 지급 차단은 `status`가 아니라 V14의 `badge_definition.deactivated_at`으로 판정합니다. 배지 지급은 원래 `status`를 보지 않고, 첫 지급이 암묵 등록한 정의는 기본값이 `INACTIVE`이므로 `status`로 막으면 기존 지급이 중단됩니다. 기존 정의는 `NULL`로 남아 지급 동작이 바뀌지 않습니다.
- 비활성화한 배지는 자동 지급과 SYSTEM 지급 모두 상한 도달과 같이 예외 없이 건너뜁니다(`null`). 같은 완료의 XP·포인트와 다른 배지는 그대로 지급합니다. 진행 중이던 지급은 먼저 커밋된 뒤 함께 회수됩니다.
- `deactivated_at`이 있으면 `status`를 `ACTIVE`로 바꿀 수 없습니다(CHECK). 다시 쓰려면 운영자가 `deactivated_at`을 함께 비워야 하며, 이미 회수된 지급 건은 되살아나지 않습니다.
- 무중단 적용: V14는 Flyway 트랜잭션 하나로 실행합니다. `badge_definition`의 `ACCESS EXCLUSIVE` 잠금을 `badge_award` 인덱스 생성(`CONCURRENTLY` 없음)이 끝날 때까지 유지하므로, 그동안 `badge_award` 쓰기뿐 아니라 배지 정의를 읽는 공개 목록·`/badges/me`·공개 보상 확인도 막힙니다. 지급 이력이 커진 뒤라면 인덱스를 `CONCURRENTLY`로 미리 만드는 비트랜잭션 마이그레이션으로 나눕니다. 잠금 대기는 최대 5초입니다.
- 혼재 실행: 구버전은 `deactivated_at`을 보지 않고 지급하므로, 비활성화는 모든 인스턴스가 새 버전이 된 뒤 실행합니다. 애플리케이션을 롤백하면 비활성화한 배지가 다시 지급될 수 있습니다.

## 본인 컬렉션의 "회수됨" 표시 (D-V41-59)

`GET /api/v1/badges/me`와 `GET /api/v1/titles/me`는 회수된 지급 건도 이력으로 반환합니다. 모든 항목에 `revokedAt`이 있으며, `null`이면 보유 중이고 값이 있으면 "회수됨"입니다. 회수 뒤 다시 지급받으면 두 지급 건이 각각 나옵니다. 사유 코드, 근거 ID, 행위자는 반환하지 않습니다.

> **호출자 주의:** 이 목록의 항목을 모두 보유 중으로 취급하면 안 됩니다. 장착 후보와 보유 개수는 `revokedAt`이 `null`인 항목만 씁니다.

회수된 지급 건은 본인에게만 보입니다. 공개 목록·커서, 배지 공개 보상 확인, 다른 사용자의 목록은 회수 전후 응답이 같고, 타인의 지급 건 커서는 없는 ID와 같은 400 `PAGINATION_CURSOR_INVALID`입니다. 숨김·미출시 정의도 마찬가지입니다.

## common-contracts 의존성

테스트는 `com.github.teamjegl:common-contracts:1.7.0`을 mavenLocal에서 받습니다. 로컬에서는 platform-common의 `common-contracts/v1.7.0` 태그를 체크아웃해 `./gradlew --no-daemon :common-contracts:publishToMavenLocal`로 먼저 설치합니다. CI workflow의 platform-common ref도 같은 태그 커밋이어야 합니다.
