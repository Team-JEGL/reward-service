package com.github.teamjegl.reward

import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.testcontainers.postgresql.PostgreSQLContainer
import javax.sql.DataSource

class BadgeRevocationMigrationTest {
    @Test
    fun `V13 keeps existing awards active and accepts only complete revocations`() {
        PostgreSQLContainer("postgres:17.7-alpine").use { postgres ->
            postgres.start()
            val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            val jdbc = JdbcTemplate(dataSource)
            migrate(dataSource, "12")
            val badge = newId()
            val award = newId()
            jdbc.update("INSERT INTO badge_definition (id) VALUES (?)", badge)
            jdbc.update(
                """
                INSERT INTO badge_award
                    (id, badge_id, user_id, visibility, source_type, source_id, award_sequence, granted_at)
                VALUES (?, ?, ?, 'PUBLIC', 'ADMIN_GRANT', ?, 1, now())
                """.trimIndent(),
                award,
                badge,
                newId(),
                newId(),
            )

            migrate(dataSource, "13")

            val row = jdbc.queryForMap("SELECT revocation_id, reason_code, revoked_at FROM badge_award")
            assertThat(row.values).containsOnlyNulls()
            assertThrows<DataIntegrityViolationException> {
                jdbc.update("UPDATE badge_award SET revoked_at = now() WHERE id = ?", award)
            }
            assertThrows<DataIntegrityViolationException> {
                jdbc.update(
                    """
                    UPDATE badge_award SET revocation_id = ?, reason_code = 'FREE_TEXT', revoked_at = now(),
                        revocation_event_id = ? WHERE id = ?
                    """.trimIndent(),
                    newId(),
                    newId(),
                    award,
                )
            }
            val revoked =
                jdbc.update(
                    """
                    UPDATE badge_award SET revocation_id = ?, reason_code = 'POLICY_VIOLATION', revoked_at = now(),
                        revocation_event_id = ? WHERE id = ?
                    """.trimIndent(),
                    newId(),
                    newId(),
                    award,
                )
            assertThat(revoked).isEqualTo(1)
            assertAuditCodes(jdbc, award.toString())
        }
    }

    /** Audit reason and action columns accept codes only, never free text. */
    private fun assertAuditCodes(
        jdbc: JdbcTemplate,
        target: String,
    ) {
        val insert =
            """
            INSERT INTO admin_audit_record (id, actor_type, actor_id, action, target_namespace, target_type,
                target_id, reason, request_id, correlation_id, recorded_at)
            VALUES (?, 'USER', ?, 'BADGE_AWARD_REVOKED', 'reward', 'badge-award', ?, ?, ?, ?, now())
            """.trimIndent()
        assertThrows<DataIntegrityViolationException> {
            jdbc.update(insert, newId(), newId(), target, "free text", newId(), newId())
        }
        assertThat(jdbc.update(insert, newId(), newId(), target, "POLICY_VIOLATION", newId(), newId())).isEqualTo(1)
    }

    private fun migrate(
        dataSource: DataSource,
        target: String,
    ) {
        val flyway =
            Flyway
                .configure()
                .dataSource(dataSource)
                .target(target)
                .load()
        flyway.migrate()
        assertThat(
            flyway
                .info()
                .current()
                .version.version,
        ).isEqualTo(target)
    }
}
