package com.github.teamjegl.reward

import org.assertj.core.api.Assertions.assertThat
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.testcontainers.postgresql.PostgreSQLContainer
import java.sql.Connection
import java.sql.SQLException
import java.util.UUID

class TitleMigrationTest {
    @Test
    fun `V8 preserves badge data and enforces title definitions and award uniqueness`() {
        PostgreSQLContainer("postgres:17.7-alpine").use { postgres ->
            postgres.start()
            val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            Flyway
                .configure()
                .dataSource(dataSource)
                .target("7")
                .load()
                .migrate()
            val jdbc = JdbcTemplate(dataSource)
            jdbc.update("INSERT INTO badge_definition (id) VALUES (?)", UUID.randomUUID())
            val badges = jdbc.queryForList("SELECT * FROM badge_definition")

            val flyway =
                Flyway
                    .configure()
                    .dataSource(dataSource)
                    .target("8")
                    .load()
            flyway.migrate()

            assertThat(
                flyway
                    .info()
                    .current()
                    .version.version,
            ).isEqualTo("8")
            assertThat(jdbc.queryForList("SELECT * FROM badge_definition")).isEqualTo(badges)
            val titleId = UUID.randomUUID()
            jdbc.update(
                """
                INSERT INTO title_definition (id, names, text_style_key)
                VALUES (?, '{"ko":"탐험가","en":"Explorer"}'::jsonb, 'ink_2026')
                """.trimIndent(),
                titleId,
            )
            assertThat(jdbc.queryForMap("SELECT * FROM title_definition WHERE id = ?", titleId))
                .containsEntry("appearance_version", 1)
                .containsEntry("status", "INACTIVE")
                .containsEntry("theme_key", null)
                .containsEntry("ornament_key", null)

            dataSource.connection.use { connection ->
                assertDefinitionConstraints(connection, titleId)
                assertAwardConstraints(connection, titleId)
            }
        }
    }

    @Test
    fun `V9 keeps existing awards active and limits uniqueness to active awards`() {
        PostgreSQLContainer("postgres:17.7-alpine").use { postgres ->
            postgres.start()
            val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            Flyway
                .configure()
                .dataSource(dataSource)
                .target("8")
                .load()
                .migrate()
            val jdbc = JdbcTemplate(dataSource)
            val titleId = UUID.randomUUID()
            val userId = UUID.randomUUID()
            val awardId = UUID.randomUUID()
            jdbc.update(
                "INSERT INTO title_definition (id, names, text_style_key, status) " +
                    "VALUES (?, '{\"en\":\"E\"}', 'ink', 'ACTIVE')",
                titleId,
            )
            jdbc.update(INSERT_AWARD, awardId, titleId, userId, UUID.randomUUID())
            val before = jdbc.queryForMap("SELECT * FROM title_award WHERE id = ?", awardId)

            val flyway =
                Flyway
                    .configure()
                    .dataSource(dataSource)
                    .target("9")
                    .load()
            flyway.migrate()

            assertThat(
                flyway
                    .info()
                    .current()
                    .version.version,
            ).isEqualTo("9")
            val after = jdbc.queryForMap("SELECT * FROM title_award WHERE id = ?", awardId)
            assertThat(after).containsAllEntriesOf(before)
            listOf("revocation_id", "reason_code", "revoked_at", "revocation_event_id", "causation_id")
                .forEach { assertThat(after[it]).describedAs(it).isNull() }
            dataSource.connection.use { assertRevocationConstraints(it, titleId, userId, awardId) }
        }
    }

    private fun assertRevocationConstraints(
        connection: Connection,
        titleId: UUID,
        userId: UUID,
        awardId: UUID,
    ) {
        // A second active award for the same user and title stays rejected.
        assertThat(connection.sqlState(INSERT_AWARD, UUID.randomUUID(), titleId, userId, UUID.randomUUID()))
            .isEqualTo("23505")
        // A partial or free-text revocation is rejected; a complete one ends the award.
        val partial = "UPDATE title_award SET revocation_id = ? WHERE id = ?"
        assertThat(connection.sqlState(partial, UUID.randomUUID(), awardId)).isEqualTo("23514")
        assertThat(connection.sqlState(REVOKE_AWARD, UUID.randomUUID(), "FREE_TEXT", UUID.randomUUID(), awardId))
            .isEqualTo("23514")
        val revocationId = UUID.randomUUID()
        assertThat(connection.sqlState(REVOKE_AWARD, revocationId, "OPERATOR_REVOKED", UUID.randomUUID(), awardId))
            .isNull()
        // The title can be granted again under a new award, and a revocation ID belongs to one award.
        val regrant = UUID.randomUUID()
        assertThat(connection.sqlState(INSERT_AWARD, regrant, titleId, userId, UUID.randomUUID())).isNull()
        assertThat(connection.sqlState(REVOKE_AWARD, revocationId, "POLICY_VIOLATION", UUID.randomUUID(), regrant))
            .isEqualTo("23505")
    }

    private fun Connection.sqlState(
        sql: String,
        vararg args: Any?,
    ): String? =
        prepareStatement(sql).use { stmt ->
            args.forEachIndexed { index, value -> stmt.setObject(index + 1, value) }
            runCatching { stmt.executeUpdate() }.exceptionOrNull()?.let { (it as SQLException).sqlState }
        }

    private fun assertDefinitionConstraints(
        connection: Connection,
        titleId: UUID,
    ) {
        val invalidAssignments =
            listOf(
                "text_style_key = '#ffaa00'",
                "text_style_key = 'ffaa00'",
                "text_style_key = 'face'",
                "text_style_key = 'AABBCC'",
                "text_style_key = 'https://example.com/style'",
                "theme_key = 'default'",
                "ornament_key = 'default'",
                "appearance_version = 0",
                "names = '{}'::jsonb",
                "names = '{\"ko\":1}'::jsonb",
                "status = 'UNKNOWN'",
            )
        for (assignment in invalidAssignments) {
            connection.prepareStatement("UPDATE title_definition SET $assignment WHERE id = ?").use { stmt ->
                stmt.setObject(1, titleId)
                val failure = assertThrows<SQLException> { stmt.executeUpdate() }
                assertThat(failure.sqlState).describedAs(assignment).isEqualTo("23514")
            }
        }
    }

    private fun assertAwardConstraints(
        connection: Connection,
        titleId: UUID,
    ) {
        connection
            .prepareStatement(
                """
                INSERT INTO title_award (id, title_id, user_id, idempotency_key, granted_at)
                VALUES (?, ?, ?, ?, now())
                """.trimIndent(),
            ).use { stmt ->
                val userId = UUID.randomUUID()
                stmt.setObject(1, UUID.randomUUID())
                stmt.setObject(2, titleId)
                stmt.setObject(3, userId)
                stmt.setObject(4, UUID.randomUUID())
                assertThat(stmt.executeUpdate()).isEqualTo(1)

                stmt.setObject(1, UUID.randomUUID())
                stmt.setObject(3, UUID.randomUUID())
                assertThat(assertThrows<SQLException> { stmt.executeUpdate() }.sqlState).isEqualTo("23505")

                stmt.setObject(3, userId)
                stmt.setObject(4, UUID.randomUUID())
                assertThat(assertThrows<SQLException> { stmt.executeUpdate() }.sqlState).isEqualTo("23505")
            }
    }
}

private const val INSERT_AWARD =
    "INSERT INTO title_award (id, title_id, user_id, idempotency_key, granted_at) VALUES (?, ?, ?, ?, now())"
private const val REVOKE_AWARD =
    "UPDATE title_award SET revocation_id = ?, reason_code = ?, revoked_at = now(), revocation_event_id = ? " +
        "WHERE id = ?"
