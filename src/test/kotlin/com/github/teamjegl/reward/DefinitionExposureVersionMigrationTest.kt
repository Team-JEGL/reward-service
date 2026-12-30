package com.github.teamjegl.reward

import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Test
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.testcontainers.postgresql.PostgreSQLContainer
import java.util.UUID
import javax.sql.DataSource

class DefinitionExposureVersionMigrationTest {
    @Test
    fun `V15 keeps existing rows and accepts every write of the previous application version`() {
        PostgreSQLContainer("postgres:17.7-alpine").use { postgres ->
            postgres.start()
            val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            val jdbc = JdbcTemplate(dataSource)
            migrate(dataSource, "14")
            val existing = newId()
            jdbc.update("INSERT INTO badge_definition (id, status, code) VALUES (?, 'ACTIVE', 'BXX1')", existing)
            insertTitle(jdbc, newId())
            insertOutbox(jdbc)
            val tables = listOf("badge_definition", "title_definition", "outbox_event")
            val before = tables.map { jdbc.queryForList("SELECT * FROM $it") }

            migrate(dataSource, "15")

            val added = setOf("exposure_version", "exposure_changed_at", "lane")
            assertThat(tables.map { table -> jdbc.queryForList("SELECT * FROM $table").map { it - added } })
                .isEqualTo(before)
            for (table in tables.take(2)) {
                val row = jdbc.queryForList("SELECT * FROM $table").single()
                assertThat(row["exposure_version"]).isEqualTo(1L)
                assertThat(row["exposure_changed_at"]).isNotNull()
            }
            assertThat(jdbc.queryForList("SELECT lane FROM outbox_event", String::class.java)).containsOnly("DEFAULT")

            // Statements of the previous version, which does not know the new columns.
            val implicit = newId()
            jdbc.update("INSERT INTO badge_definition (id) VALUES (?) ON CONFLICT (id) DO NOTHING", implicit)
            insertTitle(jdbc, newId())
            insertOutbox(jdbc)
            assertThat(version(jdbc, implicit)).isGreaterThan(1)
            val deactivate = "UPDATE badge_definition SET status = 'INACTIVE', deactivated_at = now() WHERE id = ?"
            jdbc.update(deactivate, existing)
            assertThat(version(jdbc, existing)).isGreaterThan(version(jdbc, implicit))
        }
    }

    private fun version(
        jdbc: JdbcTemplate,
        id: UUID,
    ): Long =
        checkNotNull(
            jdbc.queryForObject("SELECT exposure_version FROM badge_definition WHERE id = ?", Long::class.java, id),
        )

    private fun insertTitle(
        jdbc: JdbcTemplate,
        id: UUID,
    ) = jdbc.update(
        "INSERT INTO title_definition (id, names, text_style_key) " +
            "VALUES (?, '{\"en\":\"Fake\"}', 'ink')",
        id,
    )

    private fun insertOutbox(jdbc: JdbcTemplate) =
        jdbc.update(
            "INSERT INTO outbox_event (id, topic, partition_key, payload, created_at) " +
                "VALUES (?, 't', 'k', '{}', now())",
            newId(),
        )

    private fun migrate(
        dataSource: DataSource,
        target: String,
    ) {
        Flyway
            .configure()
            .dataSource(dataSource)
            .target(target)
            .load()
            .migrate()
    }
}
