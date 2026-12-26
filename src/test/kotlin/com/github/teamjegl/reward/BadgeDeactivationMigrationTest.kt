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

class BadgeDeactivationMigrationTest {
    @Test
    fun `V14 keeps every existing definition grantable and allows the marker only on inactive ones`() {
        PostgreSQLContainer("postgres:17.7-alpine").use { postgres ->
            postgres.start()
            val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            val jdbc = JdbcTemplate(dataSource)
            migrate(dataSource, "13")
            val active = newId()
            val implicit = newId()
            jdbc.update("INSERT INTO badge_definition (id, status) VALUES (?, 'ACTIVE')", active)
            jdbc.update("INSERT INTO badge_definition (id) VALUES (?)", implicit)
            val before = jdbc.queryForList("SELECT * FROM badge_definition ORDER BY id")

            migrate(dataSource, "14")

            val after = jdbc.queryForList("SELECT * FROM badge_definition ORDER BY id")
            assertThat(after.map { it["deactivated_at"] }).containsOnlyNulls()
            assertThat(after.map { it - "deactivated_at" }).isEqualTo(before)
            val mark = "UPDATE badge_definition SET deactivated_at = now() WHERE id = ?"
            assertThat(jdbc.update(mark, implicit)).isEqualTo(1)
            assertThrows<DataIntegrityViolationException> { jdbc.update(mark, active) }
        }
    }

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
