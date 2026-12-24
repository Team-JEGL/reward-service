package com.github.teamjegl.reward

import org.assertj.core.api.Assertions.assertThat
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.testcontainers.postgresql.PostgreSQLContainer
import java.util.UUID

class DefinitionCodeMigrationTest {
    @Test
    fun `V11 adds a nullable, unique, immutable code without touching existing definitions`() {
        PostgreSQLContainer("postgres:17.7-alpine").use { postgres ->
            postgres.start()
            val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            migrate(dataSource, "10")
            val jdbc = JdbcTemplate(dataSource)
            val badges = List(2) { UUID.randomUUID() }
            val titles = List(2) { UUID.randomUUID() }
            badges.forEach { jdbc.update("INSERT INTO badge_definition (id, status) VALUES (?, 'ACTIVE')", it) }
            titles.forEach {
                jdbc.update(
                    """
                    INSERT INTO title_definition (id, names, text_style_key, status)
                    VALUES (?, '{"en":"Fake"}'::jsonb, 'ink', 'ACTIVE')
                    """.trimIndent(),
                    it,
                )
            }
            val before = tables.associateWith { jdbc.queryForList("SELECT * FROM $it ORDER BY id") }

            migrate(dataSource, "11")

            listOf("badge_definition" to badges, "title_definition" to titles).forEach { (table, ids) ->
                val after = jdbc.queryForList("SELECT * FROM $table ORDER BY id")
                assertThat(after.map { it - "code" }).isEqualTo(before[table])
                assertThat(after).allSatisfy { assertThat(it).containsEntry("code", null) }

                val prefix = if (table == "badge_definition") "BXX" else "TXX"
                jdbc.update("UPDATE $table SET code = ? WHERE id = ?", "${prefix}1", ids[0])
                assertThrows<DataIntegrityViolationException> {
                    jdbc.update("UPDATE $table SET code = ? WHERE id = ?", "${prefix}1", ids[1])
                }
                assertThrows<DataIntegrityViolationException> {
                    jdbc.update("UPDATE $table SET code = ? WHERE id = ?", "${prefix}2", ids[0])
                }
                assertThrows<DataIntegrityViolationException> {
                    jdbc.update("UPDATE $table SET code = NULL WHERE id = ?", ids[0])
                }
                listOf("lower", "X", "$prefix-1", "A".repeat(17)).forEach { invalid ->
                    assertThrows<DataIntegrityViolationException> {
                        jdbc.update("UPDATE $table SET code = ? WHERE id = ?", invalid, ids[1])
                    }
                }
                jdbc.update("UPDATE $table SET code = ? WHERE id = ?", "${prefix}1", ids[0])
                jdbc.update("UPDATE $table SET status = 'INACTIVE' WHERE id = ?", ids[0])
                assertThat(jdbc.queryForObject("SELECT code FROM $table WHERE id = ?", String::class.java, ids[0]))
                    .isEqualTo("${prefix}1")
            }
        }
    }

    private fun migrate(
        dataSource: DriverManagerDataSource,
        target: String,
    ) {
        Flyway
            .configure()
            .dataSource(dataSource)
            .target(target)
            .load()
            .migrate()
    }

    private companion object {
        val tables = listOf("badge_definition", "title_definition")
    }
}
