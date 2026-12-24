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

class DefinitionExposureMigrationTest {
    @Test
    fun `V10 keeps existing definitions publicly listed and constrains condition visibility`() {
        PostgreSQLContainer("postgres:17.7-alpine").use { postgres ->
            postgres.start()
            val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            Flyway
                .configure()
                .dataSource(dataSource)
                .target("9")
                .load()
                .migrate()
            val jdbc = JdbcTemplate(dataSource)
            val badge = UUID.randomUUID()
            val title = UUID.randomUUID()
            jdbc.update("INSERT INTO badge_definition (id, status) VALUES (?, 'ACTIVE')", badge)
            jdbc.update(
                """
                INSERT INTO title_definition (id, names, text_style_key, status)
                VALUES (?, '{"en":"Explorer"}'::jsonb, 'ink', 'ACTIVE')
                """.trimIndent(),
                title,
            )
            val badgesBefore = jdbc.queryForList("SELECT * FROM badge_definition")
            val titlesBefore = jdbc.queryForList("SELECT * FROM title_definition")

            Flyway
                .configure()
                .dataSource(dataSource)
                .target("10")
                .load()
                .migrate()

            listOf("badge_definition" to badgesBefore, "title_definition" to titlesBefore).forEach { (table, before) ->
                val after = jdbc.queryForList("SELECT * FROM $table")
                assertThat(after.map { it - "condition_visibility" - "launch_flag" }).isEqualTo(before)
                assertThat(after).allSatisfy {
                    assertThat(it).containsEntry("condition_visibility", "PUBLIC").containsEntry("launch_flag", true)
                }
                assertThrows<DataIntegrityViolationException> {
                    jdbc.update("UPDATE $table SET condition_visibility = 'SECRET'")
                }
                assertThrows<DataIntegrityViolationException> {
                    jdbc.update("UPDATE $table SET condition_visibility = NULL")
                }
                assertThrows<DataIntegrityViolationException> {
                    jdbc.update("UPDATE $table SET launch_flag = NULL")
                }
            }
            val indexes =
                jdbc.queryForList(
                    "SELECT indexname FROM pg_indexes WHERE tablename IN ('badge_definition', 'title_definition')",
                    String::class.java,
                )
            assertThat(indexes)
                .contains("badge_definition_listed_page_idx", "title_definition_listed_page_idx")
                .doesNotContain("badge_definition_public_page_idx", "title_definition_public_page_idx")
        }
    }
}
