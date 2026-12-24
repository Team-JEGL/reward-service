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

class DefinitionRarityMigrationTest {
    @Test
    fun `V12 adds 5-tier rarity defaulting to COMMON without touching existing definitions`() {
        PostgreSQLContainer("postgres:17.7-alpine").use { postgres ->
            postgres.start()
            val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            migrate(dataSource, "11")
            val jdbc = JdbcTemplate(dataSource)
            val badges = List(2) { UUID.randomUUID() }
            val titles = List(2) { UUID.randomUUID() }
            badges.forEachIndexed { index, id ->
                jdbc.update(
                    "INSERT INTO badge_definition (id, code, status) VALUES (?, ?, 'ACTIVE')",
                    id,
                    "BXX${index + 1}",
                )
            }
            titles.forEachIndexed { index, id ->
                jdbc.update(
                    """
                    INSERT INTO title_definition (id, code, names, text_style_key, status)
                    VALUES (?, ?, '{"en":"Fake"}'::jsonb, 'ink', 'ACTIVE')
                    """.trimIndent(),
                    id,
                    "TXX${index + 1}",
                )
            }
            val before = tables.associateWith { jdbc.queryForList("SELECT * FROM $it ORDER BY id") }

            migrate(dataSource, "12")

            listOf("badge_definition" to badges, "title_definition" to titles).forEach { (table, ids) ->
                val after = jdbc.queryForList("SELECT * FROM $table ORDER BY id")
                assertThat(after.map { it - "rarity" }).isEqualTo(before[table])
                assertThat(after).allSatisfy { assertThat(it).containsEntry("rarity", "COMMON") }

                validRarities.forEach { rarity ->
                    jdbc.update("UPDATE $table SET rarity = ? WHERE id = ?", rarity, ids[0])
                    assertThat(
                        jdbc.queryForObject("SELECT rarity FROM $table WHERE id = ?", String::class.java, ids[0]),
                    ).isEqualTo(rarity)
                }

                listOf("common", "MYTHIC", "UNIQUE", "", null).forEach { invalid ->
                    assertThrows<DataIntegrityViolationException> {
                        jdbc.update("UPDATE $table SET rarity = ? WHERE id = ?", invalid, ids[1])
                    }
                }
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
        val validRarities = listOf("COMMON", "UNCOMMON", "RARE", "EPIC", "LEGENDARY")
    }
}
