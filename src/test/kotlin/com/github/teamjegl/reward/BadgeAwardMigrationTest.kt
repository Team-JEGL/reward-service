package com.github.teamjegl.reward

import com.github.teamjegl.reward.adapter.JdbcBadgeAwardStore
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import org.assertj.core.api.Assertions.assertThat
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.testcontainers.postgresql.PostgreSQLContainer
import java.sql.SQLException
import java.sql.Types
import java.util.UUID
import javax.sql.DataSource

class BadgeAwardMigrationTest {
    @Test
    fun `V6 backfills the badge definition and V7 preserves definitions and awards`() {
        PostgreSQLContainer("postgres:17.7-alpine").use { postgres ->
            postgres.start()
            val dataSource = DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
            val jdbc = JdbcTemplate(dataSource)
            migrate(dataSource, "5")

            val badgeId = seedRepeatedAwards(jdbc)
            val awards = jdbc.queryForList("SELECT * FROM badge_award ORDER BY award_sequence")
            val completions = jdbc.queryForList("SELECT * FROM reward_completion ORDER BY completion_id")

            migrate(dataSource, "6")

            assertThat(awards).hasSize(2)
            assertThat(jdbc.queryForList("SELECT * FROM badge_award ORDER BY award_sequence")).isEqualTo(awards)
            assertThat(
                jdbc.queryForList(
                    """
                    SELECT completion_id, user_id, experience, points
                    FROM reward_completion
                    WHERE badge_ids IS NULL
                    ORDER BY completion_id
                    """.trimIndent(),
                ),
            ).isEqualTo(completions)
            assertBadgeDefinition(jdbc, badgeId)
            assertAwardLimitConstraint(dataSource, badgeId)
            val definition = jdbc.queryForMap("SELECT id, max_award_count FROM badge_definition WHERE id = ?", badgeId)

            migrate(dataSource, "7")

            assertThat(jdbc.queryForList("SELECT * FROM badge_award ORDER BY award_sequence")).isEqualTo(awards)
            assertThat(jdbc.queryForMap("SELECT id, max_award_count FROM badge_definition WHERE id = ?", badgeId))
                .isEqualTo(definition)
            assertAppearanceDefaults(jdbc, badgeId)

            val grant =
                BadgeGrant(
                    awardId = UUID.fromString("01a22161-fe80-7000-8000-00000000a001"),
                    badgeId = UUID.fromString("01a22161-fe80-7000-8000-00000000a002"),
                    userId = UUID.fromString("01a22161-fe80-7000-8000-00000000a003"),
                    tier = "bronze",
                    visibility = BadgeVisibility.PUBLIC,
                    sourceType = BadgeSourceType.CHALLENGE_COMPLETION,
                    sourceId = UUID.fromString("01a22161-fe80-7000-8000-00000000a004"),
                )
            // The store targets the current schema with revocation columns (V13) and the deactivation marker (V14).
            migrate(dataSource, "14")
            assertThat(JdbcBadgeAwardStore(JdbcClient.create(dataSource)).insert(grant)).isNotNull()
            assertAppearanceDefaults(jdbc, grant.badgeId)
            assertAppearanceConstraints(dataSource, badgeId)
            assertThat(jdbc.update("UPDATE badge_definition SET theme_key = 'future-theme_25' WHERE id = ?", badgeId))
                .isEqualTo(1)
            assertThat(jdbc.queryForMap("SELECT theme_key FROM badge_definition WHERE id = ?", badgeId))
                .containsEntry("theme_key", "future-theme_25")
        }
    }

    private fun assertAppearanceDefaults(
        jdbc: JdbcTemplate,
        badgeId: UUID,
    ) {
        val definition =
            jdbc.queryForMap(
                """
                SELECT appearance_version, theme_key, status, names::text AS names,
                       icon_asset_ref, glow_style_key, ornament_key, hero_art_key, border_style_key, typography_key
                FROM badge_definition WHERE id = ?
                """.trimIndent(),
                badgeId,
            )
        assertThat(definition)
            .containsEntry("appearance_version", 1)
            .containsEntry("theme_key", "default")
            .containsEntry("status", "INACTIVE")
            .containsEntry("names", "{}")
            .containsEntry("icon_asset_ref", null)
            .containsEntry("glow_style_key", null)
            .containsEntry("ornament_key", null)
            .containsEntry("hero_art_key", null)
            .containsEntry("border_style_key", null)
            .containsEntry("typography_key", null)
    }

    private fun assertAppearanceConstraints(
        dataSource: DataSource,
        badgeId: UUID,
    ) {
        val invalidAssignments =
            listOf(
                "appearance_version = 0",
                "glow_style_key = '#ffaa00'",
                "names = '[]'::jsonb",
                """names = '{"ko": "배지", "en": 1}'::jsonb""",
            )
        dataSource.connection.use { connection ->
            for (assignment in invalidAssignments) {
                connection.prepareStatement("UPDATE badge_definition SET $assignment WHERE id = ?").use { update ->
                    update.setObject(1, badgeId)
                    val failure = assertThrows<SQLException> { update.executeUpdate() }
                    assertThat(failure.sqlState).describedAs(assignment).isEqualTo("23514")
                }
            }
        }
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
        val currentVersion = flyway.info().current().version
        assertThat(currentVersion.version).isEqualTo(target)
    }

    private fun seedRepeatedAwards(jdbc: JdbcTemplate): UUID {
        val userId = UUID.randomUUID()
        val badgeId = UUID.randomUUID()
        for (sequence in 1L..2L) {
            val completionId = UUID.randomUUID()
            jdbc.update(
                "INSERT INTO reward_completion (completion_id, user_id, experience, points) VALUES (?, ?, 10, 5)",
                completionId,
                userId,
            )
            jdbc.update(
                """
                INSERT INTO badge_award
                    (id, badge_id, user_id, tier, visibility, source_type, source_id, award_sequence, granted_at)
                VALUES (?, ?, ?, 'bronze', 'PUBLIC', 'CHALLENGE_COMPLETION', ?, ?, now())
                """.trimIndent(),
                UUID.randomUUID(),
                badgeId,
                userId,
                completionId,
                sequence,
            )
        }
        return badgeId
    }

    private fun assertBadgeDefinition(
        jdbc: JdbcTemplate,
        badgeId: UUID,
    ) {
        val definition = jdbc.queryForMap("SELECT id, max_award_count FROM badge_definition")
        assertThat(definition).containsEntry("id", badgeId).containsEntry("max_award_count", 1)
        jdbc.execute("UPDATE badge_definition SET max_award_count = DEFAULT")
        assertThat(jdbc.queryForMap("SELECT max_award_count FROM badge_definition")).containsEntry("max_award_count", 1)
    }

    private fun assertAwardLimitConstraint(
        dataSource: DataSource,
        badgeId: UUID,
    ) {
        dataSource.connection.use { connection ->
            connection.metaData.getPrimaryKeys(null, "public", "badge_definition").use { keys ->
                assertThat(keys.next()).isTrue()
                assertThat(keys.getString("COLUMN_NAME")).isEqualTo("id")
                assertThat(keys.next()).isFalse()
            }
            connection.prepareStatement("UPDATE badge_definition SET max_award_count = ? WHERE id = ?").use { update ->
                update.setObject(2, badgeId)
                update.setNull(1, Types.INTEGER)
                assertThat(update.executeUpdate()).isEqualTo(1)
                for (invalidLimit in listOf(0, -1)) {
                    update.setInt(1, invalidLimit)
                    val failure = assertThrows<SQLException> { update.executeUpdate() }
                    assertThat(failure.sqlState).isEqualTo("23514")
                }
            }
        }
    }
}
