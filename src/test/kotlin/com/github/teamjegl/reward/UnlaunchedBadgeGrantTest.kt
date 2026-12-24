package com.github.teamjegl.reward

import com.github.teamjegl.reward.application.CompletionReward
import com.github.teamjegl.reward.application.GrantBadge
import com.github.teamjegl.reward.application.GrantCompletionReward
import com.github.teamjegl.reward.application.GrantSystemBadge
import com.github.teamjegl.reward.application.RewardService
import com.github.teamjegl.reward.application.SKIPPED_BADGE_GRANTS
import com.github.teamjegl.reward.domain.Asset
import com.github.teamjegl.reward.domain.BadgeGrant
import com.github.teamjegl.reward.domain.BadgeSourceType
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.SystemBadgeGrant
import com.github.teamjegl.reward.domain.newId
import io.micrometer.core.instrument.Metrics
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.extension.ExtendWith
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.system.CapturedOutput
import org.springframework.boot.test.system.OutputCaptureExtension
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import java.sql.Types
import java.util.UUID

/**
 * D-V41-110: only a SYSTEM grant (ADMIN_GRANT via [GrantSystemBadge]) may award an unlaunched badge. Automatic grants
 * skip it without an exception, so the rest of the same transaction commits, and nothing is kept for a retroactive
 * award.
 */
@SpringBootTest
@ExtendWith(OutputCaptureExtension::class)
class UnlaunchedBadgeGrantTest
    @Autowired
    constructor(
        private val db: JdbcClient,
        private val completions: GrantCompletionReward,
        private val badges: GrantBadge,
        private val systemBadges: GrantSystemBadge,
        private val rewards: RewardService,
    ) {
        private val meters = SimpleMeterRegistry()
        private val created = mutableListOf<UUID>()

        @BeforeEach
        fun attachMeters() {
            Metrics.addRegistry(meters)
        }

        @AfterEach
        fun detachMeters() {
            Metrics.removeRegistry(meters)
            if (created.isNotEmpty()) {
                db.sql("DELETE FROM badge_award WHERE badge_id IN (:ids)").param("ids", created).update()
                db.sql("DELETE FROM badge_definition WHERE id IN (:ids)").param("ids", created).update()
                created.clear()
            }
        }

        @Test
        fun `completion skips unlaunched badges and commits XP, points and inbox`(output: CapturedOutput) {
            val unlaunched = define(hidden = false, launched = false, code = "BXX91")
            val hiddenUnlaunched = define(hidden = true, launched = false, code = "BXX92")
            val launched = define(hidden = false, launched = true)
            val event =
                CompletionReward(
                    newId(),
                    newId(),
                    newId(),
                    experience = 5,
                    points = 7,
                    badgeIds = setOf(unlaunched, hiddenUnlaunched, launched),
                )

            completions.grant(event)

            assertThat(rewards.summary(event.userId).totalExperience).isEqualTo(5)
            assertThat(rewards.summary(event.userId).pointBalance).isEqualTo(7)
            assertThat(rewards.page(event.userId, Asset.EXPERIENCE, null, 10).items).hasSize(1)
            assertThat(count("SELECT count(*) FROM reward_inbox WHERE event_id = ?", event.eventId)).isEqualTo(1)
            assertThat(count("SELECT count(*) FROM reward_completion WHERE completion_id = ?", event.completionId))
                .isEqualTo(1)
            assertThat(awards(event.userId)).containsExactly(launched)
            assertThat(outboxBadgeEvents(event.userId)).isEqualTo(1)
            assertThat(skipped(unlaunched, BadgeSourceType.CHALLENGE_COMPLETION)).isEqualTo(1.0)
            assertThat(skipped(hiddenUnlaunched, BadgeSourceType.CHALLENGE_COMPLETION)).isEqualTo(1.0)
            assertThat(skipped(launched, BadgeSourceType.CHALLENGE_COMPLETION)).isZero()
            assertThat(output.out)
                .contains(unlaunched.toString(), hiddenUnlaunched.toString())
                .doesNotContain("BXX91", "BXX92")
        }

        @Test
        fun `a skipped badge is not awarded retroactively after launch`() {
            val badge = define(hidden = false, launched = false)
            val event = CompletionReward(newId(), newId(), newId(), experience = 3, points = 0, badgeIds = setOf(badge))
            completions.grant(event)

            launch(badge)
            completions.grant(event)
            completions.grant(event.copy(eventId = newId()))

            assertThat(awards(event.userId)).isEmpty()
            assertThat(rewards.summary(event.userId).totalExperience).isEqualTo(3)
        }

        @Test
        fun `a launched hidden badge can still be granted automatically`() {
            val badge = define(hidden = true, launched = true)
            val event = CompletionReward(newId(), newId(), newId(), experience = 0, points = 0, badgeIds = setOf(badge))

            completions.grant(event)

            assertThat(awards(event.userId)).containsExactly(badge)
        }

        @Test
        fun `level increase grants skip an unlaunched badge without throwing`() {
            val badge = define(hidden = false, launched = false)
            val grant = grant(badge, BadgeSourceType.LEVEL_INCREASE)

            assertThat(badges.grant(grant, causationId = newId())).isNull()

            assertThat(awards(grant.userId)).isEmpty()
            assertThat(skipped(badge, BadgeSourceType.LEVEL_INCREASE)).isEqualTo(1.0)
        }

        @Test
        fun `automatic grant path rejects ADMIN_GRANT structurally`() {
            val badge = define(hidden = false, launched = false)
            val grant = grant(badge, BadgeSourceType.ADMIN_GRANT)

            assertThrows<IllegalArgumentException> { badges.grant(grant, causationId = newId()) }
            assertThat(awards(grant.userId)).isEmpty()
        }

        @Test
        fun `a SYSTEM grant awards unlaunched badges, hidden or not`() {
            listOf(false, true).forEach { hidden ->
                val badge = define(hidden = hidden, launched = false)
                val request = SystemBadgeGrant(newId(), badge, newId(), null, BadgeVisibility.PUBLIC, newId())

                val award = systemBadges.grant(request)

                assertThat(award?.grant).isEqualTo(request.toBadgeGrant())
                assertThat(awards(request.userId)).containsExactly(badge)
                assertThat(skipped(badge, BadgeSourceType.ADMIN_GRANT)).isZero()
            }
        }

        private fun grant(
            badge: UUID,
            source: BadgeSourceType,
        ) = BadgeGrant(newId(), badge, newId(), null, BadgeVisibility.PUBLIC, source, newId())

        private fun define(
            hidden: Boolean,
            launched: Boolean,
            code: String? = null,
        ): UUID =
            newId().also {
                db
                    .sql(
                        """
                        INSERT INTO badge_definition (id, code, status, condition_visibility, launch_flag)
                        VALUES (:id, :code, 'ACTIVE', :visibility, :launched)
                        """.trimIndent(),
                    ).param("id", it)
                    .param("code", code, Types.VARCHAR)
                    .param("visibility", if (hidden) "HIDDEN" else "PUBLIC")
                    .param("launched", launched)
                    .update()
                created.add(it)
            }

        private fun launch(badge: UUID) {
            db.sql("UPDATE badge_definition SET launch_flag = TRUE WHERE id = ?").param(badge).update()
        }

        private fun awards(user: UUID): List<UUID> =
            db
                .sql("SELECT badge_id FROM badge_award WHERE user_id = ? ORDER BY badge_id")
                .param(user)
                .query { row, _ -> row.getObject("badge_id", UUID::class.java) }
                .list()

        private fun outboxBadgeEvents(user: UUID): Long =
            count(
                """
                SELECT count(*) FROM outbox_event o JOIN badge_award a ON o.partition_key = a.id::text
                WHERE a.user_id = ?
                """.trimIndent(),
                user,
            )

        private fun count(
            sql: String,
            id: UUID,
        ): Long =
            db
                .sql(sql)
                .param(id)
                .query(Long::class.javaObjectType)
                .single()

        private fun skipped(
            badge: UUID,
            source: BadgeSourceType,
        ): Double =
            meters
                .find(SKIPPED_BADGE_GRANTS)
                .tags("reason", "UNLAUNCHED", "source", source.name, "badgeId", badge.toString())
                .counter()
                ?.count() ?: 0.0

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
