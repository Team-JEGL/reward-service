package com.github.teamjegl.reward

import com.github.teamjegl.reward.adapter.RewardController
import com.github.teamjegl.reward.application.LevelPolicySettings
import com.github.teamjegl.reward.application.RewardResultEvents
import com.github.teamjegl.reward.application.RewardService
import com.github.teamjegl.reward.application.RewardStore
import com.github.teamjegl.reward.domain.Asset
import com.github.teamjegl.reward.domain.LedgerEntry
import com.github.teamjegl.reward.domain.LevelPolicy
import com.github.teamjegl.reward.domain.LevelStanding
import com.github.teamjegl.reward.domain.LevelThreshold
import com.github.teamjegl.reward.domain.Mutation
import com.github.teamjegl.reward.domain.RewardSummary
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.security.oauth2.jwt.Jwt
import java.util.UUID

class LevelPolicyTest {
    @Test
    fun `unconfigured policy is reported and level fields are omitted`() {
        val resultEvents = RewardResultEvents { error("Unexpected event") }
        val rewards = RewardService(SummaryStore, LevelPolicySettings(), resultEvents)
        assertThatThrownBy { rewards.levelPolicy() }.hasMessage("REWARD_LEVEL_POLICY_UNCONFIGURED")
        val user = newId()
        val jwt =
            Jwt
                .withTokenValue("token")
                .header("alg", "RS256")
                .subject(user.toString())
                .build()
        val summary = RewardController(rewards).summary(jwt)
        assertThat(summary).containsOnlyKeys("userId", "totalExperience", "pointBalance")
        assertThat(summary["totalExperience"]).isEqualTo(7L)
    }

    @Test
    fun `standing follows thresholds and has no next level at the maximum`() {
        val policy = LevelPolicy(2, levels(0L, 100L, 300L))
        assertThat(policy.maxLevel).isEqualTo(2)
        assertThat(policy.standing(0)).isEqualTo(LevelStanding(0, 2, 100))
        assertThat(policy.standing(299)).isEqualTo(LevelStanding(1, 2, 300))
        assertThat(policy.standing(300)).isEqualTo(LevelStanding(2, 2, null))
        assertThat(LevelPolicySettings(2, levels(0L, 100L, 300L)).policy()).isEqualTo(policy)
    }

    @Test
    fun `invalid or partial policies are rejected`() {
        val invalid =
            listOf(
                { LevelPolicy(0, levels(0L, 1L)) },
                { LevelPolicy(1, emptyList()) },
                { LevelPolicy(1, listOf(LevelThreshold(-1, 0), LevelThreshold(0, 1))) },
                { LevelPolicy(1, levels(1L, 2L)) },
                { LevelPolicy(1, levels(0L)) },
                { LevelPolicy(1, levels(0L, 5L, 5L)) },
                { LevelPolicy(1, listOf(LevelThreshold(0, 0), LevelThreshold(2, 1))) },
                { LevelPolicySettings(null, levels(0L, 1L)).policy() },
            )
        for (build in invalid) {
            assertThatThrownBy { build() }.isInstanceOf(IllegalArgumentException::class.java)
        }
    }

    private fun levels(vararg required: Long) = required.mapIndexed { level, xp -> LevelThreshold(level, xp) }

    private object SummaryStore : RewardStore {
        override fun lockRequest(mutation: Mutation): LedgerEntry? = error("unused")

        override fun lockAccount(
            userId: UUID,
            asset: Asset,
        ): Long = error("unused")

        override fun save(entry: LedgerEntry): Unit = error("unused")

        override fun summary(userId: UUID) = RewardSummary(userId, 7, 3)

        override fun entries(
            userId: UUID,
            asset: Asset,
            before: UUID?,
            limit: Int,
        ): List<LedgerEntry> = error("unused")
    }
}
