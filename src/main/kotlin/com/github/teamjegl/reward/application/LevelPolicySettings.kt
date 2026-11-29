package com.github.teamjegl.reward.application

import com.github.teamjegl.reward.domain.LevelPolicy
import com.github.teamjegl.reward.domain.LevelThreshold
import org.springframework.boot.context.properties.ConfigurationProperties

/** Empty until D-B05 fixes the level table. A partial or invalid table fails startup. */
@ConfigurationProperties("reward.level-policy")
data class LevelPolicySettings(
    val version: Int? = null,
    val levels: List<LevelThreshold> = emptyList(),
) {
    fun policy(): LevelPolicy? =
        if (version == null && levels.isEmpty()) {
            null
        } else {
            LevelPolicy(requireNotNull(version) { "reward.level-policy.version is required" }, levels)
        }
}
