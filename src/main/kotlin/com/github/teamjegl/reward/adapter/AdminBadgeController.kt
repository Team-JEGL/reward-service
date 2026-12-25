package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.BadgeRevocationActor
import com.github.teamjegl.reward.application.RevokeBadge
import com.github.teamjegl.reward.domain.BadgeAward
import com.github.teamjegl.reward.domain.BadgeRevocationReason
import com.github.teamjegl.reward.domain.BadgeRevocationRequest
import com.github.teamjegl.reward.domain.newId
import com.github.teamjegl.reward.domain.parseId
import com.github.teamjegl.reward.domain.valid
import org.springframework.http.CacheControl
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RestController
import java.time.Instant
import java.util.UUID

/**
 * Administrator badge revocation (D-V41-59, `badge:manage` with MFA). The response and every error answer carry
 * only the award and revocation IDs and codes, so they read the same for every kind of badge definition.
 */
@RestController
class AdminBadgeController(
    private val revokeBadge: RevokeBadge,
) {
    @PostMapping("/api/v1/admin/badge-awards/{awardId}/revocations")
    fun revoke(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable awardId: String,
        @RequestBody body: BadgeRevocationBody,
    ): ResponseEntity<BadgeRevocationResult> {
        val reason = adminReasons[body.reasonCode]
        valid(reason != null)
        val request =
            BadgeRevocationRequest(
                revocationId = parseId(body.revocationId),
                awardId = parseId(awardId),
                reason = checkNotNull(reason),
                evidenceId = parseId(body.evidenceId),
            )
        val actor = BadgeRevocationActor(parseId(checkNotNull(jwt.subject)), newId())
        val award = revokeBadge.revoke(request, actor)
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(BadgeRevocationResult.of(award))
    }

    private companion object {
        /** A definition deactivation revokes through its own flow with a causation ID, not through this API. */
        val adminReasons =
            listOf(BadgeRevocationReason.OPERATOR_REVOKED, BadgeRevocationReason.POLICY_VIOLATION)
                .associateBy { it.name }
    }
}

data class BadgeRevocationBody(
    val revocationId: String,
    val reasonCode: String,
    val evidenceId: String,
)

data class BadgeRevocationResult(
    val awardId: UUID,
    val revocationId: UUID,
    val reasonCode: String,
    val revokedAt: Instant,
) {
    companion object {
        fun of(award: BadgeAward): BadgeRevocationResult {
            val revocation = checkNotNull(award.revocation)
            return BadgeRevocationResult(
                award.grant.awardId,
                revocation.revocationId,
                revocation.reason.name,
                revocation.revokedAt,
            )
        }
    }
}
