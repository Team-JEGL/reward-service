package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.RevocationActor
import com.github.teamjegl.reward.application.RevokeTitle
import com.github.teamjegl.reward.domain.TitleAward
import com.github.teamjegl.reward.domain.TitleRevocationReason
import com.github.teamjegl.reward.domain.TitleRevocationRequest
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
 * Administrator title revocation (D-V41-59). `badge:manage` with MFA covers titles too (DL-R02). The response and
 * every error answer carry only the award and revocation IDs and codes, so they read the same for every kind of
 * title definition.
 */
@RestController
class AdminTitleController(
    private val revokeTitle: RevokeTitle,
) {
    @PostMapping("/api/v1/admin/title-awards/{awardId}/revocations")
    fun revoke(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable awardId: String,
        @RequestBody body: TitleRevocationBody,
    ): ResponseEntity<TitleRevocationResult> {
        val reason = adminReasons[body.reasonCode]
        valid(reason != null)
        val request =
            TitleRevocationRequest(
                revocationId = parseId(body.revocationId),
                awardId = parseId(awardId),
                reason = checkNotNull(reason),
                evidenceId = parseId(body.evidenceId),
            )
        val actor = RevocationActor(parseId(checkNotNull(jwt.subject)), newId())
        val award = revokeTitle.revoke(request, actor)
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(TitleRevocationResult.of(award))
    }

    private companion object {
        /** A definition deactivation revokes through its own flow with a causation ID, not through this API. */
        val adminReasons =
            listOf(TitleRevocationReason.OPERATOR_REVOKED, TitleRevocationReason.POLICY_VIOLATION)
                .associateBy { it.name }
    }
}

data class TitleRevocationBody(
    val revocationId: String,
    val reasonCode: String,
    val evidenceId: String,
)

data class TitleRevocationResult(
    val awardId: UUID,
    val revocationId: UUID,
    val reasonCode: String,
    val revokedAt: Instant,
) {
    companion object {
        fun of(award: TitleAward): TitleRevocationResult {
            val revocation = checkNotNull(award.revocation)
            return TitleRevocationResult(
                award.id,
                revocation.revocationId,
                revocation.reason.name,
                revocation.revokedAt,
            )
        }
    }
}
