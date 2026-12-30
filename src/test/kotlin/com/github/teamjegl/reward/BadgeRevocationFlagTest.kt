package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.application.BadgeAwardStore
import com.github.teamjegl.reward.application.BadgeRevocationDisabled
import com.github.teamjegl.reward.application.BadgeRevocationFlag
import com.github.teamjegl.reward.application.DeactivateBadge
import com.github.teamjegl.reward.application.DefinitionExposureEvents
import com.github.teamjegl.reward.application.GrantSystemBadge
import com.github.teamjegl.reward.application.RevocationActor
import com.github.teamjegl.reward.application.RevokeBadge
import com.github.teamjegl.reward.domain.BadgeRevocationReason.OPERATOR_REVOKED
import com.github.teamjegl.reward.domain.BadgeRevocationRequest
import com.github.teamjegl.reward.domain.BadgeVisibility
import com.github.teamjegl.reward.domain.SystemBadgeGrant
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.Mockito.mock
import org.mockito.Mockito.verifyNoInteractions
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.PlatformTransactionManager
import java.lang.reflect.Proxy
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.UUID

/** With the flag left at its default the revocation API changes nothing and publishes nothing. */
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = [
        "spring.flyway.schemas=badge_revoke_off_test",
        "spring.datasource.hikari.schema=badge_revoke_off_test",
    ],
)
class BadgeRevocationFlagTest
    @Autowired
    constructor(
        private val flag: BadgeRevocationFlag,
        private val grantBadge: GrantSystemBadge,
        private val revokeBadge: RevokeBadge,
        private val deactivateBadge: DeactivateBadge,
        private val store: BadgeAwardStore,
        private val db: JdbcClient,
        @LocalServerPort private val port: Int,
    ) {
        private val json = ObjectMapper()
        private val http = HttpClient.newHttpClient()

        @BeforeEach
        fun clear() {
            db.sql("TRUNCATE badge_award, badge_definition, outbox_event, admin_audit_record").update()
        }

        @Test
        fun `the flag is off by default and only an explicit true turns it on`() {
            assertThat(flag.enabled).isFalse()
            assertThat(BadgeRevocationFlag("true").enabled).isTrue()
            assertThat(BadgeRevocationFlag(" true ").enabled).isTrue()
            listOf("", "false", "TRUE", "True", "yes", "1", "on", "ture").forEach {
                assertThat(BadgeRevocationFlag(it).enabled).describedAs(it).isFalse()
            }
        }

        @Test
        fun `flag off revokes nothing and writes no event or audit record`() {
            val award = grant("PUBLIC")
            val request = BadgeRevocationRequest(newId(), award, OPERATOR_REVOKED, newId())
            val actor = RevocationActor(newId(), newId())
            assertThrows<BadgeRevocationDisabled> { revokeBadge.revoke(request, actor) }

            assertThat(store.find(award)!!.revocation).isNull()
            assertThat(count("SELECT count(*) FROM outbox_event WHERE payload LIKE '%badge.award.revoked.v1%'"))
                .isZero()
            assertThat(count("SELECT count(*) FROM admin_audit_record")).isZero()
        }

        @Test
        fun `flag off leaves a deactivated definition and its awards unchanged`() {
            val award = store.find(grant("PUBLIC"))!!
            assertThrows<BadgeRevocationDisabled> {
                deactivateBadge.deactivate(award.grant.badgeId, newId(), newId(), RevocationActor(newId(), newId()))
            }
            assertThat(store.find(award.grant.awardId)).isEqualTo(award)
            assertThat(count("SELECT count(*) FROM badge_definition WHERE deactivated_at IS NOT NULL")).isZero()
        }

        @Test
        fun `flag off fails before a transaction or connection is opened`() {
            val revoke =
                RevokeBadge(
                    untouched(),
                    untouched(),
                    untouched(),
                    BadgeRevocationFlag("false"),
                    untouched<PlatformTransactionManager>(),
                )
            val request = BadgeRevocationRequest(newId(), newId(), OPERATOR_REVOKED, newId())
            val actor = RevocationActor(newId(), newId())
            assertThrows<BadgeRevocationDisabled> { revoke.revoke(request, actor) }
            val exposures = mock(DefinitionExposureEvents::class.java)
            val deactivate =
                DeactivateBadge(untouched(), revoke, exposures, BadgeRevocationFlag("false"), untouched(), 1)
            assertThrows<BadgeRevocationDisabled> { deactivate.deactivate(newId(), newId(), newId(), actor) }
            verifyNoInteractions(exposures)
        }

        @Test
        fun `flag off answers the same for every award, known or not`() {
            val awards = listOf(grant("PUBLIC"), grant("HIDDEN"), newId())
            val answers =
                awards.map { award ->
                    val response = post(award)
                    "${response.statusCode()} ${response.body().replace(award.toString(), "{id}")}"
                }
            assertThat(answers.distinct()).hasSize(1)
            assertThat(answers.first()).startsWith("503 ")
            assertThat(json.readTree(answers.first().substringAfter(' '))["code"].asText())
                .isEqualTo("BADGE_REVOCATION_DISABLED")
            assertThat(count("SELECT count(*) FROM badge_award WHERE revoked_at IS NOT NULL")).isZero()
            assertThat(count("SELECT count(*) FROM outbox_event WHERE payload LIKE '%badge.award.revoked.v1%'"))
                .isZero()
        }

        /** A collaborator that fails the test on any call, including the transaction manager's getTransaction. */
        private inline fun <reified T : Any> untouched(): T =
            Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, _ ->
                throw AssertionError("${T::class.simpleName}.${method.name} called while the flag is OFF")
            } as T

        private fun count(sql: String) = db.sql(sql).query(Int::class.java).single()

        private fun grant(conditionVisibility: String): UUID {
            val badge = newId()
            db
                .sql(
                    """
                    INSERT INTO badge_definition (id, status, condition_visibility, names)
                    VALUES (:id, 'ACTIVE', :visibility, '{"en-US":"Fake"}'::jsonb)
                    """.trimIndent(),
                ).param("id", badge)
                .param("visibility", conditionVisibility)
                .update()
            val grant = SystemBadgeGrant(newId(), badge, newId(), null, BadgeVisibility.PUBLIC, newId())
            return checkNotNull(grantBadge.grant(grant)).grant.awardId
        }

        private fun post(award: UUID): HttpResponse<String> {
            val body = """{"revocationId":"${newId()}","reasonCode":"OPERATOR_REVOKED","evidenceId":"${newId()}"}"""
            val request =
                HttpRequest
                    .newBuilder(URI("http://localhost:$port/api/v1/admin/badge-awards/$award/revocations"))
                    .header("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer ${MockIssuer.token(ADMIN, "badge:manage", user = true)}")
                    .timeout(Duration.ofSeconds(10))
                    .POST(HttpRequest.BodyPublishers.ofString(body))
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString())
        }

        companion object {
            private val ADMIN = newId().toString()

            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
