package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.application.DeactivateTitle
import com.github.teamjegl.reward.application.DefinitionExposureEvents
import com.github.teamjegl.reward.application.GrantTitle
import com.github.teamjegl.reward.application.RevocationActor
import com.github.teamjegl.reward.application.RevokeTitle
import com.github.teamjegl.reward.application.TitleAwardStore
import com.github.teamjegl.reward.application.TitleRevocationDisabled
import com.github.teamjegl.reward.application.TitleRevocationFlag
import com.github.teamjegl.reward.domain.TitleGrant
import com.github.teamjegl.reward.domain.TitleRevocationReason.OPERATOR_REVOKED
import com.github.teamjegl.reward.domain.TitleRevocationRequest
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
        "spring.flyway.schemas=title_revoke_off_test",
        "spring.datasource.hikari.schema=title_revoke_off_test",
    ],
)
class TitleRevocationFlagTest
    @Autowired
    constructor(
        private val flag: TitleRevocationFlag,
        private val grantTitle: GrantTitle,
        private val revokeTitle: RevokeTitle,
        private val deactivateTitle: DeactivateTitle,
        private val store: TitleAwardStore,
        private val db: JdbcClient,
        @LocalServerPort private val port: Int,
    ) {
        private val json = ObjectMapper()
        private val http = HttpClient.newHttpClient()

        @BeforeEach
        fun clear() {
            db.sql("TRUNCATE title_award, title_definition, outbox_event, admin_audit_record").update()
        }

        @Test
        fun `the flag is off by default and only an explicit true turns it on`() {
            assertThat(flag.enabled).isFalse()
            assertThat(TitleRevocationFlag("true").enabled).isTrue()
            assertThat(TitleRevocationFlag(" true ").enabled).isTrue()
            listOf("", "false", "TRUE", "True", "yes", "1", "on", "ture").forEach {
                assertThat(TitleRevocationFlag(it).enabled).describedAs(it).isFalse()
            }
        }

        @Test
        fun `flag off revokes nothing and writes no event or audit record`() {
            val award = grant("PUBLIC")
            val request = TitleRevocationRequest(newId(), award, OPERATOR_REVOKED, newId())
            val actor = RevocationActor(newId(), newId())
            assertThrows<TitleRevocationDisabled> { revokeTitle.revoke(request, actor) }

            assertThat(store.findById(award)!!.revocation).isNull()
            assertThat(count("SELECT count(*) FROM outbox_event WHERE payload LIKE '%title.award.revoked.v1%'"))
                .isZero()
            assertThat(count("SELECT count(*) FROM admin_audit_record")).isZero()
        }

        @Test
        fun `flag off leaves a deactivated definition and its awards unchanged`() {
            val award = store.findById(grant("PUBLIC"))!!
            assertThrows<TitleRevocationDisabled> {
                deactivateTitle.deactivate(award.grant.titleId, newId(), newId(), RevocationActor(newId(), newId()))
            }
            assertThat(store.findById(award.id)).isEqualTo(award)
            assertThat(count("SELECT count(*) FROM title_definition WHERE status = 'INACTIVE'")).isZero()
        }

        @Test
        fun `flag off fails before a transaction or connection is opened`() {
            val revoke =
                RevokeTitle(
                    untouched(),
                    untouched(),
                    untouched(),
                    TitleRevocationFlag("false"),
                    untouched<PlatformTransactionManager>(),
                )
            val request = TitleRevocationRequest(newId(), newId(), OPERATOR_REVOKED, newId())
            val actor = RevocationActor(newId(), newId())
            assertThrows<TitleRevocationDisabled> { revoke.revoke(request, actor) }
            val exposures = mock(DefinitionExposureEvents::class.java)
            val deactivate =
                DeactivateTitle(untouched(), revoke, exposures, TitleRevocationFlag("false"), untouched(), 1)
            assertThrows<TitleRevocationDisabled> { deactivate.deactivate(newId(), newId(), newId(), actor) }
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
                .isEqualTo("TITLE_REVOCATION_DISABLED")
            assertThat(count("SELECT count(*) FROM title_award WHERE revoked_at IS NOT NULL")).isZero()
            assertThat(count("SELECT count(*) FROM outbox_event WHERE payload LIKE '%title.award.revoked.v1%'"))
                .isZero()
        }

        /** A collaborator that fails the test on any call, including the transaction manager's getTransaction. */
        private inline fun <reified T : Any> untouched(): T =
            Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, _ ->
                throw AssertionError("${T::class.simpleName}.${method.name} called while the flag is OFF")
            } as T

        private fun count(sql: String) = db.sql(sql).query(Int::class.java).single()

        private fun grant(conditionVisibility: String): UUID {
            val title = newId()
            db
                .sql(
                    """
                    INSERT INTO title_definition (id, status, condition_visibility, names, text_style_key)
                    VALUES (:id, 'ACTIVE', :visibility, '{"en-US":"Fake"}'::jsonb, 'ink')
                    """.trimIndent(),
                ).param("id", title)
                .param("visibility", conditionVisibility)
                .update()
            return grantTitle.grant(TitleGrant(UUID.randomUUID(), newId(), title)).id
        }

        private fun post(award: UUID): HttpResponse<String> {
            val body = """{"revocationId":"${newId()}","reasonCode":"OPERATOR_REVOKED","evidenceId":"${newId()}"}"""
            val request =
                HttpRequest
                    .newBuilder(URI("http://localhost:$port/api/v1/admin/title-awards/$award/revocations"))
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
