package com.github.teamjegl.reward

import com.github.teamjegl.reward.application.BadgeDefinitionConflict
import com.github.teamjegl.reward.application.RegisterBadge
import com.github.teamjegl.reward.domain.BadgeDraft
import com.github.teamjegl.reward.domain.ConditionVisibility
import com.github.teamjegl.reward.domain.ConditionVisibility.PUBLIC
import com.github.teamjegl.reward.domain.DefinitionStatus
import com.github.teamjegl.reward.domain.Rarity
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import tools.jackson.databind.ObjectMapper
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.UUID

/** Operators register a badge with a unique, immutable code; the administrator view carries code and launch flag. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class BadgeRegistrationTest
    @Autowired
    constructor(
        private val register: RegisterBadge,
        private val db: JdbcClient,
        private val json: ObjectMapper,
        @LocalServerPort private val port: Int,
    ) {
        private val created = mutableListOf<UUID>()
        private val createdTitles = mutableListOf<UUID>()

        @AfterEach
        fun cleanUp() {
            if (created.isNotEmpty()) {
                db.sql("DELETE FROM badge_award WHERE badge_id IN (:ids)").param("ids", created).update()
                db.sql("DELETE FROM badge_definition WHERE id IN (:ids)").param("ids", created).update()
                created.clear()
            }
            if (createdTitles.isNotEmpty()) {
                db.sql("DELETE FROM title_award WHERE title_id IN (:ids)").param("ids", createdTitles).update()
                db.sql("DELETE FROM title_definition WHERE id IN (:ids)").param("ids", createdTitles).update()
                createdTitles.clear()
            }
        }

        @Test
        fun `the administrator view carries the code and a launch flag that defaults to launched`() {
            val draft = BadgeDraft("BXX1", mapOf("en-US" to "Fake"), PUBLIC, DefinitionStatus.ACTIVE)
            val badge = register.register(draft).also { created.add(it.badgeId) }

            assertThat(badge.badgeId).isEqualTo(draft.badgeId)
            assertThat(badge.code).isEqualTo("BXX1")
            assertThat(badge.launchFlag).isTrue()
            assertThat(badge.conditionVisibility).isEqualTo(ConditionVisibility.PUBLIC)
            assertThat(badge.maxAwardCount).isEqualTo(1)
            assertThat(badge.rarity).isEqualTo(Rarity.COMMON)
            assertThat(badge.names).containsEntry("en-US", "Fake")
            assertThat(OpenApiContract.violations("AdminBadge", json.writeValueAsString(badge))).isEmpty()

            val unlaunched =
                register
                    .register(
                        BadgeDraft(
                            "BXX2",
                            emptyMap(),
                            conditionVisibility = ConditionVisibility.HIDDEN,
                            launchFlag = false,
                            maxAwardCount = null,
                            rarity = Rarity.LEGENDARY,
                        ),
                    ).also { created.add(it.badgeId) }
            assertThat(unlaunched.launchFlag).isFalse()
            assertThat(unlaunched.status).isEqualTo(DefinitionStatus.INACTIVE)
            assertThat(unlaunched.conditionVisibility).isEqualTo(ConditionVisibility.HIDDEN)
            assertThat(unlaunched.maxAwardCount).isNull()
            assertThat(unlaunched.rarity).isEqualTo(Rarity.LEGENDARY)
            assertThat(OpenApiContract.violations("AdminBadge", json.writeValueAsString(unlaunched))).isEmpty()
        }

        @Test
        fun `codes are unique and immutable and never reach the public catalog`() {
            val badge =
                register
                    .register(BadgeDraft("BXX3", mapOf("en-US" to "Fake"), PUBLIC, DefinitionStatus.ACTIVE))
                    .also { created.add(it.badgeId) }

            assertThrows<BadgeDefinitionConflict> { register.register(BadgeDraft("BXX3", emptyMap(), PUBLIC)) }
            assertThrows<BadgeDefinitionConflict> {
                register.register(BadgeDraft("BXX4", emptyMap(), PUBLIC, badgeId = badge.badgeId))
            }
            assertThrows<IllegalArgumentException> { BadgeDraft("bxx5", emptyMap(), PUBLIC) }
            assertThrows<IllegalArgumentException> { BadgeDraft("B", emptyMap(), PUBLIC) }
            assertThrows<DataIntegrityViolationException> {
                db.sql("UPDATE badge_definition SET code = 'BXX6' WHERE id = ?").param(badge.badgeId).update()
            }
            assertThrows<DataIntegrityViolationException> {
                db.sql("UPDATE badge_definition SET code = NULL WHERE id = ?").param(badge.badgeId).update()
            }

            val response =
                HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI("http://localhost:$port/api/v1/badges?limit=100")).build(),
                    HttpResponse.BodyHandlers.ofString(),
                )
            assertThat(response.body()).contains(badge.badgeId.toString()).doesNotContain("BXX3", "\"code\"")
        }

        @Test
        fun `codes never reach public title or owned badge and title responses`() {
            val badge =
                register
                    .register(BadgeDraft("BXX9", mapOf("en-US" to "Fake"), PUBLIC, DefinitionStatus.ACTIVE))
                    .also { created.add(it.badgeId) }
            val titleId = newId().also(createdTitles::add)
            val owner = newId()
            db
                .sql(
                    """
                    INSERT INTO title_definition (id, code, names, text_style_key, status)
                    VALUES (?, 'TXX9', '{"en-US":"Fake"}'::jsonb, 'fake-style', 'ACTIVE')
                    """.trimIndent(),
                ).param(titleId)
                .update()
            db
                .sql(
                    """
                    INSERT INTO badge_award (id, badge_id, user_id, visibility, source_type, source_id,
                        award_sequence, granted_at)
                    VALUES (?, ?, ?, 'PUBLIC', 'ADMIN_GRANT', ?, 1, now())
                    """.trimIndent(),
                ).param(newId())
                .param(badge.badgeId)
                .param(owner)
                .param(newId())
                .update()
            db
                .sql(
                    """
                    INSERT INTO title_award (id, title_id, user_id, idempotency_key, granted_at)
                    VALUES (?, ?, ?, ?, now())
                    """.trimIndent(),
                ).param(newId())
                .param(titleId)
                .param(owner)
                .param(newId())
                .update()
            val token = MockIssuer.token(owner.toString(), "reward:read", user = true)
            assertThat(get("/api/v1/titles?limit=100")).contains(titleId.toString()).doesNotContain("TXX9", "\"code\"")
            assertThat(get("/api/v1/badges/me?limit=100", token))
                .contains(badge.badgeId.toString())
                .doesNotContain("BXX9", "\"code\"")
            assertThat(get("/api/v1/titles/me?limit=100", token))
                .contains(titleId.toString())
                .doesNotContain("TXX9", "\"code\"")
        }

        private fun get(
            path: String,
            token: String? = null,
        ): String {
            val request = HttpRequest.newBuilder(URI("http://localhost:$port$path"))
            if (token != null) request.header("Authorization", "Bearer $token")
            return HttpClient.newHttpClient().send(request.build(), HttpResponse.BodyHandlers.ofString()).body()
        }

        @Test
        fun `a definition registered without a code by a first grant can be given one once`() {
            val id = newId().also(created::add)
            db.sql("INSERT INTO badge_definition (id) VALUES (?)").param(id).update()

            db.sql("UPDATE badge_definition SET code = 'BXX7' WHERE id = ?").param(id).update()

            assertThrows<DataIntegrityViolationException> {
                db.sql("UPDATE badge_definition SET code = 'BXX8' WHERE id = ?").param(id).update()
            }
        }

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
