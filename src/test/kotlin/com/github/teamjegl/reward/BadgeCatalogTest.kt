package com.github.teamjegl.reward

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.teamjegl.reward.domain.newId
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.UUID

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class BadgeCatalogTest
    @Autowired
    constructor(
        private val db: JdbcClient,
        @LocalServerPort private val port: Int,
    ) {
        private val json = ObjectMapper()
        private val http = HttpClient.newHttpClient()

        @Test
        fun `public catalog pages active definitions and resolves unknown themes`() {
            val first = UUID.fromString("00000000-0000-0000-0000-000000000001")
            val second = UUID.fromString("00000000-0000-0000-0000-000000000002")
            val inactive = newId()
            definition(first, "sky", "ACTIVE")
            definition(second, "future-theme", "ACTIVE")
            definition(inactive, "default", "INACTIVE")

            try {
                val response = get("/badges?limit=1")
                assertThat(response.statusCode()).isEqualTo(200)
                assertThat(OpenApiContract.violations("BadgeDefinitionPage", response.body())).isEmpty()
                val page = json.readTree(response.body())
                val item = page["items"].single()
                assertThat(item["badgeId"].asText()).isEqualTo(first.toString())
                assertThat(item["awardId"].isNull).isTrue()
                assertThat(item["themeKey"].asText()).isEqualTo("sky")
                assertThat(item["appearanceVersion"].asInt()).isEqualTo(2)
                assertThat(item["names"]["ko-KR"].asText()).isEqualTo("별")
                assertThat(item["iconAssetRef"]["id"].asText()).isEqualTo("badge-star")
                assertThat(item["glowStyleKey"].asText()).isEqualTo("soft")
                assertThat(item["rarity"].asText()).isEqualTo("COMMON")
                assertThat(page["hasNext"].asBoolean()).isTrue()

                val next = json.readTree(get("/badges?limit=1&cursor=${page["nextCursor"].asText()}").body())
                assertThat(next["items"].single()["badgeId"].asText()).isEqualTo(second.toString())
                assertThat(next["items"].single()["themeKey"].asText()).isEqualTo("default")
                assertThat(next["hasNext"].asBoolean()).isFalse()
                assertThat(next["nextCursor"].isNull).isTrue()
                assertThat(get("/badges?limit=101").statusCode()).isEqualTo(400)
                val malformed = get("/badges?cursor=bad")
                assertThat(malformed.statusCode()).isEqualTo(400)
                assertThat(malformed.body()).contains("PAGINATION_CURSOR_INVALID")
            } finally {
                db
                    .sql("DELETE FROM badge_definition WHERE id IN (:ids)")
                    .param("ids", listOf(first, second, inactive))
                    .update()
            }
        }

        @Test
        fun `owned badge pages are scoped to the user and keep hidden and inactive awards`() {
            val user = newId()
            val stranger = newId()
            val badge = newId()
            definition(badge, "default", "INACTIVE")
            val first = UUID.fromString("00000000-0000-0000-0000-000000000011")
            val second = UUID.fromString("00000000-0000-0000-0000-000000000012")
            award(first, badge, user, 1)
            award(second, badge, user, 2)
            award(newId(), badge, stranger, 1)
            val token = MockIssuer.token(user.toString(), "reward:read", user = true)
            val otherToken = MockIssuer.token(stranger.toString(), "reward:read", user = true)

            val response = get("/badges/me?limit=1", token)
            assertThat(response.statusCode()).isEqualTo(200)
            assertThat(OpenApiContract.violations("OwnedBadgePage", response.body())).isEmpty()
            val page = json.readTree(response.body())
            val item = page["items"].single()
            assertThat(item["awardId"].asText()).isEqualTo(first.toString())
            assertThat(item["badgeId"].asText()).isEqualTo(badge.toString())
            assertThat(item["visibility"].asText()).isEqualTo("HIDDEN")
            assertThat(item["rarity"].asText()).isEqualTo("COMMON")
            assertThat(item["status"].asText()).isEqualTo("INACTIVE")

            val path = "/badges/me?limit=1&cursor=${page["nextCursor"].asText()}"
            val next = json.readTree(get(path, token).body())
            assertThat(next["items"].single()["awardId"].asText()).isEqualTo(second.toString())
            assertThat(next["hasNext"].asBoolean()).isFalse()
            val foreignCursor = get(path, otherToken)
            assertThat(foreignCursor.statusCode()).isEqualTo(400)
            assertThat(foreignCursor.body()).contains("PAGINATION_CURSOR_INVALID")
            val empty = get("/badges/me", MockIssuer.token(newId().toString(), "reward:read", user = true))
            assertThat(empty.statusCode()).isEqualTo(200)
            assertThat(json.readTree(empty.body())["items"].isEmpty).isTrue()
        }

        @Test
        fun `owned catalog requires an authenticated user with reward read scope`() {
            assertThat(get("/badges/me").statusCode()).isEqualTo(401)
            val missingScope = get("/badges/me", MockIssuer.token(newId().toString(), "other:read", user = true))
            assertThat(missingScope.statusCode()).isEqualTo(403)
            assertThat(missingScope.body()).contains("AUTH_INSUFFICIENT_SCOPE")
            val service = get("/badges/me", MockIssuer.token("test-client", "reward:read"))
            assertThat(service.statusCode()).isEqualTo(403)
        }

        private fun definition(
            id: UUID,
            theme: String,
            status: String,
        ) {
            db
                .sql(
                    """
                    INSERT INTO badge_definition (id, theme_key, status, appearance_version, names, icon_asset_ref, glow_style_key)
                    VALUES (:id, :theme, :status, 2, '{"ko-KR":"별","en-US":"Star"}'::jsonb,
                        '{"namespace":"asset","type":"icon","id":"badge-star"}'::jsonb, 'soft')
                    """.trimIndent(),
                ).param("id", id)
                .param("theme", theme)
                .param("status", status)
                .update()
        }

        private fun award(
            id: UUID,
            badgeId: UUID,
            user: UUID,
            sequence: Int,
        ) {
            db
                .sql(
                    """
                    INSERT INTO badge_award (id, badge_id, user_id, visibility, source_type, source_id, award_sequence, granted_at)
                    VALUES (:id, :badge, :user, 'HIDDEN', 'ADMIN_GRANT', :source, :sequence, now())
                    """.trimIndent(),
                ).param("id", id)
                .param("badge", badgeId)
                .param("user", user)
                .param("source", newId())
                .param("sequence", sequence)
                .update()
        }

        private fun get(
            path: String,
            token: String? = null,
        ): HttpResponse<String> {
            val request =
                HttpRequest
                    .newBuilder(URI("http://localhost:$port/api/v1$path"))
                    .timeout(Duration.ofSeconds(10))
            if (token != null) request.header("Authorization", "Bearer $token")
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString())
        }

        companion object {
            @JvmStatic
            @DynamicPropertySource
            fun properties(registry: DynamicPropertyRegistry) = TestDatabase.register(registry)
        }
    }
