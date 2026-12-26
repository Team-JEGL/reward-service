package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.domain.isUuid7
import com.nimbusds.jwt.SignedJWT
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpMethod
import org.springframework.security.authorization.AuthorizationDecision
import org.springframework.security.authorization.AuthorizationManager
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.config.http.SessionCreationPolicy
import org.springframework.security.oauth2.core.OAuth2Error
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtIssuerValidator
import org.springframework.security.oauth2.jwt.JwtTypeValidator
import org.springframework.security.oauth2.jwt.JwtValidators
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken
import org.springframework.security.web.SecurityFilterChain
import org.springframework.security.web.access.intercept.RequestAuthorizationContext
import java.time.Instant

@ConfigurationProperties("reward.security")
data class RewardSecurityProperties(
    val issuer: String,
    val jwkSetUri: String = "",
    val debitClients: Set<String> = emptySet(),
    val badgeVerifyClients: Set<String> = emptySet(),
)

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(RewardSecurityProperties::class)
class RewardSecurity(
    private val settings: RewardSecurityProperties,
) {
    @Bean
    fun jwtDecoder(): NimbusJwtDecoder {
        val builder =
            if (settings.jwkSetUri.isBlank()) {
                NimbusJwtDecoder.withIssuerLocation(settings.issuer)
            } else {
                NimbusJwtDecoder.withJwkSetUri(settings.jwkSetUri)
            }
        val decoder = builder.jwsAlgorithm(SignatureAlgorithm.RS256).build()
        val tokenType = JwtTypeValidator("at+jwt", "application/at+jwt", "JWT").apply { setAllowEmpty(true) }
        val standard = JwtValidators.createDefaultWithValidators(JwtIssuerValidator(settings.issuer), tokenType)
        decoder.setJwtValidator { jwt ->
            val result = standard.validate(jwt)
            if (result.hasErrors()) result else validateClaims(jwt)
        }
        return decoder
    }

    @Bean
    fun security(
        http: HttpSecurity,
        problems: Problems,
    ): SecurityFilterChain {
        http
            .csrf { it.disable() }
            .sessionManagement { it.sessionCreationPolicy(SessionCreationPolicy.STATELESS) }
            .authorizeHttpRequests {
                it
                    .requestMatchers(
                        HttpMethod.GET,
                        "/api/v1/level-policy",
                        "/api/v1/badges",
                        "/api/v1/titles",
                    ).permitAll()
                it
                    .requestMatchers(
                        HttpMethod.GET,
                        "/api/v1/rewards/me",
                        "/api/v1/badges/me",
                        "/api/v1/titles/me",
                        "/api/v1/experience-ledger-entries",
                        "/api/v1/point-ledger-entries",
                    ).access(access("reward:read", ::userToken))
                it
                    .requestMatchers(HttpMethod.POST, "/api/v1/point-debits")
                    .access(access("reward.point:debit") { jwt -> serviceToken(jwt, settings.debitClients) })
                it
                    .requestMatchers(HttpMethod.GET, "/api/v1/internal/badge-reward-eligibility/*")
                    .access(access("reward.badge:verify") { jwt -> serviceToken(jwt, settings.badgeVerifyClients) })
                it
                    .requestMatchers(HttpMethod.POST, BADGE_REVOCATIONS, TITLE_REVOCATIONS)
                    .access(administrator("badge:manage"))
                it.anyRequest().denyAll()
            }.oauth2ResourceServer {
                it.jwt { }
                it.authenticationEntryPoint { request, response, _ ->
                    val challenge =
                        if (request.getHeader("Authorization") == null) "Bearer" else "Bearer error=\"invalid_token\""
                    response.setHeader("WWW-Authenticate", challenge)
                    problems.write(request, response, 401, "AUTH_UNAUTHENTICATED")
                }
                it.accessDeniedHandler { request, response, _ ->
                    val scope = request.getAttribute("reward.requiredScope") as? String
                    val code =
                        if (request.getAttribute("reward.mfaRequired") == true) {
                            "AUTH_MFA_REQUIRED"
                        } else if (scope == null) {
                            "AUTH_FORBIDDEN"
                        } else {
                            response.setHeader(
                                "WWW-Authenticate",
                                "Bearer error=\"insufficient_scope\", scope=\"$scope\"",
                            )
                            "AUTH_INSUFFICIENT_SCOPE"
                        }
                    problems.write(request, response, 403, code)
                }
            }
        return http.build()
    }

    private fun access(
        scope: String,
        allowed: (Jwt) -> Boolean,
    ): AuthorizationManager<RequestAuthorizationContext> =
        AuthorizationManager { authentication, context ->
            val token = authentication.get() as? JwtAuthenticationToken
            val hasScope = token?.authorities?.any { it.authority == "SCOPE_$scope" } == true
            if (token != null && !hasScope) context.request.setAttribute("reward.requiredScope", scope)
            AuthorizationDecision(token != null && hasScope && allowed(token.token))
        }

    /** An administrator scope on a user token whose current authentication included MFA (D-B16). */
    private fun administrator(scope: String): AuthorizationManager<RequestAuthorizationContext> {
        val scoped = access(scope, ::userToken)
        return AuthorizationManager { authentication, context ->
            val decision = scoped.authorize(authentication, context)
            val token = authentication.get() as? JwtAuthenticationToken
            if (decision?.isGranted != true || token == null) return@AuthorizationManager decision
            val mfa = (token.token.claims["amr"] as? List<*>)?.contains("mfa") == true
            if (!mfa) context.request.setAttribute("reward.mfaRequired", true)
            AuthorizationDecision(mfa)
        }
    }

    private fun serviceToken(
        jwt: Jwt,
        clients: Set<String>,
    ): Boolean =
        jwt.subject in clients && jwt.subject == jwt.getClaimAsString("client_id") &&
            serviceForbiddenClaims.none(jwt.claims::containsKey)

    private fun userToken(jwt: Jwt): Boolean =
        isUuid7(jwt.subject) && jwt.subject != jwt.getClaimAsString("client_id") &&
            userClaims.all(jwt.claims::containsKey)

    private fun validateClaims(jwt: Jwt): OAuth2TokenValidatorResult {
        val raw = SignedJWT.parse(jwt.tokenValue).payload.toJSONObject()
        val valid =
            jwt.headers["kid"] is String && (jwt.headers["kid"] as String).isNotBlank() &&
                jwt.audience.orEmpty().contains("reward-service") &&
                validLifetime(jwt) &&
                raw.nonemptyString("sub", 255) && raw.nonemptyString("client_id", 255) &&
                raw.nonemptyString("jti", 255) && raw["scope"] is String
        return if (valid) {
            OAuth2TokenValidatorResult.success()
        } else {
            OAuth2TokenValidatorResult.failure(OAuth2Error("invalid_token"))
        }
    }

    private fun validLifetime(jwt: Jwt): Boolean {
        val issued = jwt.issuedAt
        val expires = jwt.expiresAt
        return issued != null && expires != null &&
            issued <= Instant.now().plusSeconds(60) && expires > issued && expires <= issued.plusSeconds(900)
    }

    private fun Map<String, Any?>.nonemptyString(
        name: String,
        max: Int,
    ) = (get(name) as? String)?.let { it.isNotBlank() && it.length <= max } == true

    private companion object {
        const val BADGE_REVOCATIONS = "/api/v1/admin/badge-awards/*/revocations"
        const val TITLE_REVOCATIONS = "/api/v1/admin/title-awards/*/revocations"
        val userClaims = setOf("roles", "auth_time", "amr", "sid")
        val serviceForbiddenClaims = userClaims + "acr"
    }
}
