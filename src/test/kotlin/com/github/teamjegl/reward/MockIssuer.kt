package com.github.teamjegl.reward

import com.github.teamjegl.reward.domain.newId
import com.nimbusds.jose.JOSEObjectType
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.JWSObject
import com.nimbusds.jose.Payload
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.time.Instant

object MockIssuer {
    private val key = RSAKeyGenerator(2048).keyID("test-key").generate()
    private val server =
        HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/jwks") { exchange ->
                val json = JWKSet(key.toPublicJWK()).toString().toByteArray()
                exchange.responseHeaders.set("Content-Type", "application/json")
                exchange.sendResponseHeaders(200, json.size.toLong())
                exchange.responseBody.use { it.write(json) }
            }
            start()
        }

    val issuer = "http://127.0.0.1:${server.address.port}"
    val jwks = "$issuer/jwks"

    fun token(
        subject: String,
        scope: String,
        user: Boolean = false,
        overrides: Map<String, Any> = emptyMap(),
        kid: String = key.keyID,
    ): String {
        val now = Instant.now().epochSecond
        val claims =
            mutableMapOf<String, Any>(
                "iss" to issuer,
                "sub" to subject,
                "aud" to listOf("reward-service", "another-service"),
                "exp" to now + 600,
                "iat" to now,
                "jti" to newId().toString(),
                "scope" to scope,
                "client_id" to if (user) "web-bff" else subject,
            )
        if (user) {
            claims["roles"] = listOf("TEST_OPERATOR")
            claims["sid"] = newId().toString()
            claims["auth_time"] = now
            claims["amr"] = listOf("mfa", "otp")
        }
        claims.putAll(overrides)
        val header =
            JWSHeader
                .Builder(JWSAlgorithm.RS256)
                .keyID(kid)
                .type(JOSEObjectType("at+jwt"))
                .build()
        return JWSObject(header, Payload(claims)).apply { sign(RSASSASigner(key)) }.serialize()
    }
}
