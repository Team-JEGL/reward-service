package com.github.teamjegl.reward.adapter

import com.github.teamjegl.reward.application.RewardStore
import com.github.teamjegl.reward.domain.Asset
import com.github.teamjegl.reward.domain.Change
import com.github.teamjegl.reward.domain.LedgerEntry
import com.github.teamjegl.reward.domain.Mutation
import com.github.teamjegl.reward.domain.RewardFailure
import com.github.teamjegl.reward.domain.RewardSummary
import com.github.teamjegl.reward.domain.Source
import org.springframework.jdbc.core.RowMapper
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.UUID

@Repository
class JdbcRewardStore(
    private val db: JdbcClient,
) : RewardStore {
    override fun lockRequest(mutation: Mutation): LedgerEntry? {
        // Full keys are compared by the unique constraint; advisory hash collisions can cause a retry.
        val acquired =
            db
                .sql("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 0))")
                .param("key", "${mutation.actor}:${mutation.key}")
                .query(Boolean::class.javaObjectType)
                .single()
        if (!acquired) throw RewardFailure("IDEMPOTENCY_REQUEST_IN_PROGRESS")
        return db
            .sql("SELECT * FROM reward_ledger_entry WHERE actor = :actor AND request_key = :key")
            .param("actor", mutation.actor)
            .param("key", mutation.key)
            .query(entryMapper)
            .optional()
            .orElse(null)
    }

    override fun lockAccount(
        userId: UUID,
        asset: Asset,
    ): Long {
        db
            .sql(
                """
                INSERT INTO reward_account (user_id, asset, balance)
                VALUES (:userId, :asset, 0) ON CONFLICT DO NOTHING
                """.trimIndent(),
            ).account(userId, asset)
            .update()
        return db
            .sql("SELECT balance FROM reward_account WHERE user_id = :userId AND asset = :asset FOR UPDATE")
            .account(userId, asset)
            .query(Long::class.javaObjectType)
            .single()
    }

    override fun save(entry: LedgerEntry) {
        val mutation = entry.mutation
        val time = entry.createdAt.atOffset(ZoneOffset.UTC)
        db
            .sql(
                """
                UPDATE reward_account SET balance = :balance, updated_at = :time
                WHERE user_id = :userId AND asset = :asset
                """.trimIndent(),
            ).account(mutation.userId, mutation.change.asset)
            .param("balance", entry.balanceAfter)
            .param("time", time)
            .update()
        db
            .sql(
                """
                INSERT INTO reward_ledger_entry
                    (id, user_id, asset, actor, request_key, change, amount, balance_after, source_type, source_id, created_at)
                VALUES (:id, :userId, :asset, :actor, :key, :change, :amount, :balance, :sourceType, :sourceId, :time)
                """.trimIndent(),
            ).account(mutation.userId, mutation.change.asset)
            .param("id", entry.id)
            .param("actor", mutation.actor)
            .param("key", mutation.key)
            .param("change", mutation.change.name)
            .param("amount", mutation.amount)
            .param("balance", entry.balanceAfter)
            .param("sourceType", mutation.source.type)
            .param("sourceId", mutation.source.id)
            .param("time", time)
            .update()
    }

    override fun summary(userId: UUID): RewardSummary {
        val balances =
            db
                .sql("SELECT asset, balance FROM reward_account WHERE user_id = :userId")
                .param("userId", userId)
                .query { row, _ -> Asset.valueOf(row.getString("asset")) to row.getLong("balance") }
                .list()
                .toMap()
        return RewardSummary(userId, balances[Asset.EXPERIENCE] ?: 0, balances[Asset.POINT] ?: 0)
    }

    override fun entries(
        userId: UUID,
        asset: Asset,
        before: UUID?,
        limit: Int,
    ): List<LedgerEntry> {
        val anchor =
            before?.let {
                db
                    .sql(
                        """
                        SELECT entry_number FROM reward_ledger_entry
                        WHERE user_id = :userId AND asset = :asset AND id = :id
                        """.trimIndent(),
                    ).account(userId, asset)
                    .param("id", it)
                    .query(Long::class.javaObjectType)
                    .optional()
                    .orElseThrow { RewardFailure("PAGINATION_CURSOR_INVALID") }
            }
        val sql =
            """
            SELECT * FROM reward_ledger_entry
            WHERE user_id = :userId AND asset = :asset
            ${if (anchor == null) "" else "AND entry_number < :anchor"}
            ORDER BY entry_number DESC LIMIT :limit
            """.trimIndent()
        val query = db.sql(sql).account(userId, asset).param("limit", limit)
        if (anchor != null) query.param("anchor", anchor)
        return query.query(entryMapper).list()
    }

    private fun JdbcClient.StatementSpec.account(
        userId: UUID,
        asset: Asset,
    ) = param("userId", userId).param("asset", asset.name)

    private val entryMapper =
        RowMapper { row, _ ->
            LedgerEntry(
                row.getObject("id", UUID::class.java),
                Mutation(
                    row.getObject("request_key", UUID::class.java),
                    row.getString("actor"),
                    row.getObject("user_id", UUID::class.java),
                    Change.valueOf(row.getString("change")),
                    row.getLong("amount"),
                    Source(row.getString("source_type"), row.getObject("source_id", UUID::class.java)),
                ),
                row.getLong("balance_after"),
                row.getObject("created_at", OffsetDateTime::class.java).toInstant(),
            )
        }
}
