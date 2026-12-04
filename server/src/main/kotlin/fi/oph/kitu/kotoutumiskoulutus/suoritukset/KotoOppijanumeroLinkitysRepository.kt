package fi.oph.kitu.kotoutumiskoulutus.suoritukset

import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oid.getOid
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Transactional

@Repository
class KotoOppijanumeroLinkitysRepository(
    private val jdbcNamedParameterTemplate: NamedParameterJdbcTemplate,
) {
    fun findSuoritustenOppijanumerot(): Set<Oid> =
        jdbcNamedParameterTemplate
            .query(
                "SELECT DISTINCT oppijanumero FROM koto_suoritus WHERE oppijanumero IS NOT NULL",
            ) { rs, _ -> rs.getOid("oppijanumero") }
            .toSet()

    fun findAll(): Map<Oid, Oid> =
        jdbcNamedParameterTemplate
            .query(
                "SELECT oppijanumero, master_oid FROM koto_oppijanumero_linkitys",
            ) { rs, _ -> rs.getOid("oppijanumero") to rs.getOid("master_oid") }
            .toMap()

    @Transactional
    fun korvaa(linkitykset: Map<Oid, Oid>) {
        jdbcNamedParameterTemplate.update("DELETE FROM koto_oppijanumero_linkitys", emptyMap<String, Any>())
        jdbcNamedParameterTemplate.batchUpdate(
            "INSERT INTO koto_oppijanumero_linkitys (oppijanumero, master_oid) VALUES (:oppijanumero, :masterOid)",
            linkitykset
                .map { (oppijanumero, masterOid) ->
                    mapOf("oppijanumero" to oppijanumero.toString(), "masterOid" to masterOid.toString())
                }.toTypedArray(),
        )
    }
}
