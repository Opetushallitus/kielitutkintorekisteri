package fi.oph.kitu.yki.suoritukset

import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oid.getOid
import fi.oph.kitu.oid.getOidOrNull
import fi.oph.kitu.yki.Sukupuoli
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate
import org.springframework.stereotype.Repository
import java.sql.Timestamp
import java.time.Instant

data class OppijanumeronKorjaus(
    val solkiId: Int,
    val alkuperainenOid: Oid?,
    val korjattuOid: Oid,
    val sukunimi: String,
    val etunimet: String,
    val hetu: String?,
    val sukupuoli: Sukupuoli,
    val kansalaisuus: String,
    val korjattu: Instant,
    val korjaajaOid: Oid,
) {
    fun sovella(suoritus: YkiSuoritusEntity): YkiSuoritusEntity =
        if (suoritus.solkiId == solkiId && suoritus.suorittajanOID == alkuperainenOid) {
            suoritus
                .copy(
                    suorittajanOID = korjattuOid,
                    sukunimi = sukunimi,
                    etunimet = etunimet,
                    hetu = hetu,
                    sukupuoli = sukupuoli,
                    kansalaisuus = kansalaisuus,
                ).also { it.ilmoitetutOsakokeet = suoritus.ilmoitetutOsakokeet }
        } else {
            suoritus
        }
}

@Repository
class YkiOppijanumeronKorjausRepository(
    private val jdbc: NamedParameterJdbcTemplate,
) {
    @WithSpan
    fun find(solkiId: Int): OppijanumeronKorjaus? =
        jdbc
            .query(
                "SELECT * FROM yki_suoritus_oppijanumeron_korjaus WHERE solki_id = :solki_id",
                mapOf("solki_id" to solkiId),
            ) { rs, _ ->
                OppijanumeronKorjaus(
                    solkiId = rs.getInt("solki_id"),
                    alkuperainenOid = rs.getOidOrNull("alkuperainen_oid"),
                    korjattuOid = rs.getOid("korjattu_oid"),
                    sukunimi = rs.getString("sukunimi"),
                    etunimet = rs.getString("etunimet"),
                    hetu = rs.getString("hetu"),
                    sukupuoli = Sukupuoli.valueOf(rs.getString("sukupuoli")),
                    kansalaisuus = rs.getString("kansalaisuus"),
                    korjattu = rs.getTimestamp("korjattu").toInstant(),
                    korjaajaOid = rs.getOid("korjaaja_oid"),
                )
            }.firstOrNull()

    @WithSpan
    fun tallenna(korjaus: OppijanumeronKorjaus) {
        jdbc.update(
            """
            INSERT INTO yki_suoritus_oppijanumeron_korjaus
                (solki_id, alkuperainen_oid, korjattu_oid, sukunimi, etunimet, hetu, sukupuoli, kansalaisuus,
                 korjattu, korjaaja_oid)
            VALUES
                (:solki_id, :alkuperainen_oid, :korjattu_oid, :sukunimi, :etunimet, :hetu, :sukupuoli::yki_sukupuoli,
                 :kansalaisuus, :korjattu, :korjaaja_oid)
            ON CONFLICT (solki_id) DO UPDATE SET
                alkuperainen_oid = EXCLUDED.alkuperainen_oid,
                korjattu_oid = EXCLUDED.korjattu_oid,
                sukunimi = EXCLUDED.sukunimi,
                etunimet = EXCLUDED.etunimet,
                hetu = EXCLUDED.hetu,
                sukupuoli = EXCLUDED.sukupuoli,
                kansalaisuus = EXCLUDED.kansalaisuus,
                korjattu = EXCLUDED.korjattu,
                korjaaja_oid = EXCLUDED.korjaaja_oid
            """.trimIndent(),
            mapOf(
                "solki_id" to korjaus.solkiId,
                "alkuperainen_oid" to korjaus.alkuperainenOid?.toString(),
                "korjattu_oid" to korjaus.korjattuOid.toString(),
                "sukunimi" to korjaus.sukunimi,
                "etunimet" to korjaus.etunimet,
                "hetu" to korjaus.hetu,
                "sukupuoli" to korjaus.sukupuoli.name,
                "kansalaisuus" to korjaus.kansalaisuus,
                "korjattu" to Timestamp.from(korjaus.korjattu),
                "korjaaja_oid" to korjaus.korjaajaOid.toString(),
            ),
        )
    }
}
