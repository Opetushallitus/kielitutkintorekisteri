package fi.oph.kitu.yki.suoritukset

import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oid.getOid
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate
import org.springframework.stereotype.Repository
import java.sql.Timestamp
import java.time.Instant

@Repository
class YkiPoistettuOppijanumeroRepository(
    private val jdbc: NamedParameterJdbcTemplate,
) {
    @WithSpan
    fun findKasittelemattomatPyynnot(): List<Oid> =
        jdbc.query(
            """
            SELECT oppijanumero
            FROM yki_oppijanumeron_poistopyynto
            WHERE kasitelty IS NULL
            ORDER BY lisatty, oppijanumero
            """.trimIndent(),
        ) { rs, _ -> rs.getOid("oppijanumero") }

    @WithSpan
    fun merkitseKasitellyksi(
        oppijanumero: Oid,
        hetki: Instant,
    ) {
        jdbc.update(
            """
            UPDATE yki_oppijanumeron_poistopyynto
            SET kasitelty = :hetki, virhe = NULL
            WHERE oppijanumero = :oppijanumero
            """.trimIndent(),
            mapOf("oppijanumero" to oppijanumero.toString(), "hetki" to Timestamp.from(hetki)),
        )
    }

    @WithSpan
    fun merkitseEpaonnistuneeksi(
        oppijanumero: Oid,
        virhe: String,
    ) {
        jdbc.update(
            "UPDATE yki_oppijanumeron_poistopyynto SET virhe = :virhe WHERE oppijanumero = :oppijanumero",
            mapOf("oppijanumero" to oppijanumero.toString(), "virhe" to virhe),
        )
    }

    @WithSpan
    fun findPoistetut(solkiId: Int): List<Oid> =
        jdbc.query(
            """
            SELECT oppijanumero
            FROM yki_suoritus_poistettu_oppijanumero
            WHERE solki_id = :solki_id
            ORDER BY poistettu DESC, oppijanumero
            """.trimIndent(),
            mapOf("solki_id" to solkiId),
        ) { rs, _ -> rs.getOid("oppijanumero") }

    @WithSpan
    fun tallennaPoistettu(
        solkiId: Int,
        oppijanumero: Oid,
        hetki: Instant,
    ) {
        jdbc.update(
            """
            INSERT INTO yki_suoritus_poistettu_oppijanumero (solki_id, oppijanumero, poistettu)
            VALUES (:solki_id, :oppijanumero, :hetki)
            ON CONFLICT (solki_id, oppijanumero) DO UPDATE SET poistettu = EXCLUDED.poistettu
            """.trimIndent(),
            mapOf(
                "solki_id" to solkiId,
                "oppijanumero" to oppijanumero.toString(),
                "hetki" to Timestamp.from(hetki),
            ),
        )
    }

    @WithSpan
    fun peruPoisto(
        solkiId: Int,
        oppijanumero: Oid,
    ) {
        jdbc.update(
            """
            DELETE FROM yki_suoritus_poistettu_oppijanumero
            WHERE solki_id = :solki_id AND oppijanumero = :oppijanumero
            """.trimIndent(),
            mapOf("solki_id" to solkiId, "oppijanumero" to oppijanumero.toString()),
        )
    }

    fun ilmanPoistettuaOppijanumeroa(suoritus: YkiSuoritusEntity): YkiSuoritusEntity =
        if (suoritus.suorittajanOID in findPoistetut(suoritus.solkiId)) {
            suoritus
                .copy(suorittajanOID = null)
                .also { it.ilmoitetutOsakokeet = suoritus.ilmoitetutOsakokeet }
        } else {
            suoritus
        }
}
