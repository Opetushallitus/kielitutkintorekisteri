package fi.oph.kitu.yki.arvioijat.hakemus

import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.jdbc.core.RowMapper
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate
import org.springframework.stereotype.Repository
import java.time.OffsetDateTime

data class LahetettyKoulutettava(
    val hakemusOid: String,
    val arvioijaOid: String,
    val tiiviste: String?,
    val lahetetty: OffsetDateTime?,
    val lahetysyritys: OffsetDateTime,
    val lahetysvirhe: String?,
) {
    companion object {
        val fromRow =
            RowMapper { rs, _ ->
                LahetettyKoulutettava(
                    hakemusOid = rs.getString("hakemus_oid"),
                    arvioijaOid = rs.getString("arvioija_oid"),
                    tiiviste = rs.getString("tiiviste"),
                    lahetetty = rs.getObject("lahetetty", OffsetDateTime::class.java),
                    lahetysyritys = rs.getObject("lahetysyritys", OffsetDateTime::class.java),
                    lahetysvirhe = rs.getString("lahetysvirhe"),
                )
            }
    }
}

@Repository
class KoulutettavaRepository(
    private val jdbc: NamedParameterJdbcTemplate,
) {
    @WithSpan
    fun haeKaikki(): List<LahetettyKoulutettava> =
        jdbc.query(
            "SELECT * FROM yki_arvioijahakemus_koulutettava ORDER BY hakemus_oid",
            LahetettyKoulutettava.fromRow,
        )

    @WithSpan
    fun merkitseLahetetyksi(
        hakemusOid: String,
        arvioijaOid: String,
        tiiviste: String,
        hetki: OffsetDateTime,
    ) {
        jdbc.update(
            """
            INSERT INTO yki_arvioijahakemus_koulutettava
                (hakemus_oid, arvioija_oid, tiiviste, lahetetty, lahetysyritys, lahetysvirhe)
            VALUES (:hakemusOid, :arvioijaOid, :tiiviste, :hetki, :hetki, NULL)
            ON CONFLICT (hakemus_oid) DO UPDATE SET
                arvioija_oid = EXCLUDED.arvioija_oid,
                tiiviste = EXCLUDED.tiiviste,
                lahetetty = EXCLUDED.lahetetty,
                lahetysyritys = EXCLUDED.lahetysyritys,
                lahetysvirhe = NULL
            """.trimIndent(),
            MapSqlParameterSource()
                .addValue("hakemusOid", hakemusOid)
                .addValue("arvioijaOid", arvioijaOid)
                .addValue("tiiviste", tiiviste)
                .addValue("hetki", hetki),
        )
    }

    /** Aiemman onnistuneen lahetyksen tiiviste ja aika sailyvat: Solkissa on yha se sisalto. */
    @WithSpan
    fun merkitseLahetysvirhe(
        hakemusOid: String,
        arvioijaOid: String,
        virhe: String,
        hetki: OffsetDateTime,
    ) {
        jdbc.update(
            """
            INSERT INTO yki_arvioijahakemus_koulutettava
                (hakemus_oid, arvioija_oid, lahetysyritys, lahetysvirhe)
            VALUES (:hakemusOid, :arvioijaOid, :hetki, :virhe)
            ON CONFLICT (hakemus_oid) DO UPDATE SET
                arvioija_oid = EXCLUDED.arvioija_oid,
                lahetysyritys = EXCLUDED.lahetysyritys,
                lahetysvirhe = EXCLUDED.lahetysvirhe
            """.trimIndent(),
            MapSqlParameterSource()
                .addValue("hakemusOid", hakemusOid)
                .addValue("arvioijaOid", arvioijaOid)
                .addValue("virhe", virhe)
                .addValue("hetki", hetki),
        )
    }

    /** Puuttuva oikeus nakyy atarussa tyhjana listauksena, joten tyhja listaus ei poista mitaan. */
    @WithSpan
    fun poistaVanhentuneet(listauksessa: Collection<String>): Int {
        if (listauksessa.isEmpty()) return 0
        return jdbc.update(
            "DELETE FROM yki_arvioijahakemus_koulutettava WHERE hakemus_oid NOT IN (:listauksessa)",
            MapSqlParameterSource("listauksessa", listauksessa),
        )
    }
}
