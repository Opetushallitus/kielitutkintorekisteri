package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.jdbc.getEnum
import fi.oph.kitu.jdbc.getLocalDateOrNull
import fi.oph.kitu.jdbc.getTypedArray
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import org.springframework.jdbc.core.RowMapper
import java.time.LocalDate

/**
 * Arvioijan ajankohtainen arviointioikeus yhdella kielella: se kausi, joka kielella on voimassa,
 * tulossa tai viimeksi paattynyt. Rivia ei tallenneta, vaan se johdetaan kausista [SQL]:lla.
 */
data class AjankohtainenOikeus(
    val arvioijaId: Int,
    val kausiId: Int,
    val kieli: Tutkintokieli,
    val tasot: Set<Tutkintotaso>,
    val tila: Rekisterointitila,
    val kaudenAlkupaiva: LocalDate,
    val kaudenPaattymispaiva: LocalDate?,
    val jatkorekisterointi: Boolean,
    val ensimmainenRekisterointipaiva: LocalDate,
    val ashaNumero: String?,
) {
    companion object {
        val fromRow =
            RowMapper { rs, _ ->
                AjankohtainenOikeus(
                    arvioijaId = rs.getInt("arvioija_id"),
                    kausiId = rs.getInt("kausi_id"),
                    kieli = rs.getEnum<Tutkintokieli>("kieli"),
                    tasot = rs.getTypedArray("tasot") { taso -> Tutkintotaso.valueOf(taso) }.toSet(),
                    tila = rs.getEnum<Rekisterointitila>("tila"),
                    kaudenAlkupaiva = rs.getDate("kauden_alkupaiva").toLocalDate(),
                    kaudenPaattymispaiva = rs.getLocalDateOrNull("kauden_paattymispaiva"),
                    jatkorekisterointi = rs.getBoolean("jatkorekisterointi"),
                    ensimmainenRekisterointipaiva = rs.getDate("ensimmainen_rekisterointipaiva").toLocalDate(),
                    ashaNumero = rs.getString("asha_numero"),
                )
            }
    }
}

object Arviointioikeusnakyma {
    /**
     * Yksi rivi arvioijan kielta kohden. Kaytetaan alikyselyna: `FROM ($SQL) oikeus`. Paiva
     * sidotaan parametrina `:tanaan`, koska CURRENT_DATE on kannan aikavyohykkeessa eika
     * kiinnitetty testikello ohjaa sita.
     */
    val SQL =
        """
        SELECT DISTINCT ON (kausi.arvioija_id, oikeus.kieli)
               kausi.arvioija_id,
               kausi.id AS kausi_id,
               oikeus.kieli,
               oikeus.tasot,
               ${Rekisterointitila.sql("kausi.alkupaiva", "kausi.paattymispaiva")} AS tila,
               kausi.alkupaiva AS kauden_alkupaiva,
               kausi.paattymispaiva AS kauden_paattymispaiva,
               kausi.asha_numero,
               -- Ehto 5. Ensimmainen rekisterointipaiva on arvioijalle tuotu paiva tai hanen
               -- varhaisimman kautensa alkupaiva, kumpi on aiempi.
               LEAST(
                   arvioija.arvioijan_ensimmainen_rekisterointipaiva,
                   min(kausi.alkupaiva) OVER (PARTITION BY kausi.arvioija_id)
               ) AS ensimmainen_rekisterointipaiva,
               -- Ehto 6. Jatkorekisterointi on kausi, joka alkaa ensimmaisen rekisterointipaivan jalkeen.
               kausi.alkupaiva > LEAST(
                   arvioija.arvioijan_ensimmainen_rekisterointipaiva,
                   min(kausi.alkupaiva) OVER (PARTITION BY kausi.arvioija_id)
               ) AS jatkorekisterointi
        FROM yki_arvioija_arviointikausi kausi
        JOIN yki_arvioija_arviointikausi_oikeus oikeus ON oikeus.kausi_id = kausi.id
        JOIN yki_arvioija arvioija ON arvioija.id = kausi.arvioija_id
        ORDER BY kausi.arvioija_id,
                 oikeus.kieli,
                 -- Ehto 1. Ennen alkuaan paattyva kausi (passivoinnissa katkaistu tuleva kausi)
                 -- valitaan vain, jos kielella ei ole muuta kautta.
                 (kausi.paattymispaiva < kausi.alkupaiva) IS TRUE,
                 -- Ehto 2. Voimassa oleva kausi voittaa tulevan ja tuleva paattyneen.
                 CASE
                     WHEN kausi.alkupaiva > :tanaan THEN 1
                     WHEN kausi.paattymispaiva < :tanaan THEN 2
                     ELSE 0
                 END,
                 -- Ehto 3. Tulevista valitaan aikaisimmin alkava.
                 CASE WHEN kausi.alkupaiva > :tanaan THEN kausi.alkupaiva END,
                 -- Ehto 4. Voimassa olevista valitaan myohaisimmin alkanut ja paattyneista
                 -- myohaisimmin paattynyt.
                 CASE
                     WHEN kausi.alkupaiva > :tanaan THEN NULL
                     WHEN kausi.paattymispaiva < :tanaan THEN kausi.paattymispaiva
                     ELSE kausi.alkupaiva
                 END DESC,
                 CASE WHEN kausi.alkupaiva > :tanaan THEN kausi.id ELSE -kausi.id END
        """.trimIndent()
}
