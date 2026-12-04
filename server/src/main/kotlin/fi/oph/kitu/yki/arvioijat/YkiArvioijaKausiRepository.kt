package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.oid.Oid
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Transactional
import java.sql.PreparedStatement
import java.time.LocalDate

data class Kausioikeus(
    val kieli: Tutkintokieli,
    val tasot: Set<Tutkintotaso>,
)

@Repository
class YkiArvioijaKausiRepository(
    private val jdbcTemplate: JdbcTemplate,
    private val namedJdbcTemplate: NamedParameterJdbcTemplate,
) {
    @WithSpan
    fun findKaudet(arvioijaId: Int): List<YkiArviointikausiEntity> {
        val kaudet =
            jdbcTemplate.query(
                """
                SELECT * FROM yki_arvioija_arviointikausi
                WHERE arvioija_id = ?
                ORDER BY alkupaiva DESC, id DESC
                """.trimIndent(),
                YkiArviointikausiEntity.fromRow,
                arvioijaId,
            )
        if (kaudet.isEmpty()) return kaudet

        val oikeudet = findOikeudet(kaudet.mapNotNull { it.id?.toInt() }).groupBy { it.kausiId?.toInt() }
        return kaudet.map { kausi -> kausi.copy(oikeudet = oikeudet[kausi.id?.toInt()].orEmpty()) }
    }

    @WithSpan
    fun findKausi(kausiId: Int): YkiArviointikausiEntity? =
        jdbcTemplate
            .query(
                "SELECT * FROM yki_arvioija_arviointikausi WHERE id = ?",
                YkiArviointikausiEntity.fromRow,
                kausiId,
            ).firstOrNull()
            ?.let { kausi -> kausi.copy(oikeudet = findOikeudet(listOf(kausiId))) }

    private fun findOikeudet(kausiIdt: List<Int>): List<YkiArviointikausiOikeusEntity> {
        if (kausiIdt.isEmpty()) return emptyList()
        return jdbcTemplate.query({ connection ->
            connection
                .prepareStatement(
                    """
                    SELECT * FROM yki_arvioija_arviointikausi_oikeus
                    WHERE kausi_id = ANY (?)
                    ORDER BY kieli
                    """.trimIndent(),
                ).apply { setArray(1, connection.createArrayOf("integer", kausiIdt.toTypedArray())) }
        }, YkiArviointikausiOikeusEntity.fromRow)
    }

    @WithSpan
    @Transactional
    fun lisaaKausi(
        arvioijaId: Int,
        alkupaiva: LocalDate,
        paattymispaiva: LocalDate?,
        oikeudet: List<Kausioikeus>,
        ashaNumero: String?,
        tekija: Oid?,
    ): Int {
        val kausiId =
            jdbcTemplate.queryForObject(
                """
                INSERT INTO yki_arvioija_arviointikausi
                    (arvioija_id, alkupaiva, paattymispaiva, asha_numero, luoja_oid, muokkaaja_oid)
                VALUES (?, ?, ?, ?, ?, ?)
                RETURNING id
                """.trimIndent(),
                Int::class.java,
                arvioijaId,
                alkupaiva,
                paattymispaiva,
                ashaNumero,
                tekija?.toString(),
                tekija?.toString(),
            )!!

        kirjoitaOikeudet(kausiId, oikeudet)
        return kausiId
    }

    @WithSpan
    @Transactional
    fun paivitaKausi(
        kausiId: Int,
        alkupaiva: LocalDate,
        paattymispaiva: LocalDate?,
        oikeudet: List<Kausioikeus>,
        ashaNumero: String?,
        tekija: Oid?,
    ) {
        jdbcTemplate.update(
            """
            UPDATE yki_arvioija_arviointikausi
            SET alkupaiva = ?, paattymispaiva = ?, asha_numero = ?, muokattu = now(), muokkaaja_oid = ?
            WHERE id = ?
            """.trimIndent(),
            alkupaiva,
            paattymispaiva,
            ashaNumero,
            tekija?.toString(),
            kausiId,
        )

        korvaaOikeudet(kausiId, oikeudet)
    }

    /** Passivointi vain kiristaa kautta: ilman LEASTia klikkaus pidentaisi jo paattynytta kautta. */
    @WithSpan
    @Transactional
    fun passivoiKausi(
        kausiId: Int,
        tanaan: LocalDate,
        tekija: Oid?,
    ) {
        jdbcTemplate.update(
            """
            UPDATE yki_arvioija_arviointikausi
            SET paattymispaiva = LEAST(COALESCE(paattymispaiva, ?), ?),
                passivoitu = COALESCE(passivoitu, now()),
                passivoija_oid = COALESCE(passivoija_oid, ?),
                muokattu = now(),
                muokkaaja_oid = ?
            WHERE id = ?
            """.trimIndent(),
            tanaan,
            tanaan,
            tekija?.toString(),
            tekija?.toString(),
            kausiId,
        )
    }

    @WithSpan
    @Transactional
    fun poistaKausi(kausiId: Int) {
        jdbcTemplate.update("DELETE FROM yki_arvioija_arviointikausi WHERE id = ?", kausiId)
    }

    @WithSpan
    fun findMuutosloki(arvioijaId: Int): List<YkiArvioijaKausiEntity> =
        jdbcTemplate.query(
            "SELECT * FROM yki_arvioija_kausi WHERE arvioija_id = ? ORDER BY kirjattu DESC, id DESC",
            YkiArvioijaKausiEntity.fromRow,
            arvioijaId,
        )

    @WithSpan
    fun kirjaaMuutos(
        arvioijaId: Int,
        kausiId: Int?,
        toimenpide: Kausitoimenpide,
        kausi: YkiArviointikausiEntity,
        jatkorekisterointi: Boolean,
        tekija: Oid?,
    ) {
        if (kausi.oikeudet.isEmpty()) return
        jdbcTemplate.batchUpdate(
            """
            INSERT INTO yki_arvioija_kausi
                (arvioija_id, kieli, tasot, tila, kauden_alkupaiva, kauden_paattymispaiva,
                 jatkorekisterointi, asha_numero, toimenpide, kausi_id, kirjaaja_oid)
            VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?)
            """.trimIndent(),
            kausi.oikeudet,
            kausi.oikeudet.size,
        ) { ps: PreparedStatement, oikeus: YkiArviointikausiOikeusEntity ->
            ps.setInt(1, arvioijaId)
            ps.setString(2, oikeus.kieli.toString())
            ps.setArray(3, ps.connection.createArrayOf("text", oikeus.tasot.normalisoidutTasot()))
            ps.setObject(4, kausi.alkupaiva)
            ps.setObject(5, kausi.paattymispaiva)
            ps.setBoolean(6, jatkorekisterointi)
            ps.setString(7, kausi.ashaNumero)
            ps.setString(8, toimenpide.name)
            ps.setObject(9, kausiId)
            ps.setString(10, tekija?.toString())
        }
    }

    /**
     * Kirjaa kauden muutoslokiin sellaisena kuin se on kirjaushetkella. [kieli] rajaa kirjauksen
     * yhteen kauden kielista.
     */
    @WithSpan
    fun kirjaaKausi(
        arvioijaId: Int,
        kausiId: Int,
        toimenpide: Kausitoimenpide,
        tekija: Oid?,
        kieli: Tutkintokieli? = null,
    ) {
        val kausi = findKausi(kausiId) ?: return
        val ensimmainen = findKaudet(arvioijaId).minOfOrNull { it.alkupaiva }
        kirjaaMuutos(
            arvioijaId = arvioijaId,
            kausiId = kausiId,
            toimenpide = toimenpide,
            kausi = kausi.copy(oikeudet = kausi.oikeudet.filter { kieli == null || it.kieli == kieli }),
            jatkorekisterointi = ensimmainen != null && kausi.alkupaiva > ensimmainen,
            tekija = tekija,
        )
    }

    @WithSpan
    fun findAjankohtaisetOikeudet(
        arvioijaId: Int,
        tanaan: LocalDate,
    ): List<AjankohtainenOikeus> =
        namedJdbcTemplate.query(
            """
            SELECT * FROM (${Arviointioikeusnakyma.SQL}) oikeus
            WHERE arvioija_id = :arvioijaId
            ORDER BY kieli
            """.trimIndent(),
            mapOf("arvioijaId" to arvioijaId, "tanaan" to tanaan),
            AjankohtainenOikeus.fromRow,
        )

    /** Siirtaa arvioijan ensimmaista rekisterointipaivaa vain aikaisemmaksi, jottei tuotu arvo katoa. */
    @WithSpan
    fun paivitaEnsimmainenRekisterointipaiva(arvioijaId: Int) {
        jdbcTemplate.update(
            """
            UPDATE yki_arvioija
            SET arvioijan_ensimmainen_rekisterointipaiva = vanhin.alkupaiva
            FROM (SELECT min(alkupaiva) AS alkupaiva
                  FROM yki_arvioija_arviointikausi
                  WHERE arvioija_id = ?) vanhin
            WHERE yki_arvioija.id = ?
              AND vanhin.alkupaiva IS NOT NULL
              AND (yki_arvioija.arvioijan_ensimmainen_rekisterointipaiva IS NULL
                   OR yki_arvioija.arvioijan_ensimmainen_rekisterointipaiva > vanhin.alkupaiva)
            """.trimIndent(),
            arvioijaId,
            arvioijaId,
        )
    }

    /** Arvioijatason passivointi paattaa kaikki viela voimassa olevat kaudet, vain kiristaen. */
    @WithSpan
    @Transactional
    fun passivoiKaudet(
        arvioijaId: Int,
        tanaan: LocalDate,
        tekija: Oid?,
    ): List<Int> =
        jdbcTemplate
            .queryForList(
                """
                UPDATE yki_arvioija_arviointikausi
                SET paattymispaiva = LEAST(COALESCE(paattymispaiva, ?), ?),
                    passivoitu = COALESCE(passivoitu, now()),
                    passivoija_oid = COALESCE(passivoija_oid, ?),
                    muokattu = now(),
                    muokkaaja_oid = ?
                WHERE arvioija_id = ?
                  AND (paattymispaiva IS NULL OR paattymispaiva >= ?)
                RETURNING id
                """.trimIndent(),
                Int::class.java,
                tanaan,
                tanaan,
                tekija?.toString(),
                tekija?.toString(),
                arvioijaId,
                tanaan,
            ).filterNotNull()

    /**
     * Sailytysajan alkuhetki nollataan kun merkinnalla on voimassa oleva tai tuleva kausi: uusi
     * kausi on uusi rekisterointi, joka kumoaa aiemman passivoinnin. Tulevakin kausi kumoaa, koska
     * muuten kauden paatyttya sailytysaika laskettaisiin vanhasta leimasta ja merkinta poistuisi heti.
     *
     * Ehto ohittaa passivoidut kaudet. Tanaan katkaistu kausi on paattymispaivan
     * inklusiivisuuden takia viela tanaan AKTIIVINEN, joten ilman ohitusta mika tahansa saman
     * paivan muokkaus pyyhkisi juuri asetetun leiman.
     */
    @WithSpan
    fun poistaPassivointileimaJosKausiVoimassaTaiTulossa(
        arvioijaId: Int,
        tanaan: LocalDate,
    ) {
        namedJdbcTemplate.update(
            """
            UPDATE yki_arvioija
            SET passivoitu = NULL
            WHERE id = :arvioijaId
              AND EXISTS (
                  SELECT 1 FROM yki_arvioija_arviointikausi kausi
                  WHERE kausi.arvioija_id = yki_arvioija.id
                    AND kausi.passivoitu IS NULL
                    AND (kausi.paattymispaiva IS NULL OR kausi.paattymispaiva >= :tanaan)
              )
            """.trimIndent(),
            mapOf("arvioijaId" to arvioijaId, "tanaan" to tanaan),
        )
    }

    /** Kausimuutos on lahetettava Solkiin, joten rivi palautetaan lahetysjonoon. */
    @WithSpan
    fun merkitseMuuttuneeksi(
        arvioijaId: Int,
        tekija: Oid?,
    ) {
        jdbcTemplate.update(
            """
            UPDATE yki_arvioija
            SET muokattu = now(),
                muokkaaja_oid = ?,
                solkiin_lahetetty = NULL,
                solki_lahetysvirhe = NULL,
                solki_lahetysyritykset = 0
            WHERE id = ?
            """.trimIndent(),
            tekija?.toString(),
            arvioijaId,
        )
    }

    /**
     * Kausimuutoksen jalkeen paivitettavat arvioijan tiedot. Solkiin lahtevat kaikki kaudet, joten
     * jokainen kausimuutos palauttaa rivin lahetysjonoon, myos paattyneen kauden korjaus.
     */
    @WithSpan
    @Transactional
    fun paivitaArvioijaKausimuutoksenJalkeen(
        arvioijaId: Int,
        tekija: Oid?,
        tanaan: LocalDate,
    ) {
        paivitaEnsimmainenRekisterointipaiva(arvioijaId)
        poistaPassivointileimaJosKausiVoimassaTaiTulossa(arvioijaId, tanaan)
        merkitseMuuttuneeksi(arvioijaId, tekija)
    }

    /**
     * Solkin lahettama arviointioikeus: yhden kielen kausi sellaisena kuin Solki sen tuntee.
     * Kausitauluissa tilaa ei tallenneta, joten Solkin passivoima oikeus, jonka paattymispaiva
     * puuttuu tai on vasta tulossa, paatetaan eiliseen. Jos kielella on jo samana paivana alkanut
     * ja paattynyt kausi, sita kaytetaan, jotta sama lahetys eri paivina ei siirra paattymispaivaa.
     *
     * Kieli poistetaan arvioijan muilta kausilta, jotka ovat paallekkain lahetetyn jakson kanssa.
     * Jakson ulkopuoliset kaudet jaavat historiaksi.
     *
     * @return kausi, jos kielen kausi tai tasot muuttuivat, muuten null
     */
    @WithSpan
    @Transactional
    fun asetaKielenKausi(
        arvioijaId: Int,
        oikeus: Kausioikeus,
        alkupaiva: LocalDate,
        paattymispaiva: LocalDate?,
        passivoitu: Boolean,
        tanaan: LocalDate,
    ): YkiArviointikausiEntity? {
        val kielenKaudet = findKaudet(arvioijaId).filter { kausi -> kausi.oikeudet.any { it.kieli == oikeus.kieli } }
        val katkaistava = passivoitu && (paattymispaiva == null || !paattymispaiva.isBefore(tanaan))
        val joPaattynyt =
            kielenKaudet
                .filter { katkaistava && it.alkupaiva == alkupaiva && it.paattymispaiva?.isBefore(tanaan) == true }
                .maxByOrNull { it.paattymispaiva!! }
        val kohteenPaattymispaiva =
            when {
                !katkaistava -> paattymispaiva
                joPaattynyt != null -> joPaattynyt.paattymispaiva
                else -> tanaan.minusDays(1)
            }

        val (kohde, muut) =
            kielenKaudet.partition { it.alkupaiva == alkupaiva && it.paattymispaiva == kohteenPaattymispaiva }
        val korvattavat =
            muut.filter { kausi ->
                (paattymispaiva == null || !kausi.alkupaiva.isAfter(paattymispaiva)) &&
                    (kausi.paattymispaiva == null || !kausi.paattymispaiva.isBefore(alkupaiva))
            }
        val ennallaan =
            korvattavat.isEmpty() &&
                kohde.singleOrNull()?.oikeudet?.any { it.kieli == oikeus.kieli && it.tasot == oikeus.tasot } == true
        if (ennallaan) return null

        korvattavat.forEach { kausi ->
            jdbcTemplate.update(
                "DELETE FROM yki_arvioija_arviointikausi_oikeus WHERE kausi_id = ? AND kieli = ?::yki_tutkintokieli",
                kausi.id?.toInt(),
                oikeus.kieli.toString(),
            )
        }
        val kausiId =
            jdbcTemplate.queryForObject(
                """
                INSERT INTO yki_arvioija_arviointikausi (arvioija_id, alkupaiva, paattymispaiva, passivoitu)
                VALUES (?, ?, ?, CASE WHEN ? THEN now() END)
                ON CONFLICT ON CONSTRAINT yki_arvioija_arviointikausi_unique DO UPDATE
                    SET muokattu = yki_arvioija_arviointikausi.muokattu
                RETURNING id
                """.trimIndent(),
                Int::class.java,
                arvioijaId,
                alkupaiva,
                kohteenPaattymispaiva,
                katkaistava && joPaattynyt == null,
            )!!
        kirjoitaOikeudet(kausiId, listOf(oikeus))
        jdbcTemplate.update(
            """
            DELETE FROM yki_arvioija_arviointikausi kausi
            WHERE kausi.arvioija_id = ?
              AND NOT EXISTS (
                  SELECT 1 FROM yki_arvioija_arviointikausi_oikeus oikeus WHERE oikeus.kausi_id = kausi.id
              )
            """.trimIndent(),
            arvioijaId,
        )

        return findKausi(kausiId)
    }

    /** Siirtaa arvioijan ensimmaista rekisterointipaivaa annettuun paivaan, jos se on aiempi. */
    @WithSpan
    fun aikaistaEnsimmaistaRekisterointipaivaa(
        arvioijaId: Int,
        paiva: LocalDate,
    ) {
        jdbcTemplate.update(
            """
            UPDATE yki_arvioija
            SET arvioijan_ensimmainen_rekisterointipaiva = ?
            WHERE id = ?
              AND (arvioijan_ensimmainen_rekisterointipaiva IS NULL
                   OR arvioijan_ensimmainen_rekisterointipaiva > ?)
            """.trimIndent(),
            paiva,
            arvioijaId,
            paiva,
        )
    }

    /**
     * Rivin id lahetetaan Solkiin arviointioikeuden tunnisteena, joten olemassa olevan kielen rivi
     * paivitetaan paikallaan eika sita poisteta ja lisata uudelleen. Vanhentuneet kielet eivat ole
     * kausilomakkeella, joten niita ei poisteta.
     */
    private fun korvaaOikeudet(
        kausiId: Int,
        oikeudet: List<Kausioikeus>,
    ) {
        val sailytettavat =
            (oikeudet.map { it.kieli } + Tutkintokieli.entries.filter { it.isLegacy() })
                .distinct()
                .map { it.toString() }
                .toTypedArray()
        jdbcTemplate.update { connection ->
            connection
                .prepareStatement(
                    "DELETE FROM yki_arvioija_arviointikausi_oikeus WHERE kausi_id = ? AND kieli::text <> ALL (?)",
                ).apply {
                    setInt(1, kausiId)
                    setArray(2, connection.createArrayOf("text", sailytettavat))
                }
        }
        kirjoitaOikeudet(kausiId, oikeudet)
    }

    private fun kirjoitaOikeudet(
        kausiId: Int,
        oikeudet: List<Kausioikeus>,
    ) {
        if (oikeudet.isEmpty()) return
        jdbcTemplate.batchUpdate(
            """
            INSERT INTO yki_arvioija_arviointikausi_oikeus (kausi_id, kieli, tasot)
            VALUES (?, ?, ?)
            ON CONFLICT ON CONSTRAINT yki_arvioija_arviointikausi_oikeus_unique
                DO UPDATE SET tasot = EXCLUDED.tasot
            """.trimIndent(),
            oikeudet,
            oikeudet.size,
        ) { ps: PreparedStatement, oikeus: Kausioikeus ->
            ps.setInt(1, kausiId)
            ps.setString(2, oikeus.kieli.toString())
            ps.setArray(3, ps.connection.createArrayOf("text", oikeus.tasot.normalisoidutTasot()))
        }
    }
}

internal fun Set<Tutkintotaso>.normalisoidutTasot(): Array<String> = map { it.name }.sorted().toTypedArray()
