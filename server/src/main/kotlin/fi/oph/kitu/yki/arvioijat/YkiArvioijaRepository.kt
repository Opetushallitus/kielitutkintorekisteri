package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.jdbc.orderSql
import fi.oph.kitu.jdbc.pageSql
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oid.getOid
import fi.oph.kitu.yki.Tutkintokieli
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.dao.OptimisticLockingFailureException
import org.springframework.data.repository.CrudRepository
import org.springframework.data.repository.PagingAndSortingRepository
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.time.LocalDate
import java.time.OffsetDateTime
import java.time.ZoneOffset

data class AktiivinenArvioija(
    val id: Int,
    val oid: Oid,
)

interface CustomYkiArvioijaRepository {
    /**
     * @param odotettuMuokkaushetki optimistinen lukitus: kun annettu, paivitys tehdaan vain jos
     *   rivin `muokattu` on yha tama. Muuten heittaa [OptimisticLockingFailureException]in.
     */
    fun tallenna(
        arvioija: YkiArvioijaEntity,
        tekija: Oid? = null,
        lahde: Tallennuslahde = Tallennuslahde.KITU,
        odotettuMuokkaushetki: OffsetDateTime? = null,
    ): Int

    /**
     * Tallentaa arvioijan ja hanen uuden kautensa yhdessa transaktiossa ja kirjaa kauden
     * muutoslokiin. Heittaa [OptimisticLockingFailureException]in kuten [tallenna].
     */
    fun tallennaArvioijaJaKausi(
        arvioija: YkiArvioijaEntity,
        kausi: UusiKausi,
        tanaan: LocalDate,
        tekija: Oid? = null,
        odotettuMuokkaushetki: OffsetDateTime? = null,
    ): Int

    /**
     * Solkin lahettama arvioija kaikkine tietoineen. Lahetyksesta puuttuvien kielten kaudet
     * jaavat ennalleen: Solkin lahetyksen kattavuudesta ei ole sopimusta. Rivi ei palaa
     * Solki-lahetysjonoon.
     */
    fun tallennaSolkinLahetys(
        arvioija: YkiArvioija,
        tanaan: LocalDate,
    ): Int

    /**
     * Paattaa arvioijan voimassa olevat ja tulevat kaudet tahan paivaan ja asettaa sailytysajan
     * alkuhetken, jos sita ei ole jo asetettu.
     */
    fun passivoiArvioija(
        id: Int,
        passivointihetki: OffsetDateTime,
        tanaan: LocalDate,
        tekija: Oid?,
    )

    fun findByArvioijaOid(arvioijaOid: Oid): YkiArvioijaEntity?

    /** Loytaa myos anonymisoidun merkinnan, jonka kaudet palaavat, kun henkilo lisataan uudelleen. */
    fun findArvioijaIdByOid(arvioijaOid: Oid): Int?

    fun findArvioijaById(id: Int): YkiArvioijaEntity?

    fun findKausihistoria(arvioijaId: Int): List<YkiArvioijaKausiEntity>

    fun findForListView(
        params: YkiArvioijaParams,
        tanaan: LocalDate,
    ): List<YkiArvioijaListRow>

    fun countForListView(
        params: YkiArvioijaParams,
        tanaan: LocalDate,
    ): Int

    /**
     * Solki-lahetysjono: rivit joita ei ole lahetetty muokkauksen jalkeen. [maxYritykset] rajaa
     * nopeisiin uusintoihin; null poimii kaikki, jolloin yollinen ajo yrittaa myos pitkaan
     * epaonnistuneet uudelleen.
     */
    fun findLahetettavat(
        maxYritykset: Int? = null,
        limit: Int = LAHETYSERAN_KOKO,
    ): List<YkiArvioijaEntity>

    fun countSolkiLahetysvirheet(): Long

    /**
     * @param lahetettyVersio rivin `muokattu` lahetyshetkella. Jos rivia on muokattu sen jalkeen,
     *   leimaa ei anneta: muuten samanaikainen muokkaus putoaisi jonosta lahettamatta.
     * @param solkiTunnus Solkin palauttama arvioijatunnus. Tyhja ei nollaa jo tallennettua arvoa.
     */
    fun merkitseLahetetyksi(
        id: Int,
        lahetettyVersio: OffsetDateTime?,
        solkiTunnus: String? = null,
    )

    fun merkitseLahetysvirhe(
        id: Int,
        virhe: String,
    )

    /**
     * Tyhjentaa henkilotiedot merkinnoilta, joiden viimeinen kausi paattyi ennen [raja]a, ja kirjaa
     * jokaisesta poistoilmoituksen Solki-lahetysjonoon ([YkiArvioijaPoistoRepository]). Oppijanumero,
     * kaudet, kielet ja tasot sailyvat. Palauttaa anonymisoitujen oppijanumerot auditlokia varten.
     */
    fun anonymisoiSailytysajanYlittaneet(
        tanaan: LocalDate,
        raja: Instant,
    ): List<Oid>

    fun findAktiivisetArvioijat(tanaan: LocalDate): List<AktiivinenArvioija>

    fun findAnonymisoimattomat(): List<YkiArvioijaEntity>

    fun countAnonymisoimattomat(): Long
}

data class UusiKausi(
    val alkupaiva: LocalDate,
    val paattymispaiva: LocalDate?,
    val oikeudet: List<Kausioikeus>,
    val ashaNumero: String?,
)

@Repository
class CustomYkiArvioijaRepositoryImpl(
    val jdbcTemplate: JdbcTemplate,
    val namedJdbcTemplate: NamedParameterJdbcTemplate,
    val kausiRepository: YkiArvioijaKausiRepository,
) : CustomYkiArvioijaRepository {
    companion object {
        /** Yksi rivi arvioijan kielta kohden: kielen ajankohtainen kausi, ks. [Arviointioikeusnakyma]. */
        private val LIST_VIEW_SELECT =
            """
            SELECT yki_arvioija.*,
                   yki_arvioija.id AS arvioija_id,
                   oikeus.kieli,
                   oikeus.tasot,
                   oikeus.tila,
                   oikeus.kauden_alkupaiva,
                   oikeus.kauden_paattymispaiva,
                   oikeus.jatkorekisterointi,
                   oikeus.ensimmainen_rekisterointipaiva,
                   oikeus.asha_numero
            FROM yki_arvioija
            JOIN (${Arviointioikeusnakyma.SQL}) oikeus ON oikeus.arvioija_id = yki_arvioija.id
            WHERE yki_arvioija.anonymisoitu IS NULL
            """.trimIndent()

        private val VANHENTUNEET_KIELET =
            Tutkintokieli.entries.filter { it.isLegacy() }.joinToString { "'$it'" }
    }

    /**
     * Tallentaa arvioijan omat tiedot. Kaudet kirjoitetaan [YkiArvioijaKausiRepository]n kautta.
     * [Tallennuslahde.KITU]lla rivi jaa Solki-lahetysjonoon; [Tallennuslahde.SOLKI]lla ei, koska
     * Solkin omaa dataa ei laheteta takaisin Solkiin.
     */
    @WithSpan
    @Transactional
    override fun tallenna(
        arvioija: YkiArvioijaEntity,
        tekija: Oid?,
        lahde: Tallennuslahde,
        odotettuMuokkaushetki: OffsetDateTime?,
    ): Int =
        upsertArvioija(arvioija, tekija, lahde, odotettuMuokkaushetki)?.id?.toInt()
            ?: throw OptimisticLockingFailureException(
                "Arvioijan ${arvioija.arvioijaOid} tietoja on muokattu samanaikaisesti",
            )

    @WithSpan
    @Transactional
    override fun tallennaArvioijaJaKausi(
        arvioija: YkiArvioijaEntity,
        kausi: UusiKausi,
        tanaan: LocalDate,
        tekija: Oid?,
        odotettuMuokkaushetki: OffsetDateTime?,
    ): Int {
        val arvioijaId = tallenna(arvioija, tekija, Tallennuslahde.KITU, odotettuMuokkaushetki)
        val kausiId =
            kausiRepository.lisaaKausi(
                arvioijaId,
                kausi.alkupaiva,
                kausi.paattymispaiva,
                kausi.oikeudet,
                kausi.ashaNumero,
                tekija,
            )
        kausiRepository.kirjaaKausi(arvioijaId, kausiId, Kausitoimenpide.LISAYS, tekija)
        kausiRepository.paivitaEnsimmainenRekisterointipaiva(arvioijaId)
        kausiRepository.poistaPassivointileimaJosKausiVoimassaTaiTulossa(arvioijaId, tanaan)
        return arvioijaId
    }

    @WithSpan
    @Transactional
    override fun tallennaSolkinLahetys(
        arvioija: YkiArvioija,
        tanaan: LocalDate,
    ): Int {
        val arvioijaId = tallenna(arvioija.toEntity(), null, Tallennuslahde.SOLKI, null)

        arvioija.arviointioikeudet.forEach { oikeus ->
            kausiRepository
                .asetaKielenKausi(
                    arvioijaId = arvioijaId,
                    oikeus = Kausioikeus(oikeus.kieli, oikeus.tasot),
                    alkupaiva = oikeus.kaudenAlkupaiva ?: arvioija.ensimmainenRekisterointipaiva,
                    paattymispaiva = oikeus.kaudenPaattymispaiva,
                    passivoitu = oikeus.tila == YkiArvioijaTila.PASSIVOITU,
                    tanaan = tanaan,
                )?.let { kausi ->
                    kausiRepository.kirjaaKausi(
                        arvioijaId,
                        kausi.id!!.toInt(),
                        Kausitoimenpide.TALLENNUS,
                        tekija = null,
                        kieli = oikeus.kieli,
                    )
                }
        }
        kausiRepository.aikaistaEnsimmaistaRekisterointipaivaa(arvioijaId, arvioija.ensimmainenRekisterointipaiva)
        kausiRepository.paivitaEnsimmainenRekisterointipaiva(arvioijaId)
        kausiRepository.poistaPassivointileimaJosKausiVoimassaTaiTulossa(arvioijaId, tanaan)
        return arvioijaId
    }

    @WithSpan
    @Transactional
    override fun passivoiArvioija(
        id: Int,
        passivointihetki: OffsetDateTime,
        tanaan: LocalDate,
        tekija: Oid?,
    ) {
        kausiRepository.passivoiKaudet(id, tanaan, tekija).forEach { kausiId ->
            kausiRepository.kirjaaKausi(id, kausiId, Kausitoimenpide.PASSIVOINTI, tekija)
        }
        jdbcTemplate.update(
            "UPDATE yki_arvioija SET passivoitu = COALESCE(passivoitu, ?) WHERE id = ?",
            passivointihetki,
            id,
        )
        kausiRepository.merkitseMuuttuneeksi(id, tekija)
    }

    private fun upsertArvioija(
        arvioija: YkiArvioijaEntity,
        tekija: Oid?,
        lahde: Tallennuslahde,
        odotettuMuokkaushetki: OffsetDateTime?,
    ): YkiArvioijaEntity? {
        // Solkista tullut rivi leimataan lahetetyksi kannan omalla now()-arvolla, jotta se on
        // tasmalleen sama kuin muokattu: pienikin ero jattaisi rivin lahetysjonoon (V117:n
        // osittainen indeksi) ja lahettaisi Solkin oman datan takaisin Solkiin. Jos rivi oli jo
        // jonossa, leimaa ei anneta: kitun lahettamaton muutos ei saa kadota jonosta.
        val uudenRivinLahetysleima = if (lahde == Tallennuslahde.SOLKI) "now()" else "NULL"
        val lahetysleima =
            if (lahde == Tallennuslahde.SOLKI) {
                """
                CASE
                    WHEN yki_arvioija.solkiin_lahetetty IS NULL
                        OR yki_arvioija.solkiin_lahetetty < yki_arvioija.muokattu THEN NULL
                    ELSE now()
                END
                """.trimIndent()
            } else {
                "NULL"
            }

        // Passivointihetki syntyy kitussa. Solkin payload ei kanna sita, joten EXCLUDED-arvo
        // olisi aina tyhja ja pyyhkisi sen.
        val kitunOmatKentat =
            if (lahde == Tallennuslahde.KITU) {
                """
                passivoitu = EXCLUDED.passivoitu,
                puhelinnumero = EXCLUDED.puhelinnumero,
                """.trimIndent()
            } else {
                ""
            }
        val versioehto = odotettuMuokkaushetki?.let { "WHERE yki_arvioija.muokattu = ?" }.orEmpty()

        val parametrit =
            buildList<Any?> {
                add(arvioija.arvioijaOid.toString())
                add(arvioija.henkilotunnus)
                add(arvioija.sukunimi)
                add(arvioija.etunimet)
                add(arvioija.sahkopostiosoite)
                add(arvioija.katuosoite)
                add(arvioija.postinumero)
                add(arvioija.postitoimipaikka)
                add(arvioija.puhelinnumero)
                add(arvioija.passivoitu)
                add(tekija?.toString())
                add(tekija?.toString())
                odotettuMuokkaushetki?.let { add(it) }
            }

        return jdbcTemplate
            .query(
                """
                INSERT INTO yki_arvioija (
                    arvioija_oid,
                    henkilotunnus,
                    sukunimi,
                    etunimet,
                    sahkopostiosoite,
                    katuosoite,
                    postinumero,
                    postitoimipaikka,
                    puhelinnumero,
                    passivoitu,
                    luotu,
                    luoja_oid,
                    muokattu,
                    muokkaaja_oid,
                    solkiin_lahetetty,
                    solki_lahetysvirhe,
                    solki_lahetysyritykset
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now(), ?, now(), ?, $uudenRivinLahetysleima, NULL, 0)
                ON CONFLICT (arvioija_oid) DO UPDATE
                SET
                    -- henkilotunnus paivitetaan EXCLUDED-arvosta, jotta validoinnin
                    -- pakottama null paatyy myos tietokantaan eika jaa vanhaa arvoa
                    -- lojumaan paivityksissa.
                    henkilotunnus = EXCLUDED.henkilotunnus,
                    sukunimi = EXCLUDED.sukunimi,
                    etunimet = EXCLUDED.etunimet,
                    sahkopostiosoite = EXCLUDED.sahkopostiosoite,
                    katuosoite = EXCLUDED.katuosoite,
                    postinumero = EXCLUDED.postinumero,
                    postitoimipaikka = EXCLUDED.postitoimipaikka,
                    $kitunOmatKentat
                    -- luotu ja luoja_oid sailyvat ennallaan paivityksessa
                    muokattu = now(),
                    muokkaaja_oid = EXCLUDED.muokkaaja_oid,
                    -- kitun oma muutos on lahetettava Solkiin, Solkin push ei
                    solkiin_lahetetty = $lahetysleima,
                    solki_lahetysvirhe = NULL,
                    solki_lahetysyritykset = 0,
                    anonymisoitu = NULL
                $versioehto
                RETURNING *
                """.trimIndent(),
                YkiArvioijaEntity.fromRow,
                *parametrit.toTypedArray(),
            ).firstOrNull()
    }

    @WithSpan
    override fun findByArvioijaOid(arvioijaOid: Oid): YkiArvioijaEntity? =
        jdbcTemplate
            .query(
                "SELECT * FROM yki_arvioija WHERE arvioija_oid = ? AND anonymisoitu IS NULL",
                YkiArvioijaEntity.fromRow,
                arvioijaOid.toString(),
            ).firstOrNull()

    @WithSpan
    override fun findArvioijaIdByOid(arvioijaOid: Oid): Int? =
        jdbcTemplate
            .query(
                "SELECT id FROM yki_arvioija WHERE arvioija_oid = ?",
                { rs, _ -> rs.getInt("id") },
                arvioijaOid.toString(),
            ).firstOrNull()

    @WithSpan
    override fun findArvioijaById(id: Int): YkiArvioijaEntity? =
        jdbcTemplate
            .query(
                "SELECT * FROM yki_arvioija WHERE id = ? AND anonymisoitu IS NULL",
                YkiArvioijaEntity.fromRow,
                id,
            ).firstOrNull()

    @WithSpan
    override fun findKausihistoria(arvioijaId: Int): List<YkiArvioijaKausiEntity> =
        jdbcTemplate.query(
            "SELECT * FROM yki_arvioija_kausi WHERE arvioija_id = ? ORDER BY kirjattu DESC, id DESC",
            YkiArvioijaKausiEntity.fromRow,
            arvioijaId,
        )

    @WithSpan
    override fun findForListView(
        params: YkiArvioijaParams,
        tanaan: LocalDate,
    ): List<YkiArvioijaListRow> {
        val order = params.toOrder()
        return namedJdbcTemplate.query(
            """
            SELECT * FROM ($LIST_VIEW_SELECT) arvioijarivi
            ${params.whereSql().orEmpty()}
            ORDER BY ${order.orderSql()}, kieli, arvioija_id
            ${order.pageSql().orEmpty()}
            """.trimIndent(),
            params.params() + ("tanaan" to tanaan),
            YkiArvioijaListRow.fromRow,
        )
    }

    @WithSpan
    override fun countForListView(
        params: YkiArvioijaParams,
        tanaan: LocalDate,
    ): Int =
        namedJdbcTemplate.queryForObject(
            """
            SELECT count(*) FROM ($LIST_VIEW_SELECT) arvioijarivi
            ${params.whereSql().orEmpty()}
            """.trimIndent(),
            params.params() + ("tanaan" to tanaan),
            Int::class.java,
        ) ?: 0

    /**
     * Era on rajattu, koska lahetys tehdaan peraikkain HTTP-kutsuina saman ajon sisalla ja
     * kaudet haetaan riveittain: kytkimen avaaminen ei saa tuottaa yhta ajoa, joka
     * lahettaa koko kertyneen jonon ja ylittaa tehtavan aikarajan. Jono valuu useassa ajossa.
     */
    @WithSpan
    override fun findLahetettavat(
        maxYritykset: Int?,
        limit: Int,
    ): List<YkiArvioijaEntity> =
        namedJdbcTemplate.query(
            """
            SELECT * FROM yki_arvioija
            WHERE (solkiin_lahetetty IS NULL OR solkiin_lahetetty < muokattu)
              AND anonymisoitu IS NULL
            ${maxYritykset?.let { "AND solki_lahetysyritykset < :maxYritykset" }.orEmpty()}
            ORDER BY muokattu
            LIMIT :limit
            """.trimIndent(),
            maxYritykset?.let { mapOf("maxYritykset" to it) }.orEmpty() + mapOf("limit" to limit),
            YkiArvioijaEntity.fromRow,
        )

    /** Sama rivitarkkuus kuin listanakymassa (arvioija x kieli), jotta laskuri ja lista tasmaavat. */
    @WithSpan
    override fun countSolkiLahetysvirheet(): Long =
        jdbcTemplate.queryForObject(
            """
            SELECT count(DISTINCT (kausi.arvioija_id, oikeus.kieli))
            FROM yki_arvioija
            JOIN yki_arvioija_arviointikausi kausi ON kausi.arvioija_id = yki_arvioija.id
            JOIN yki_arvioija_arviointikausi_oikeus oikeus ON oikeus.kausi_id = kausi.id
            WHERE solki_lahetysvirhe IS NOT NULL
              AND anonymisoitu IS NULL
            """.trimIndent(),
            Long::class.java,
        ) ?: 0

    @WithSpan
    override fun merkitseLahetetyksi(
        id: Int,
        lahetettyVersio: OffsetDateTime?,
        solkiTunnus: String?,
    ) {
        jdbcTemplate.update(
            """
            UPDATE yki_arvioija
            SET solkiin_lahetetty = now(),
                solki_tunnus = COALESCE(?, solki_tunnus),
                solki_lahetysvirhe = NULL,
                solki_lahetysyritykset = 0,
                solki_viimeisin_lahetysyritys = now()
            WHERE id = ?
              AND muokattu IS NOT DISTINCT FROM ?
            """.trimIndent(),
            solkiTunnus,
            id,
            lahetettyVersio,
        )
    }

    /**
     * Yrityslaskuri kasvaa vain virheesta: se rajaa nopeat uusinnat, eika ole kaikkien
     * lahetysten kokonaismaara.
     */
    @WithSpan
    override fun merkitseLahetysvirhe(
        id: Int,
        virhe: String,
    ) {
        jdbcTemplate.update(
            """
            UPDATE yki_arvioija
            SET solki_lahetysvirhe = ?,
                solki_lahetysyritykset = solki_lahetysyritykset + 1,
                solki_viimeisin_lahetysyritys = now()
            WHERE id = ?
            """.trimIndent(),
            virhe,
            id,
        )
    }

    @WithSpan
    @Transactional
    override fun anonymisoiSailytysajanYlittaneet(
        tanaan: LocalDate,
        raja: Instant,
    ): List<Oid> {
        val kohteet =
            namedJdbcTemplate.query(
                """
                SELECT id, arvioija_oid
                FROM yki_arvioija
                -- Ehto 1: jo anonymisoitua merkintaa ei kasitella uudelleen.
                WHERE anonymisoitu IS NULL
                  -- Ehto 2: merkinnalla on ainakin yksi kausi; ilman kausia sailytysaika ei ala.
                  AND EXISTS (
                          SELECT 1 FROM yki_arvioija_arviointikausi kausi
                          WHERE kausi.arvioija_id = yki_arvioija.id
                      )
                  -- Ehto 3: yksikaan kausi ei ole avoin, voimassa tanaan tai tuleva.
                  AND NOT EXISTS (
                          SELECT 1 FROM yki_arvioija_arviointikausi kausi
                          WHERE kausi.arvioija_id = yki_arvioija.id
                            AND (kausi.paattymispaiva IS NULL OR kausi.paattymispaiva >= :tanaan)
                      )
                  -- Ehto 4: viimeisen kauden paattymisesta on kulunut sailytysaika. Paattymispaiva
                  -- on inklusiivinen, joten kausi paattyy seuraavana keskiyona Suomen aikaa.
                  AND (
                          SELECT (max(kausi.paattymispaiva) + 1)::timestamp AT TIME ZONE 'Europe/Helsinki'
                          FROM yki_arvioija_arviointikausi kausi
                          WHERE kausi.arvioija_id = yki_arvioija.id
                      ) <= :raja
                ORDER BY id
                FOR UPDATE
                """.trimIndent(),
                mapOf("tanaan" to tanaan, "raja" to raja.atOffset(ZoneOffset.UTC)),
            ) { rs, _ -> rs.getInt("id") to rs.getOid("arvioija_oid") }
        if (kohteet.isEmpty()) return emptyList()

        val ids = mapOf("ids" to kohteet.map { it.first })
        namedJdbcTemplate.update(
            """
            INSERT INTO yki_arvioija_poisto (arvioija_oid)
            SELECT arvioija_oid FROM yki_arvioija WHERE id IN (:ids)
            ON CONFLICT ON CONSTRAINT yki_arvioija_poisto_unique_arvioija_oid DO UPDATE
                SET poistettu = now(),
                    solki_lahetysvirhe = NULL,
                    solki_lahetysyritykset = 0,
                    solki_viimeisin_lahetysyritys = NULL
            """.trimIndent(),
            ids,
        )
        namedJdbcTemplate.update(
            """
            UPDATE yki_arvioija
            SET anonymisoitu = now(),
                henkilotunnus = NULL,
                sukunimi = NULL,
                etunimet = NULL,
                sahkopostiosoite = NULL,
                katuosoite = NULL,
                postinumero = NULL,
                postitoimipaikka = NULL,
                puhelinnumero = NULL,
                solki_tunnus = NULL,
                solki_lahetysvirhe = NULL
            WHERE id IN (:ids)
            """.trimIndent(),
            ids,
        )
        namedJdbcTemplate.update(
            "UPDATE yki_arvioija_arviointikausi SET asha_numero = NULL WHERE arvioija_id IN (:ids)",
            ids,
        )
        namedJdbcTemplate.update(
            "UPDATE yki_arvioija_kausi SET asha_numero = NULL WHERE arvioija_id IN (:ids)",
            ids,
        )
        return kohteet.map { it.second }
    }

    @WithSpan
    override fun findAnonymisoimattomat(): List<YkiArvioijaEntity> =
        jdbcTemplate.query(
            "SELECT * FROM yki_arvioija WHERE anonymisoitu IS NULL ORDER BY id",
            YkiArvioijaEntity.fromRow,
        )

    @WithSpan
    override fun countAnonymisoimattomat(): Long =
        jdbcTemplate.queryForObject(
            "SELECT count(*) FROM yki_arvioija WHERE anonymisoitu IS NULL",
            Long::class.java,
        ) ?: 0

    /** Vanhentuneen kielen kausi ei tee arvioijasta aktiivista. */
    @WithSpan
    override fun findAktiivisetArvioijat(tanaan: LocalDate): List<AktiivinenArvioija> =
        namedJdbcTemplate.query(
            """
            SELECT id, arvioija_oid
            FROM yki_arvioija
            WHERE anonymisoitu IS NULL
              AND EXISTS (
                      SELECT 1
                      FROM yki_arvioija_arviointikausi kausi
                      JOIN yki_arvioija_arviointikausi_oikeus oikeus ON oikeus.kausi_id = kausi.id
                      WHERE kausi.arvioija_id = yki_arvioija.id
                        AND (kausi.paattymispaiva IS NULL OR kausi.paattymispaiva >= :tanaan)
                        AND oikeus.kieli::text NOT IN ($VANHENTUNEET_KIELET)
                  )
            ORDER BY id
            """.trimIndent(),
            mapOf("tanaan" to tanaan),
        ) { rs, _ -> AktiivinenArvioija(id = rs.getInt("id"), oid = rs.getOid("arvioija_oid")) }
}

/** Yhdessa ajossa lahetettavien rivien enimmaismaara. */
const val LAHETYSERAN_KOKO = 100

@Repository
interface YkiArvioijaRepository :
    CrudRepository<YkiArvioijaEntity, Int>,
    PagingAndSortingRepository<YkiArvioijaEntity, Int>,
    CustomYkiArvioijaRepository
