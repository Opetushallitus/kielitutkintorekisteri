package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.core.io.ClassPathResource
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.datasource.init.ScriptUtils
import java.time.LocalDate
import javax.sql.DataSource
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/**
 * V146 vie yki_arviointioikeus-taulun tiedot kausitauluihin. Flyway on jo ajanut migraation
 * tyhjaan kantaan, joten testi syottaa sille tuotannon rivimuodot ja ajaa tiedoston uudelleen
 * lause kerrallaan omina transaktioinaan, kuten `psql -f` ajaa sen.
 */
@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiArvioijaOikeusmigraatioTest(
    @param:Autowired private val repository: YkiArvioijaRepository,
    @param:Autowired private val kausiRepository: YkiArvioijaKausiRepository,
    @param:Autowired private val jdbc: JdbcTemplate,
    @param:Autowired private val dataSource: DataSource,
) {
    private lateinit var tanaan: LocalDate

    @BeforeEach
    fun setup() {
        repository.deleteAll()
        tanaan = jdbc.queryForObject("SELECT (now() AT TIME ZONE 'Europe/Helsinki')::date", LocalDate::class.java)!!
    }

    private fun ajaMigraatio() {
        dataSource.connection.use { yhteys ->
            ScriptUtils.executeSqlScript(
                yhteys,
                ClassPathResource("db/migration/V146__yki_arvioija_kaudet_ainoaksi_lahteeksi.sql"),
            )
        }
    }

    @Test
    fun `vain Solkilta tullut arvioija saa kauden`() {
        val id = arvioija(1)
        rivi(id, Tutkintokieli.FIN, tanaan.minusYears(1), tanaan.plusYears(4), tila = "AKTIIVINEN")
        rivi(id, Tutkintokieli.SWE, tanaan.minusYears(1), tanaan.plusYears(4), tila = "AKTIIVINEN")

        ajaMigraatio()

        val kausi = kausiRepository.findKaudet(id).single()
        assertEquals(tanaan.minusYears(1), kausi.alkupaiva)
        assertEquals(tanaan.plusYears(4), kausi.paattymispaiva)
        assertEquals(listOf(Tutkintokieli.FIN, Tutkintokieli.SWE), kausi.oikeudet.map { it.kieli })
        assertNull(kausi.passivoitu)
        assertEquals(
            listOf(Rekisterointitila.AKTIIVINEN, Rekisterointitila.AKTIIVINEN),
            johdettu(id).map { it.tila },
        )
    }

    @Test
    fun `eri paivilla olevat kielet saavat omat kautensa`() {
        val id = arvioija(1)
        rivi(id, Tutkintokieli.FIN, tanaan.minusYears(1), tanaan.plusYears(4), tila = "AKTIIVINEN")
        rivi(id, Tutkintokieli.SWE, tanaan.minusYears(2), tanaan.plusYears(3), tila = "AKTIIVINEN")

        ajaMigraatio()

        assertEquals(2, kausiRepository.findKaudet(id).size)
        assertEquals(
            mapOf(Tutkintokieli.FIN to tanaan.minusYears(1), Tutkintokieli.SWE to tanaan.minusYears(2)),
            johdettu(id).associate { it.kieli to it.kaudenAlkupaiva },
        )
    }

    @Test
    fun `vanhentunut kieli siirtyy kaudeksi`() {
        val id = arvioija(1)
        rivi(id, Tutkintokieli.SWE10, LocalDate.of(2001, 1, 1), LocalDate.of(2005, 12, 31), tila = "AKTIIVINEN")

        ajaMigraatio()

        val oikeus = johdettu(id).single()
        assertEquals(Tutkintokieli.SWE10, oikeus.kieli)
        assertEquals(Rekisterointitila.PASSIVOITU, oikeus.tila)
    }

    @Test
    fun `puuttuva alkupaiva korvataan ensimmaisella rekisterointipaivalla`() {
        val id = arvioija(1)
        rivi(
            id,
            Tutkintokieli.FIN,
            alku = null,
            loppu = null,
            tila = "AKTIIVINEN",
            ensimmainen = LocalDate.of(2004, 5, 6),
        )

        ajaMigraatio()

        val oikeus = johdettu(id).single()
        assertEquals(LocalDate.of(2004, 5, 6), oikeus.kaudenAlkupaiva)
        assertNull(oikeus.kaudenPaattymispaiva)
        assertEquals(LocalDate.of(2004, 5, 6), oikeus.ensimmainenRekisterointipaiva)
        assertEquals(Rekisterointitila.AKTIIVINEN, oikeus.tila)
    }

    @Test
    fun `Solkin passivoima rivi paattyy eiliseen`() {
        val id = arvioija(1)
        rivi(id, Tutkintokieli.FIN, tanaan.minusYears(1), tanaan.plusYears(4), tila = "PASSIVOITU")

        ajaMigraatio()

        val kausi = kausiRepository.findKaudet(id).single()
        assertEquals(tanaan.minusDays(1), kausi.paattymispaiva)
        assertNotNull(kausi.passivoitu)
        assertEquals(Rekisterointitila.PASSIVOITU, johdettu(id).single().tila)
    }

    @Test
    fun `Solkin passivoima rivi korvaa kausitaulujen voimassa olevan kauden`() {
        val id = arvioija(1)
        kausi(id, tanaan.minusYears(1), tanaan.plusYears(4), Tutkintokieli.FIN, Tutkintokieli.SWE)
        rivi(id, Tutkintokieli.FIN, tanaan.minusYears(1), tanaan.plusYears(4), tila = "PASSIVOITU")
        rivi(id, Tutkintokieli.SWE, tanaan.minusYears(1), tanaan.plusYears(4), tila = "AKTIIVINEN")

        ajaMigraatio()

        val oikeudet = johdettu(id).associateBy { it.kieli }
        assertEquals(Rekisterointitila.PASSIVOITU, oikeudet.getValue(Tutkintokieli.FIN).tila)
        assertEquals(tanaan.minusDays(1), oikeudet.getValue(Tutkintokieli.FIN).kaudenPaattymispaiva)
        assertEquals(Rekisterointitila.AKTIIVINEN, oikeudet.getValue(Tutkintokieli.SWE).tila)
        assertEquals(tanaan.plusYears(4), oikeudet.getValue(Tutkintokieli.SWE).kaudenPaattymispaiva)
    }

    @Test
    fun `rivia vastaava kausi jaa koskematta`() {
        val id = arvioija(1)
        val kausiId = kausi(id, tanaan.minusYears(1), tanaan.plusYears(4), Tutkintokieli.FIN, asha = "OPH-1-2026")
        rivi(id, Tutkintokieli.FIN, tanaan.minusYears(1), tanaan.plusYears(4), tila = "AKTIIVINEN")
        val ennen = tilannekuva()

        ajaMigraatio()

        assertEquals(ennen, tilannekuva())
        assertEquals(kausiId, johdettu(id).single().kausiId)
    }

    @Test
    fun `Solkin rivi korvaa paallekkaisen kauden ja jattaa aiemman historian`() {
        val id = arvioija(1)
        val historia = kausi(id, LocalDate.of(2015, 1, 1), LocalDate.of(2019, 12, 31), Tutkintokieli.FIN)
        kausi(id, tanaan.minusYears(2), tanaan.plusYears(3), Tutkintokieli.FIN)
        rivi(id, Tutkintokieli.FIN, tanaan.minusYears(1), tanaan.plusYears(4), tila = "AKTIIVINEN")

        ajaMigraatio()

        val kaudet = kausiRepository.findKaudet(id)
        assertEquals(
            setOf(LocalDate.of(2015, 1, 1), tanaan.minusYears(1)),
            kaudet.map { it.alkupaiva }.toSet(),
            "paallekkainen kausi korvautuu ja aiempi jaa",
        )
        assertEquals(historia, kaudet.single { it.alkupaiva == LocalDate.of(2015, 1, 1) }.id)
        assertEquals(tanaan.plusYears(4), johdettu(id).single().kaudenPaattymispaiva)
    }

    @Test
    fun `ilman tallennettua tilaa oleva vanhentunut rivi ei muuta kausia`() {
        val id = arvioija(1)
        kausi(id, tanaan.minusYears(6), tanaan.minusYears(1), Tutkintokieli.FIN)
        kausi(id, tanaan.minusDays(10), tanaan.plusYears(5), Tutkintokieli.FIN)
        rivi(id, Tutkintokieli.FIN, tanaan.minusYears(6), tanaan.minusYears(1), tila = null)
        val ennen = tilannekuva()

        ajaMigraatio()

        assertEquals(ennen, tilannekuva())
        assertEquals(tanaan.minusDays(10), johdettu(id).single().kaudenAlkupaiva)
    }

    @Test
    fun `hallintopaatoksen viite siirtyy uudelle kaudelle`() {
        val id = arvioija(1)
        rivi(id, Tutkintokieli.FIN, tanaan.minusYears(1), tanaan.plusYears(4), tila = "AKTIIVINEN", asha = "OPH-7-2025")

        ajaMigraatio()

        assertEquals("OPH-7-2025", johdettu(id).single().ashaNumero)
    }

    @Test
    fun `ensimmainen rekisterointipaiva siirtyy arvioijalle eika rivi palaa lahetysjonoon`() {
        val id = arvioija(1)
        jdbc.update("UPDATE yki_arvioija SET solkiin_lahetetty = muokattu WHERE id = ?", id)
        rivi(
            id,
            Tutkintokieli.FIN,
            tanaan.minusYears(1),
            tanaan.plusYears(4),
            tila = "AKTIIVINEN",
            ensimmainen = LocalDate.of(2010, 3, 1),
        )

        ajaMigraatio()

        val oikeus = johdettu(id).single()
        assertEquals(LocalDate.of(2010, 3, 1), oikeus.ensimmainenRekisterointipaiva)
        assertEquals(true, oikeus.jatkorekisterointi)
        assertEquals(
            0,
            jdbc.queryForObject(
                "SELECT count(*) FROM yki_arvioija WHERE solkiin_lahetetty IS NULL OR solkiin_lahetetty < muokattu",
                Int::class.java,
            ),
        )
    }

    @Test
    fun `toinen ajo ei muuta mitaan`() {
        val solki = arvioija(1)
        rivi(solki, Tutkintokieli.FIN, tanaan.minusYears(1), tanaan.plusYears(4), tila = "PASSIVOITU")
        rivi(solki, Tutkintokieli.SWE10, LocalDate.of(2001, 1, 1), LocalDate.of(2005, 12, 31), tila = "AKTIIVINEN")
        val korvattava = arvioija(2)
        kausi(korvattava, tanaan.minusYears(2), tanaan.plusYears(3), Tutkintokieli.FIN, Tutkintokieli.ENG)
        rivi(korvattava, Tutkintokieli.FIN, tanaan.minusYears(1), tanaan.plusYears(4), tila = "AKTIIVINEN")
        rivi(korvattava, Tutkintokieli.ENG, null, null, tila = "PASSIVOITU", ensimmainen = LocalDate.of(2012, 1, 1))

        ajaMigraatio()
        val ensimmaisenJalkeen = tilannekuva()
        ajaMigraatio()

        assertEquals(ensimmaisenJalkeen, tilannekuva())
    }

    private fun arvioija(i: Int): Int =
        repository.tallenna(arvioija(oid = arvioijaOid(i), oikeudet = emptyList<Testioikeus>()))

    private fun kausi(
        arvioijaId: Int,
        alku: LocalDate,
        loppu: LocalDate?,
        vararg kielet: Tutkintokieli,
        asha: String? = null,
    ): Int =
        kausiRepository.lisaaKausi(
            arvioijaId = arvioijaId,
            alkupaiva = alku,
            paattymispaiva = loppu,
            oikeudet = kielet.map { Kausioikeus(it, setOf(Tutkintotaso.PT, Tutkintotaso.KT)) },
            ashaNumero = asha,
            tekija = null,
        )

    private fun rivi(
        arvioijaId: Int,
        kieli: Tutkintokieli,
        alku: LocalDate?,
        loppu: LocalDate?,
        tila: String?,
        ensimmainen: LocalDate = alku ?: LocalDate.of(2000, 1, 1),
        asha: String? = null,
    ) {
        jdbc.update(
            """
            INSERT INTO yki_arviointioikeus
                (arvioija_id, kieli, tasot, tila, kauden_alkupaiva, kauden_paattymispaiva,
                 jatkorekisterointi, ensimmainen_rekisterointipaiva, asha_numero)
            VALUES (?, ?::yki_tutkintokieli, ARRAY ['PT', 'KT'], ?::yki_arvioija_tila, ?, ?, false, ?, ?)
            """.trimIndent(),
            arvioijaId,
            kieli.toString(),
            tila,
            alku,
            loppu,
            ensimmainen,
            asha,
        )
    }

    private fun johdettu(arvioijaId: Int) = kausiRepository.findAjankohtaisetOikeudet(arvioijaId, tanaan)

    private fun tilannekuva(): List<Map<String, Any?>> =
        jdbc.queryForList(
            """
            SELECT kausi.id AS kausi_id, kausi.arvioija_id, kausi.alkupaiva, kausi.paattymispaiva,
                   kausi.asha_numero, kausi.passivoitu, kausi.muokattu,
                   oikeus.id AS oikeus_id, oikeus.kieli::text AS kieli, oikeus.tasot::text AS tasot
            FROM yki_arvioija_arviointikausi kausi
            LEFT JOIN yki_arvioija_arviointikausi_oikeus oikeus ON oikeus.kausi_id = kausi.id
            ORDER BY kausi.id, oikeus.id
            """.trimIndent(),
        )
}
