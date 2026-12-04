package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import java.time.LocalDate
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** Kielen ajankohtaisen kauden valinta, ks. [Arviointioikeusnakyma]. */
@SpringBootTest
@Import(DBContainerConfiguration::class)
class ArviointioikeusnakymaTest(
    @param:Autowired private val repository: YkiArvioijaRepository,
    @param:Autowired private val kausiRepository: YkiArvioijaKausiRepository,
    @param:Autowired private val jdbc: JdbcTemplate,
) {
    private val tanaan = LocalDate.of(2026, 6, 1)
    private var arvioijaId = 0

    @BeforeEach
    fun seed() {
        repository.deleteAll()
        arvioijaId = repository.tallenna(arvioija(oikeudet = emptyList<Testioikeus>()))
    }

    @Test
    fun `voimassa oleva kausi voittaa paattyneen`() {
        kausi(LocalDate.of(2020, 1, 1), LocalDate.of(2025, 1, 1), Tutkintokieli.FIN)
        val voimassa = kausi(LocalDate.of(2025, 1, 2), LocalDate.of(2030, 1, 1), Tutkintokieli.FIN)

        val oikeus = oikeudet().single()

        assertEquals(voimassa, oikeus.kausiId)
        assertEquals(Rekisterointitila.AKTIIVINEN, oikeus.tila)
    }

    @Test
    fun `tuleva kausi voittaa paattyneen`() {
        kausi(LocalDate.of(2015, 1, 1), LocalDate.of(2020, 1, 1), Tutkintokieli.FIN)
        val tuleva = kausi(LocalDate.of(2027, 1, 1), LocalDate.of(2032, 1, 1), Tutkintokieli.FIN)

        val oikeus = oikeudet().single()

        assertEquals(tuleva, oikeus.kausiId, "Merkinta jolla on tuleva kausi ei ole passivoitu vaan alkaa myohemmin")
        assertEquals(Rekisterointitila.TULEVAISUUDESSA, oikeus.tila)
    }

    @Test
    fun `voimassa oleva kausi voittaa etukateen kirjatun jatkokauden`() {
        val voimassa = kausi(LocalDate.of(2025, 1, 1), LocalDate.of(2029, 12, 31), Tutkintokieli.FIN)
        kausi(LocalDate.of(2030, 1, 1), LocalDate.of(2034, 12, 31), Tutkintokieli.FIN)

        assertEquals(
            voimassa,
            oikeudet().single().kausiId,
            "Etukateen kirjattu jatkokausi ei saa nayttaa arvioijaa passiivisena kesken kauden",
        )
    }

    @Test
    fun `tulevista valitaan aikaisimmin alkava`() {
        kausi(LocalDate.of(2032, 1, 1), LocalDate.of(2036, 12, 31), Tutkintokieli.FIN)
        val ensin = kausi(LocalDate.of(2027, 1, 1), LocalDate.of(2031, 12, 31), Tutkintokieli.FIN)

        assertEquals(ensin, oikeudet().single().kausiId)
    }

    @Test
    fun `paattyneista valitaan viimeisin`() {
        kausi(LocalDate.of(2010, 1, 1), LocalDate.of(2015, 1, 1), Tutkintokieli.FIN)
        val uudempi = kausi(LocalDate.of(2015, 1, 2), LocalDate.of(2020, 1, 1), Tutkintokieli.FIN)

        val oikeus = oikeudet().single()

        assertEquals(uudempi, oikeus.kausiId)
        assertEquals(Rekisterointitila.PASSIVOITU, oikeus.tila)
    }

    @Test
    fun `paattymispaiva on inklusiivinen`() {
        val tanaanPaattyva = kausi(LocalDate.of(2021, 6, 2), tanaan, Tutkintokieli.FIN)
        kausi(tanaan.plusDays(1), tanaan.plusYears(5), Tutkintokieli.FIN)

        val oikeus = oikeudet().single()

        assertEquals(tanaanPaattyva, oikeus.kausiId)
        assertEquals(Rekisterointitila.AKTIIVINEN, oikeus.tila)
    }

    @Test
    fun `passivoinnissa katkaistua tulevaa kautta ei valita`() {
        val passivointipaiva = tanaan.minusDays(1)
        val katkaistu = kausi(LocalDate.of(2025, 1, 1), passivointipaiva, Tutkintokieli.FIN)
        kausi(LocalDate.of(2026, 12, 1), passivointipaiva.minusDays(1), Tutkintokieli.FIN)

        assertEquals(katkaistu, oikeudet().single().kausiId)
    }

    @Test
    fun `ennen alkuaan paattyva kausi valitaan jos kielella ei ole muuta kautta`() {
        val ainoa = kausi(LocalDate.of(2026, 12, 1), tanaan.minusDays(1), Tutkintokieli.FIN)

        val oikeus = oikeudet().single()

        assertEquals(ainoa, oikeus.kausiId)
        assertEquals(Rekisterointitila.PASSIVOITU, oikeus.tila)
    }

    @Test
    fun `jatkokausi johdetaan ensimmaisesta rekisterointipaivasta`() {
        kausi(LocalDate.of(2020, 1, 1), LocalDate.of(2024, 12, 31), Tutkintokieli.FIN)
        kausi(LocalDate.of(2025, 1, 1), LocalDate.of(2029, 12, 31), Tutkintokieli.FIN)

        val oikeus = oikeudet().single()

        assertTrue(oikeus.jatkorekisterointi, "Toinen kausi on jatkorekisterointi")
        assertEquals(LocalDate.of(2020, 1, 1), oikeus.ensimmainenRekisterointipaiva)
    }

    @Test
    fun `ensimmainen kausi ei ole jatkorekisterointi`() {
        kausi(LocalDate.of(2025, 1, 1), LocalDate.of(2029, 12, 31), Tutkintokieli.FIN)

        assertFalse(oikeudet().single().jatkorekisterointi)
    }

    @Test
    fun `tuotu ensimmainen rekisterointipaiva sailyy vaikka se edeltaa kausia`() {
        jdbc.update(
            "UPDATE yki_arvioija SET arvioijan_ensimmainen_rekisterointipaiva = ? WHERE id = ?",
            LocalDate.of(2004, 5, 6),
            arvioijaId,
        )
        kausi(LocalDate.of(2025, 1, 1), LocalDate.of(2029, 12, 31), Tutkintokieli.FIN)

        val oikeus = oikeudet().single()

        assertEquals(LocalDate.of(2004, 5, 6), oikeus.ensimmainenRekisterointipaiva)
        assertTrue(oikeus.jatkorekisterointi)
    }

    @Test
    fun `eri kielilla voi olla samaan aikaan eri kausi`() {
        kausi(LocalDate.of(2025, 1, 1), LocalDate.of(2029, 12, 31), Tutkintokieli.FIN)
        kausi(LocalDate.of(2026, 3, 1), LocalDate.of(2031, 2, 28), Tutkintokieli.SWE)

        val oikeudet = oikeudet().associateBy { it.kieli }

        assertEquals(setOf(Tutkintokieli.FIN, Tutkintokieli.SWE), oikeudet.keys)
        assertEquals(LocalDate.of(2025, 1, 1), oikeudet.getValue(Tutkintokieli.FIN).kaudenAlkupaiva)
        assertEquals(LocalDate.of(2029, 12, 31), oikeudet.getValue(Tutkintokieli.FIN).kaudenPaattymispaiva)
        assertEquals(LocalDate.of(2026, 3, 1), oikeudet.getValue(Tutkintokieli.SWE).kaudenAlkupaiva)
        assertEquals(LocalDate.of(2031, 2, 28), oikeudet.getValue(Tutkintokieli.SWE).kaudenPaattymispaiva)
    }

    @Test
    fun `jatkokaudesta pois jaanyt kieli sailyy paattyneen kautensa paivilla`() {
        kausi(LocalDate.of(2020, 1, 1), LocalDate.of(2024, 12, 31), Tutkintokieli.FIN, Tutkintokieli.ENG)
        kausi(LocalDate.of(2025, 1, 1), LocalDate.of(2029, 12, 31), Tutkintokieli.FIN)

        val oikeudet = oikeudet().associateBy { it.kieli }

        assertEquals(LocalDate.of(2025, 1, 1), oikeudet.getValue(Tutkintokieli.FIN).kaudenAlkupaiva)
        assertEquals(LocalDate.of(2020, 1, 1), oikeudet.getValue(Tutkintokieli.ENG).kaudenAlkupaiva)
        assertEquals(Rekisterointitila.PASSIVOITU, oikeudet.getValue(Tutkintokieli.ENG).tila)
    }

    @Test
    fun `hallintopaatoksen viite tulee valitulta kaudelta`() {
        kausi(LocalDate.of(2020, 1, 1), LocalDate.of(2024, 12, 31), Tutkintokieli.FIN, asha = "OPH-1-2020")
        kausi(LocalDate.of(2025, 1, 1), LocalDate.of(2029, 12, 31), Tutkintokieli.FIN, asha = "OPH-2-2025")

        assertEquals("OPH-2-2025", oikeudet().single().ashaNumero)
    }

    private fun oikeudet() = kausiRepository.findAjankohtaisetOikeudet(arvioijaId, tanaan)

    private fun kausi(
        alku: LocalDate,
        loppu: LocalDate?,
        vararg kielet: Tutkintokieli,
        asha: String? = null,
    ): Int =
        kausiRepository.lisaaKausi(
            arvioijaId = arvioijaId,
            alkupaiva = alku,
            paattymispaiva = loppu,
            oikeudet = kielet.map { Kausioikeus(it, setOf(Tutkintotaso.PT)) },
            ashaNumero = asha,
            tekija = null,
        )
}
