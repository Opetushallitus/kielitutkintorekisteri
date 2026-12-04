package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import java.time.LocalDate
import java.time.OffsetDateTime
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/** Solkin lahettaman arvioijan arviointioikeudet tallentuvat kausiksi, ks. `asetaKielenKausi`. */
@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiArvioijaSolkinLahetysTest(
    @param:Autowired private val repository: YkiArvioijaRepository,
    @param:Autowired private val kausiRepository: YkiArvioijaKausiRepository,
) {
    private val tanaan = LocalDate.of(2026, 6, 1)
    private val alku = LocalDate.of(2025, 1, 1)
    private val loppu = LocalDate.of(2029, 12, 31)

    @BeforeEach
    fun nukeDb() {
        repository.deleteAll()
    }

    @Test
    fun `samoilla paivilla lahetetyt kielet muodostavat yhden kauden`() {
        val id = laheta(oikeus(Tutkintokieli.FIN), oikeus(Tutkintokieli.SWE))

        val kausi = kausiRepository.findKaudet(id).single()
        assertEquals(alku, kausi.alkupaiva)
        assertEquals(loppu, kausi.paattymispaiva)
        assertEquals(listOf(Tutkintokieli.FIN, Tutkintokieli.SWE), kausi.oikeudet.map { it.kieli })
        assertNull(kausi.passivoitu)
    }

    @Test
    fun `eri paivilla lahetetyt kielet saavat omat kautensa`() {
        val id = laheta(oikeus(Tutkintokieli.FIN), oikeus(Tutkintokieli.SWE, alku = LocalDate.of(2026, 3, 1)))

        assertEquals(
            mapOf(Tutkintokieli.FIN to alku, Tutkintokieli.SWE to LocalDate.of(2026, 3, 1)),
            oikeudet(id).associate { it.kieli to it.kaudenAlkupaiva },
        )
    }

    @Test
    fun `sama lahetys uudelleen ei muuta kausia eika kasvata muutoslokia`() {
        val id = laheta(oikeus(Tutkintokieli.FIN), oikeus(Tutkintokieli.SWE))
        val ennen = kausiRepository.findKaudet(id)
        assertEquals(2, repository.findKausihistoria(id).size)

        laheta(oikeus(Tutkintokieli.FIN), oikeus(Tutkintokieli.SWE))

        assertEquals(ennen, kausiRepository.findKaudet(id), "kauden ja arviointioikeuden tunnisteet sailyvat")
        assertEquals(2, repository.findKausihistoria(id).size)
    }

    @Test
    fun `tasomuutos paivittaa arviointioikeuden paikallaan ja kirjataan muutoslokiin`() {
        val id = laheta(oikeus(Tutkintokieli.FIN, tasot = setOf(Tutkintotaso.PT)))
        val ennen = kausiRepository.findKaudet(id).single()

        laheta(oikeus(Tutkintokieli.FIN, tasot = setOf(Tutkintotaso.PT, Tutkintotaso.KT)))

        val jalkeen = kausiRepository.findKaudet(id).single()
        assertEquals(ennen.id, jalkeen.id)
        assertEquals(ennen.oikeudet.single().id, jalkeen.oikeudet.single().id)
        assertEquals(setOf(Tutkintotaso.PT, Tutkintotaso.KT), jalkeen.oikeudet.single().tasot)
        val loki = repository.findKausihistoria(id)
        assertEquals(2, loki.size)
        assertEquals(setOf(Kausitoimenpide.TALLENNUS), loki.map { it.toimenpide }.toSet())
    }

    @Test
    fun `lahetyksesta puuttuvan kielen kausi jaa ennalleen`() {
        val id = laheta(oikeus(Tutkintokieli.FIN), oikeus(Tutkintokieli.SWE))

        laheta(oikeus(Tutkintokieli.SWE))

        assertEquals(listOf(Tutkintokieli.FIN, Tutkintokieli.SWE), oikeudet(id).map { it.kieli })
    }

    @Test
    fun `uusi kausi korvaa paallekkaisen kauden`() {
        val id = laheta(oikeus(Tutkintokieli.FIN))

        laheta(oikeus(Tutkintokieli.FIN, alku = LocalDate.of(2025, 6, 1), loppu = LocalDate.of(2030, 5, 31)))

        val kausi = kausiRepository.findKaudet(id).single()
        assertEquals(LocalDate.of(2025, 6, 1), kausi.alkupaiva)
        assertEquals(LocalDate.of(2030, 5, 31), kausi.paattymispaiva)
    }

    @Test
    fun `aiempi kausi jaa historiaksi kun uusi kausi alkaa sen jalkeen`() {
        val id = laheta(oikeus(Tutkintokieli.FIN, alku = LocalDate.of(2020, 1, 1), loppu = LocalDate.of(2024, 12, 31)))

        laheta(oikeus(Tutkintokieli.FIN))

        assertEquals(
            listOf(alku, LocalDate.of(2020, 1, 1)),
            kausiRepository.findKaudet(id).map { it.alkupaiva },
        )
        val oikeus = oikeudet(id).single()
        assertEquals(alku, oikeus.kaudenAlkupaiva)
        assertEquals(true, oikeus.jatkorekisterointi)
    }

    @Test
    fun `kieli siirtyy pois jaetulta kaudelta ja muut kielet jaavat`() {
        val id = laheta(oikeus(Tutkintokieli.FIN), oikeus(Tutkintokieli.SWE))

        laheta(oikeus(Tutkintokieli.FIN, loppu = LocalDate.of(2030, 12, 31)))

        val oikeudet = oikeudet(id).associateBy { it.kieli }
        assertEquals(LocalDate.of(2030, 12, 31), oikeudet.getValue(Tutkintokieli.FIN).kaudenPaattymispaiva)
        assertEquals(loppu, oikeudet.getValue(Tutkintokieli.SWE).kaudenPaattymispaiva)
        assertEquals(2, kausiRepository.findKaudet(id).size)
    }

    @Test
    fun `Solkin passivoima oikeus paattyy eiliseen`() {
        val id = laheta(oikeus(Tutkintokieli.FIN, tila = YkiArvioijaTila.PASSIVOITU))

        val kausi = kausiRepository.findKaudet(id).single()
        assertEquals(tanaan.minusDays(1), kausi.paattymispaiva)
        assertNotNull(kausi.passivoitu)
        assertEquals(Rekisterointitila.PASSIVOITU, oikeudet(id).single().tila)
    }

    @Test
    fun `sama passivointi myohempana paivana ei siirra paattymispaivaa`() {
        val id = laheta(oikeus(Tutkintokieli.FIN, tila = YkiArvioijaTila.PASSIVOITU))
        val ennen = kausiRepository.findKaudet(id)

        laheta(oikeus(Tutkintokieli.FIN, tila = YkiArvioijaTila.PASSIVOITU), paiva = tanaan.plusDays(30))

        assertEquals(ennen, kausiRepository.findKaudet(id))
        assertEquals(1, repository.findKausihistoria(id).size)
    }

    @Test
    fun `voimassa olevan kauden passivointi katkaisee sen`() {
        val id = laheta(oikeus(Tutkintokieli.FIN), oikeus(Tutkintokieli.SWE))

        laheta(oikeus(Tutkintokieli.FIN, tila = YkiArvioijaTila.PASSIVOITU), oikeus(Tutkintokieli.SWE))

        val oikeudet = oikeudet(id).associateBy { it.kieli }
        assertEquals(Rekisterointitila.PASSIVOITU, oikeudet.getValue(Tutkintokieli.FIN).tila)
        assertEquals(tanaan.minusDays(1), oikeudet.getValue(Tutkintokieli.FIN).kaudenPaattymispaiva)
        assertEquals(Rekisterointitila.AKTIIVINEN, oikeudet.getValue(Tutkintokieli.SWE).tila)
    }

    @Test
    fun `jo paattyneen kauden passivointi ei muuta paattymispaivaa`() {
        val paattynyt = oikeus(Tutkintokieli.FIN, alku = LocalDate.of(2015, 1, 1), loppu = LocalDate.of(2019, 12, 31))
        val id = laheta(paattynyt)

        laheta(paattynyt.copy(tila = YkiArvioijaTila.PASSIVOITU))

        assertEquals(LocalDate.of(2019, 12, 31), kausiRepository.findKaudet(id).single().paattymispaiva)
    }

    @Test
    fun `passivoidun oikeuden aktivointi palauttaa kauden ja nollaa passivointileiman`() {
        val id = laheta(oikeus(Tutkintokieli.FIN, tila = YkiArvioijaTila.PASSIVOITU))
        repository.passivoiArvioija(id, OffsetDateTime.parse("2026-05-01T00:00:00Z"), tanaan, tekija = null)

        laheta(oikeus(Tutkintokieli.FIN))

        val oikeus = oikeudet(id).single()
        assertEquals(Rekisterointitila.AKTIIVINEN, oikeus.tila)
        assertEquals(loppu, oikeus.kaudenPaattymispaiva)
        assertEquals(1, kausiRepository.findKaudet(id).size)
        assertNull(repository.findArvioijaById(id)?.passivoitu, "voimassa oleva kausi kumoaa passivoinnin")
    }

    @Test
    fun `puuttuva alkupaiva korvataan ensimmaisella rekisterointipaivalla`() {
        val id =
            laheta(
                oikeus(Tutkintokieli.FIN, alku = null, loppu = null).copy(
                    ensimmainenRekisterointipaiva = LocalDate.of(2004, 5, 6),
                ),
            )

        val oikeus = oikeudet(id).single()
        assertEquals(LocalDate.of(2004, 5, 6), oikeus.kaudenAlkupaiva)
        assertNull(oikeus.kaudenPaattymispaiva)
        assertEquals(Rekisterointitila.AKTIIVINEN, oikeus.tila)
    }

    @Test
    fun `ensimmainen rekisterointipaiva tallentuu arvioijalle`() {
        val id = laheta(oikeus(Tutkintokieli.FIN).copy(ensimmainenRekisterointipaiva = LocalDate.of(2010, 3, 1)))

        val oikeus = oikeudet(id).single()
        assertEquals(LocalDate.of(2010, 3, 1), oikeus.ensimmainenRekisterointipaiva)
        assertEquals(true, oikeus.jatkorekisterointi)
    }

    @Test
    fun `vanhentunut kieli tallentuu kaudeksi`() {
        val id =
            laheta(oikeus(Tutkintokieli.SWE10, alku = LocalDate.of(2001, 1, 1), loppu = LocalDate.of(2005, 12, 31)))

        val oikeus = oikeudet(id).single()
        assertEquals(Tutkintokieli.SWE10, oikeus.kieli)
        assertEquals(Rekisterointitila.PASSIVOITU, oikeus.tila)
    }

    private fun oikeus(
        kieli: Tutkintokieli,
        alku: LocalDate? = this.alku,
        loppu: LocalDate? = this.loppu,
        tila: YkiArvioijaTila = YkiArvioijaTila.AKTIIVINEN,
        tasot: Set<Tutkintotaso> = setOf(Tutkintotaso.PT),
    ) = arviointioikeus(
        kieli = kieli,
        tasot = tasot,
        tila = tila,
        kaudenAlkupaiva = alku,
        kaudenPaattymispaiva = loppu,
        ensimmainenRekisterointipaiva = alku ?: LocalDate.of(2000, 1, 1),
    )

    private fun laheta(
        vararg oikeudet: Testioikeus,
        paiva: LocalDate = tanaan,
    ): Int = repository.tallenna(arvioija(oikeudet = oikeudet.toList()), lahde = Tallennuslahde.SOLKI, tanaan = paiva)

    private fun oikeudet(id: Int) = kausiRepository.findAjankohtaisetOikeudet(id, tanaan)
}
