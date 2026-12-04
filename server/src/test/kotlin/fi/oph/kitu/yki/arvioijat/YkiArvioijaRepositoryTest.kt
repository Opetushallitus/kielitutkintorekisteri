package fi.oph.kitu.yki.arvioijat

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.dao.OptimisticLockingFailureException
import java.time.LocalDate
import java.time.OffsetDateTime
import kotlin.jvm.optionals.getOrNull
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull

@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiArvioijaRepositoryTest(
    @param:Autowired private val arvioijaRepository: YkiArvioijaRepository,
    @param:Autowired private val kausiRepository: YkiArvioijaKausiRepository,
) {
    private val oid = Oid.parse("1.2.246.562.24.20281155246").getOrThrow()
    private val tanaan = LocalDate.of(2026, 6, 1)

    @BeforeEach
    fun nukeDb() {
        arvioijaRepository.deleteAll()
    }

    private fun testiarvioija(vararg oikeudet: Testioikeus = arrayOf(voimassa())) =
        arvioija(
            oid = oid,
            henkilotunnus = "010180-9026",
            sukunimi = "Öhman-Testi",
            etunimet = "Ranja Testi",
            oikeudet = oikeudet.toList(),
        )

    private fun voimassa(kieli: Tutkintokieli = Tutkintokieli.SWE) =
        arviointioikeus(
            kieli = kieli,
            tasot = setOf(Tutkintotaso.YT),
            kaudenAlkupaiva = LocalDate.of(2025, 1, 1),
            kaudenPaattymispaiva = LocalDate.of(2029, 12, 31),
        )

    private fun paattynyt(kieli: Tutkintokieli = Tutkintokieli.SWE) =
        arviointioikeus(
            kieli = kieli,
            tasot = setOf(Tutkintotaso.YT),
            kaudenAlkupaiva = LocalDate.of(2015, 1, 1),
            kaudenPaattymispaiva = LocalDate.of(2019, 12, 31),
        )

    private fun uusiKausi(
        alkupaiva: LocalDate = LocalDate.of(2025, 1, 1),
        kieli: Tutkintokieli = Tutkintokieli.SWE,
        ashaNumero: String? = null,
    ) = UusiKausi(
        alkupaiva = alkupaiva,
        paattymispaiva = Arviointikausi.paattymispaiva(alkupaiva),
        oikeudet = listOf(Kausioikeus(kieli, setOf(Tutkintotaso.YT))),
        ashaNumero = ashaNumero,
    )

    @Test
    fun `Arvioija ja kausi tallentuvat yhdessa ja kausi kirjataan muutoslokiin`() {
        val id =
            arvioijaRepository.tallennaArvioijaJaKausi(
                testiarvioija().tiedot,
                uusiKausi(ashaNumero = "OPH-1-2025"),
                tanaan,
            )

        val kausi = kausiRepository.findKaudet(id).single()
        assertEquals(LocalDate.of(2025, 1, 1), kausi.alkupaiva)
        assertEquals("OPH-1-2025", kausi.ashaNumero)
        assertEquals(listOf(Tutkintokieli.SWE), kausi.oikeudet.map { it.kieli })

        val loki = arvioijaRepository.findKausihistoria(id).single()
        assertEquals(Kausitoimenpide.LISAYS, loki.toimenpide)
        assertEquals("OPH-1-2025", loki.ashaNumero)
        assertEquals(
            LocalDate.of(2025, 1, 1),
            arvioijaRepository.findById(id).getOrNull()?.arvioijanEnsimmainenRekisterointipaiva,
        )
    }

    @Test
    fun `Toinen kausi samalle arvioijalle on jatkorekisterointi`() {
        val id = arvioijaRepository.tallenna(testiarvioija(paattynyt()))

        arvioijaRepository.tallennaArvioijaJaKausi(testiarvioija().tiedot, uusiKausi(), tanaan)

        assertEquals(1, arvioijaRepository.findAll().count())
        assertEquals(2, kausiRepository.findKaudet(id).size)
        val oikeus = kausiRepository.findAjankohtaisetOikeudet(id, tanaan).single()
        assertEquals(LocalDate.of(2025, 1, 1), oikeus.kaudenAlkupaiva)
        assertEquals(true, oikeus.jatkorekisterointi)
        assertEquals(LocalDate.of(2015, 1, 1), oikeus.ensimmainenRekisterointipaiva)
    }

    @Test
    fun `Vanhentunut muokkaushetki estaa tallennuksen eika kautta synny`() {
        val id = arvioijaRepository.tallenna(testiarvioija(paattynyt()))

        assertFailsWith<OptimisticLockingFailureException> {
            arvioijaRepository.tallennaArvioijaJaKausi(
                testiarvioija().tiedot.copy(sahkopostiosoite = "uusi@testi.fi"),
                uusiKausi(),
                tanaan,
                odotettuMuokkaushetki = OffsetDateTime.parse("2020-01-01T00:00:00Z"),
            )
        }

        assertEquals("testi@testi.fi", arvioijaRepository.findByArvioijaOid(oid)?.sahkopostiosoite)
        assertEquals(1, kausiRepository.findKaudet(id).size, "estetyn tallennuksen ei saa muuttaa mitaan")
    }

    @Test
    fun `Ajantasainen muokkaushetki sallii tallennuksen`() {
        arvioijaRepository.tallenna(testiarvioija())
        val nykyinen = arvioijaRepository.findByArvioijaOid(oid)?.muokattu

        arvioijaRepository.tallenna(
            testiarvioija().tiedot.copy(sahkopostiosoite = "uusi@testi.fi"),
            odotettuMuokkaushetki = nykyinen,
        )

        assertEquals("uusi@testi.fi", arvioijaRepository.findByArvioijaOid(oid)?.sahkopostiosoite)
    }

    @Test
    fun `Yhteystietojen tallennus ei muuta kausia eika kasvata muutoslokia`() {
        val id = arvioijaRepository.tallenna(testiarvioija())
        val ennen = kausiRepository.findKaudet(id)

        arvioijaRepository.tallenna(testiarvioija().tiedot.copy(sahkopostiosoite = "uusi@testi.fi"))

        assertEquals(ennen, kausiRepository.findKaudet(id))
        assertEquals(1, arvioijaRepository.findKausihistoria(id).size)
    }

    @Test
    fun `Solkin push ei jata rivia lahetysjonoon`() {
        arvioijaRepository.tallenna(testiarvioija(), lahde = Tallennuslahde.SOLKI)
        // Toinen push samaan riviin kayttaa ON CONFLICT -haaraa.
        arvioijaRepository.tallenna(testiarvioija(), lahde = Tallennuslahde.SOLKI)

        val tallennettu = arvioijaRepository.findByArvioijaOid(oid)
        val lahetetty = tallennettu?.solkiinLahetetty
        assertNotNull(lahetetty, "Solkista tullut rivi on leimattava lahetetyksi")
        assertFalse(
            lahetetty.isBefore(tallennettu.muokattu),
            "leiman on oltava vahintaan muokkaushetki, muuten rivi jaa lahetysjonoon",
        )
    }

    @Test
    fun `Kitun oma tallennus jaa lahetysjonoon`() {
        arvioijaRepository.tallenna(testiarvioija())

        assertNull(
            arvioijaRepository.findByArvioijaOid(oid)?.solkiinLahetetty,
            "kitussa tehty muutos on lahetettava Solkiin",
        )
    }

    @Test
    fun `Solkin push ei siivoa kitun lahettamatonta muutosta jonosta`() {
        // Kitun oma tallennus jattaa rivin lahetysjonoon (solkiin_lahetetty = NULL).
        arvioijaRepository.tallenna(testiarvioija())

        arvioijaRepository.tallenna(testiarvioija(), lahde = Tallennuslahde.SOLKI)

        assertNull(
            arvioijaRepository.findByArvioijaOid(oid)?.solkiinLahetetty,
            "jonossa ollut muutos on yha lahettamatta",
        )
    }

    @Test
    fun `Solkin push ei pyyhi kitussa syotettyja kenttia`() {
        val merkinta = testiarvioija(paattynyt())
        arvioijaRepository.tallenna(
            merkinta.copy(
                tiedot =
                    merkinta.tiedot.copy(
                        passivoitu = OffsetDateTime.parse("2026-02-01T00:00:00Z"),
                        puhelinnumero = "040 123 4567",
                    ),
            ),
        )

        // Solkin payload ei kanna naita kenttia lainkaan.
        arvioijaRepository.tallenna(testiarvioija(paattynyt()), lahde = Tallennuslahde.SOLKI)

        val tallennettu = arvioijaRepository.findByArvioijaOid(oid)
        assertNotNull(tallennettu?.passivoitu, "passivointihetki on sailytysajan laskennan alkupiste")
        assertEquals("040 123 4567", tallennettu?.puhelinnumero)
    }

    @Test
    fun `Päivitys nollaa aiemmin tallennetun henkilötunnuksen, jos tulevassa datassa hetua ei ole`() {
        val firstId = arvioijaRepository.tallenna(testiarvioija())
        assertEquals("010180-9026", arvioijaRepository.findById(firstId).getOrNull()?.henkilotunnus)

        // Päivitys ilman hetua (vastaa lainmuutoksen jälkeen validoinnin läpäissyttä syötettä):
        // tallennetun rivin henkilotunnus pitää nollautua, eikä se saa jäädä lojumaan.
        arvioijaRepository.tallenna(testiarvioija().tiedot.copy(henkilotunnus = null))

        assertNull(arvioijaRepository.findById(firstId).getOrNull()?.henkilotunnus)
    }

    @Test
    fun `Tallennus merkitsee rivin lähetettäväksi Solkiin`() {
        val id = arvioijaRepository.tallenna(testiarvioija())
        val saved = arvioijaRepository.findById(id).getOrNull()

        assertNotNull(saved)
        assertNull(saved.solkiinLahetetty, "uusi merkinta on lahetettava Solkiin")
        assertNull(saved.solkiLahetysvirhe)
        assertEquals(0, saved.solkiLahetysyritykset)
        assertNotNull(saved.luotu)
        assertNotNull(saved.muokattu)
    }

    @Test
    fun `Luotu-leima säilyy päivityksessä`() {
        val tekija = Oid.parse("1.2.246.562.24.59267607404").getOrThrow()
        val id = arvioijaRepository.tallenna(testiarvioija(), tekija = tekija)
        val luotu = arvioijaRepository.findById(id).getOrNull()?.luotu
        assertNotNull(luotu)

        arvioijaRepository.tallenna(testiarvioija().tiedot, tekija = tekija)

        val saved = arvioijaRepository.findById(id).getOrNull()
        assertNotNull(saved)
        assertEquals(luotu, saved.luotu, "luotu-leima ei saa muuttua paivityksessa")
        assertEquals(tekija, saved.muokkaajaOid)
    }

    @Test
    fun `Arvioijan passivointi paattaa voimassa olevat ja tulevat kaudet ja kirjaa ne muutoslokiin`() {
        val tuleva =
            arviointioikeus(
                kieli = Tutkintokieli.ENG,
                kaudenAlkupaiva = LocalDate.of(2027, 1, 1),
                kaudenPaattymispaiva = LocalDate.of(2031, 12, 31),
            )
        val id = arvioijaRepository.tallenna(testiarvioija(paattynyt(Tutkintokieli.FIN), voimassa(), tuleva))
        val hetki = OffsetDateTime.parse("2026-06-01T09:00:00Z")

        arvioijaRepository.passivoiArvioija(id, hetki, tanaan, tekija = null)

        val kaudet = kausiRepository.findKaudet(id).associateBy { it.alkupaiva }
        assertEquals(LocalDate.of(2019, 12, 31), kaudet.getValue(LocalDate.of(2015, 1, 1)).paattymispaiva)
        assertEquals(tanaan, kaudet.getValue(LocalDate.of(2025, 1, 1)).paattymispaiva)
        assertEquals(tanaan, kaudet.getValue(LocalDate.of(2027, 1, 1)).paattymispaiva)
        assertEquals(
            2,
            arvioijaRepository.findKausihistoria(id).count { it.toimenpide == Kausitoimenpide.PASSIVOINTI },
        )

        val arvioija = arvioijaRepository.findArvioijaById(id)
        assertEquals(hetki.toInstant(), arvioija?.passivoitu?.toInstant())
        assertNull(arvioija?.solkiinLahetetty, "passivointi on lahetettava Solkiin")
    }

    @Test
    fun `Aiempi passivointihetki ei siirry uudessa passivoinnissa`() {
        val id = arvioijaRepository.tallenna(testiarvioija(paattynyt()))
        val ensimmainen = OffsetDateTime.parse("2026-02-01T00:00:00Z")
        arvioijaRepository.passivoiArvioija(id, ensimmainen, tanaan, tekija = null)

        arvioijaRepository.passivoiArvioija(id, OffsetDateTime.parse("2026-06-01T09:00:00Z"), tanaan, tekija = null)

        assertEquals(ensimmainen.toInstant(), arvioijaRepository.findArvioijaById(id)?.passivoitu?.toInstant())
        assertEquals(LocalDate.of(2019, 12, 31), kausiRepository.findKaudet(id).single().paattymispaiva)
    }
}
