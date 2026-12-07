package fi.oph.kitu.kotoutumiskoulutus.suoritukset

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.jdbc.SortDirection
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.util.result.getOrThrow
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import java.time.Instant
import java.time.LocalDate
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

@SpringBootTest
@Import(DBContainerConfiguration::class)
class KielitestiSuorituskertaTest(
    @param:Autowired private val suoritusRepository: KielitestiSuoritusRepository,
    @param:Autowired private val customRepository: CustomKielitestiSuoritusRepository,
    @param:Autowired private val linkitysRepository: KotoOppijanumeroLinkitysRepository,
) {
    private val oppija = Oid.parse("1.2.246.562.24.20281155246").getOrThrow()
    private val toinenOppija = Oid.parse("1.2.246.562.24.59267607404").getOrThrow()
    private val oppilaitos = Oid.parse("1.2.246.562.10.14893989377").getOrThrow()
    private val toinenOppilaitos = Oid.parse("1.2.246.562.10.42456023292").getOrThrow()

    private val tammikuu = Instant.parse("2025-01-15T10:00:00Z")
    private val maaliskuu = Instant.parse("2025-03-15T10:00:00Z")
    private val toukokuu = Instant.parse("2025-05-15T10:00:00Z")

    @BeforeEach
    @AfterEach
    fun tyhjenna() {
        suoritusRepository.deleteAll()
        linkitysRepository.korvaa(emptyMap())
    }

    @Test
    fun `ainoa suoritus on ensisuoritus`() {
        val id = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))

        val kerta = suorituskerrat().getValue(id)
        assertEquals(1, kerta.jarjestysnumero)
        assertFalse(kerta.onUusinta)
        assertNull(kerta.uusinnanNumero)
    }

    @Test
    fun `eri kurssien suoritukset numeroidaan suorituspaivan mukaan`() {
        val kolmas = tallenna(valmis(kurssiId = 1, suoritusaika = toukokuu))
        val ensimmainen = tallenna(valmis(kurssiId = 3, suoritusaika = tammikuu))
        val toinen = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))

        val kerrat = suorituskerrat()
        assertEquals(1, kerrat.getValue(ensimmainen).jarjestysnumero)
        assertEquals(2, kerrat.getValue(toinen).jarjestysnumero)
        assertEquals(3, kerrat.getValue(kolmas).jarjestysnumero)
        assertTrue(kerrat.getValue(toinen).onUusinta)
        assertEquals(1, kerrat.getValue(toinen).uusinnanNumero)
        assertEquals(2, kerrat.getValue(kolmas).uusinnanNumero)
    }

    @Test
    fun `eri oppijoiden suoritukset eivat vaikuta toisiinsa`() {
        val oma = tallenna(valmis(kurssiId = 1, suoritusaika = maaliskuu))
        val toisen = tallenna(valmis(kurssiId = 2, suoritusaika = tammikuu, oppijanumero = toinenOppija))

        val kerrat = suorituskerrat()
        assertEquals(1, kerrat.getValue(oma).jarjestysnumero)
        assertEquals(1, kerrat.getValue(toisen).jarjestysnumero)
    }

    @Test
    fun `uusinnan voi jarjestaa toinen oppilaitos`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val uusinta = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu, oppilaitosOid = toinenOppilaitos))

        assertEquals(2, suorituskerrat().getValue(uusinta).jarjestysnumero)
    }

    @Test
    fun `saman kurssin suoritukset ovat yksi suorituskerta varhaisimman paivan mukaan`() {
        val kurssinEnsimmainen = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val toinenKurssi = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        val kurssinToinen = tallenna(valmis(kurssiId = 1, suoritusaika = toukokuu))

        val kerrat = suorituskerrat()
        assertEquals(1, kerrat.getValue(kurssinEnsimmainen).jarjestysnumero)
        assertEquals(1, kerrat.getValue(kurssinToinen).jarjestysnumero)
        assertEquals(2, kerrat.getValue(toinenKurssi).jarjestysnumero)
    }

    @Test
    fun `suorituksen uusi versio ei ole uusi suorituskerta`() {
        val vanhaVersio =
            tallenna(
                valmis(kurssiId = 1, suoritusaika = tammikuu)
                    .copy(lastModified = Instant.parse("2025-01-20T00:00:00Z")),
            )
        val uusiVersio =
            tallenna(
                valmis(kurssiId = 1, suoritusaika = tammikuu)
                    .copy(puhe = Arvosana.A2, lastModified = Instant.parse("2025-02-01T00:00:00Z")),
            )
        val uusinta = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))

        val kerrat = suorituskerrat()
        assertNull(kerrat[vanhaVersio])
        assertEquals(1, kerrat.getValue(uusiVersio).jarjestysnumero)
        assertEquals(2, kerrat.getValue(uusinta).jarjestysnumero)
    }

    @Test
    fun `samalla sekunnilla suoritetut kurssit numeroidaan kurssitunnisteen mukaan`() {
        val isompi = tallenna(valmis(kurssiId = 7, suoritusaika = tammikuu))
        val pienempi = tallenna(valmis(kurssiId = 5, suoritusaika = tammikuu))

        val kerrat = suorituskerrat()
        assertEquals(1, kerrat.getValue(pienempi).jarjestysnumero)
        assertEquals(2, kerrat.getValue(isompi).jarjestysnumero)
    }

    @Test
    fun `keskenerainen on seuraava uusinta kun oppijalla on valmis suoritus toisella kurssilla`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        val kesken = tallenna(keskenerainen(kurssiId = 3))

        val kerta = suorituskerrat().getValue(kesken)
        assertEquals(3, kerta.jarjestysnumero)
        assertEquals(2, kerta.uusinnanNumero)
    }

    @Test
    fun `keskenerainen kuuluu kurssinsa suorituskertaan kun kurssilla on valmis suoritus`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        val kesken = tallenna(keskenerainen(kurssiId = 1))

        assertEquals(1, suorituskerrat().getValue(kesken).jarjestysnumero)
    }

    @Test
    fun `keskeneraisella ei ole suorituskertaa ilman valmista suoritusta`() {
        val kesken = tallenna(keskenerainen(kurssiId = 1))
        tallenna(valmis(kurssiId = 2, suoritusaika = tammikuu, oppijanumero = toinenOppija))

        assertNull(suorituskerrat()[kesken])
    }

    @Test
    fun `keskeneraisella ei ole suorituskertaa ilman oppijanumeroa`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val kesken = tallenna(keskenerainen(kurssiId = 2, oppijanumero = null))

        assertNull(suorituskerrat()[kesken])
    }

    @Test
    fun `linkitetyt oppijanumerot ovat sama oppija`() {
        val vanhallaOidilla = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu, oppijanumero = toinenOppija))
        val masterilla = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        assertEquals(1, suorituskerrat().getValue(masterilla).jarjestysnumero)

        linkitysRepository.korvaa(mapOf(toinenOppija to oppija))

        val kerrat = suorituskerrat()
        assertEquals(1, kerrat.getValue(vanhallaOidilla).jarjestysnumero)
        assertEquals(2, kerrat.getValue(masterilla).jarjestysnumero)
    }

    @Test
    fun `listahaku palauttaa suorituskerran ja sarake nayttaa vain uusinnan numeron`() {
        val ensimmainen = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val uusinta = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        val kesken = tallenna(keskenerainen(kurssiId = 3, oppijanumero = toinenOppija))

        val suoritukset =
            customRepository
                .findSuoritukset(KielitestiSuoritusFilter(naytettavatSuoritukset = NaytettavatSuoritukset.KAIKKI))
                .associateBy { it.id }
        val sarake = KielitestiSuoritusColumn.Uusintasuoritus.getValue

        assertEquals(Suorituskerta(1), suoritukset.getValue(ensimmainen).suorituskerta)
        assertEquals("", sarake(suoritukset.getValue(ensimmainen)))
        assertEquals(Suorituskerta(2), suoritukset.getValue(uusinta).suorituskerta)
        assertEquals("1", sarake(suoritukset.getValue(uusinta)))
        assertNull(suoritukset.getValue(kesken).suorituskerta)
        assertEquals("", sarake(suoritukset.getValue(kesken)))
    }

    @Test
    fun `rajaus joka piilottaa ensisuorituksen ei tee uusinnasta ensisuoritusta`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val uusinta = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))

        val rajatut =
            customRepository.findSuoritukset(KielitestiSuoritusFilter(suoritusalku = LocalDate.of(2025, 2, 1)))

        assertEquals(listOf(uusinta), rajatut.map { it.id })
        assertEquals(Suorituskerta(2), rajatut.single().suorituskerta)
    }

    @Test
    fun `listan voi jarjestaa uusintasuorituksen mukaan`() {
        val ensimmainen = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val toinenUusinta = tallenna(valmis(kurssiId = 3, suoritusaika = toukokuu))
        val ensimmainenUusinta = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))

        val jarjestetyt =
            customRepository.findSuoritukset(
                order =
                    KielitestiSuoritusOrder(
                        sortColumn = KielitestiSuoritusColumn.Uusintasuoritus,
                        sortDirection = SortDirection.DESC,
                    ),
            )

        assertEquals(listOf(toinenUusinta, ensimmainenUusinta, ensimmainen), jarjestetyt.map { it.id })
    }

    @Test
    fun `uusi versio nakyy listalla yhtena rivina suorituskertoineen`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        tallenna(
            valmis(kurssiId = 2, suoritusaika = maaliskuu)
                .copy(lastModified = Instant.parse("2025-03-20T00:00:00Z")),
        )
        val uusiVersio =
            tallenna(
                valmis(kurssiId = 2, suoritusaika = maaliskuu)
                    .copy(puhe = Arvosana.A2, lastModified = Instant.parse("2025-04-01T00:00:00Z")),
            )

        val suoritukset = customRepository.findSuoritukset()

        assertEquals(2, suoritukset.size)
        assertEquals(2, customRepository.countSuoritukset())
        assertEquals(Suorituskerta(2), suoritukset.single { it.id == uusiVersio }.suorituskerta)
    }

    @Test
    fun `viimeisimpien rajaus nayttaa oppijalta vain viimeisimman suorituskerran`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val uusinta = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        val toisenAinoa = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu, oppijanumero = toinenOppija))

        assertEquals(setOf(uusinta, toisenAinoa), viimeisimmat().toSet())
        assertEquals(2, customRepository.countSuoritukset(VIIMEISIMMAT))
        assertEquals(3, customRepository.countSuoritukset())
    }

    @Test
    fun `viimeisin suorituskerta valitaan muiden rajausten jalkeen`() {
        val ensimmainen = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        tallenna(valmis(kurssiId = 2, suoritusaika = toukokuu))
        val rajaus = VIIMEISIMMAT.copy(suoritusloppu = LocalDate.of(2025, 2, 1))

        assertEquals(listOf(ensimmainen), customRepository.findSuoritukset(rajaus).map { it.id })
        assertEquals(1, customRepository.countSuoritukset(rajaus))
    }

    @Test
    fun `viimeisimpien rajaus nayttaa saman kurssin kaikki suoritukset`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val uusinta = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        val samaKurssiUudelleen = tallenna(valmis(kurssiId = 2, suoritusaika = toukokuu))

        assertEquals(setOf(uusinta, samaKurssiUudelleen), viimeisimmat().toSet())
    }

    @Test
    fun `viimeisimpien rajaus nayttaa suorituskerrattoman keskeneraisen aina`() {
        val kesken = tallenna(keskenerainen(kurssiId = 1))
        val toinenKesken = tallenna(keskenerainen(kurssiId = 2))
        val oppijanumeroton = tallenna(keskenerainen(kurssiId = 3, oppijanumero = null))
        val rajaus = VIIMEISIMMAT.copy(naytettavatSuoritukset = NaytettavatSuoritukset.KAIKKI)

        assertEquals(
            setOf(kesken, toinenKesken, oppijanumeroton),
            customRepository.findSuoritukset(rajaus).mapNotNull { it.id }.toSet(),
        )
        assertEquals(3, customRepository.countSuoritukset(rajaus))
    }

    @Test
    fun `keskenerainen uusinta on viimeisin kun keskeneraiset naytetaan`() {
        val valmis = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val kesken = tallenna(keskenerainen(kurssiId = 2))

        assertEquals(listOf(valmis), viimeisimmat())
        assertEquals(
            listOf(kesken),
            customRepository
                .findSuoritukset(VIIMEISIMMAT.copy(naytettavatSuoritukset = NaytettavatSuoritukset.KAIKKI))
                .map { it.id },
        )
    }

    @Test
    fun `viimeisimpien rajaus pitaa linkitetyt oppijanumerot samana oppijana`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu, oppijanumero = toinenOppija))
        val masterilla = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        linkitysRepository.korvaa(mapOf(toinenOppija to oppija))

        assertEquals(listOf(masterilla), viimeisimmat())
    }

    @Test
    fun `uusintojen rajaus nayttaa vain uusintasuoritukset`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val uusinta = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        val toinenUusinta = tallenna(valmis(kurssiId = 3, suoritusaika = toukokuu))
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu, oppijanumero = toinenOppija))
        val uusinnat = KielitestiSuoritusFilter(vainUusintasuoritukset = true)

        assertEquals(
            setOf(uusinta, toinenUusinta),
            customRepository.findSuoritukset(uusinnat).mapNotNull { it.id }.toSet(),
        )
        assertEquals(2, customRepository.countSuoritukset(uusinnat))
        assertEquals(
            listOf(toinenUusinta),
            customRepository
                .findSuoritukset(uusinnat.copy(suorituskerrat = NaytettavatSuorituskerrat.VIIMEISIMMAT))
                .map { it.id },
        )
    }

    @Test
    fun `uusintojen rajaus piilottaa suorituskerrattoman ja nayttaa keskeneraisen uusinnan`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val keskenerainenUusinta = tallenna(keskenerainen(kurssiId = 2))
        tallenna(keskenerainen(kurssiId = 3, oppijanumero = toinenOppija))
        val rajaus =
            KielitestiSuoritusFilter(
                vainUusintasuoritukset = true,
                naytettavatSuoritukset = NaytettavatSuoritukset.KAIKKI,
            )

        assertEquals(listOf(keskenerainenUusinta), customRepository.findSuoritukset(rajaus).map { it.id })
        assertEquals(1, customRepository.countSuoritukset(rajaus))
    }

    @Test
    fun `linkitetyilla oppijanumeroilla tallennettu sama suoritus on yksi rivi`() {
        tallenna(
            valmis(kurssiId = 1, suoritusaika = tammikuu, oppijanumero = toinenOppija)
                .copy(lastModified = Instant.parse("2025-01-20T00:00:00Z")),
        )
        val masterilla =
            tallenna(
                valmis(kurssiId = 1, suoritusaika = tammikuu)
                    .copy(lastModified = Instant.parse("2025-02-01T00:00:00Z")),
            )
        linkitysRepository.korvaa(mapOf(toinenOppija to oppija))

        assertEquals(listOf(masterilla), customRepository.findSuoritukset().map { it.id })
        assertEquals(1, customRepository.countSuoritukset())
        assertEquals(listOf(masterilla), viimeisimmat())
        assertEquals(listOf(masterilla), customRepository.findOppijanSuoritukset(toinenOppija).map { it.id })
    }

    private fun viimeisimmat(): List<Int> = customRepository.findSuoritukset(VIIMEISIMMAT).mapNotNull { it.id }

    private fun suorituskerrat(): Map<Int, Suorituskerta> =
        customRepository
            .findSuoritukset(
                KielitestiSuoritusFilter(naytettavatSuoritukset = NaytettavatSuoritukset.KAIKKI),
                KielitestiSuoritusOrder(pageSize = Int.MAX_VALUE),
            ).mapNotNull { suoritus -> suoritus.suorituskerta?.let { suoritus.id!! to it } }
            .toMap()

    private fun tallenna(suoritus: KielitestiSuoritus): Int = suoritusRepository.save(suoritus).id!!

    private fun valmis(
        kurssiId: Int,
        suoritusaika: Instant,
        oppijanumero: Oid = oppija,
        oppilaitosOid: Oid = oppilaitos,
    ) = KielitestiSuoritus(
        etunimet = "Raija Testi",
        sukunimi = "Öhman-Testi",
        kutsumanimi = "Raija",
        oppijanumero = oppijanumero,
        email = "raija@example.com",
        suoritusaika = suoritusaika,
        oppilaitosOid = oppilaitosOid,
        opettajanEmail = "ope@example.com",
        kurssiId = kurssiId,
        kurssi = "Kurssi $kurssiId",
        luetunYmmartaminen = Arvosana.A1,
        kuullunYmmartaminen = Arvosana.B1,
        puhe = Arvosana.B1,
        kirjoittaminen = Arvosana.A2,
        testikieli = Testikieli.FIN,
        tehtavapaketti = null,
    )

    private fun keskenerainen(
        kurssiId: Int,
        oppijanumero: Oid? = oppija,
    ) = KielitestiSuoritus(
        etunimet = "Raija Testi",
        sukunimi = "Öhman-Testi",
        kutsumanimi = "Raija",
        oppijanumero = oppijanumero,
        email = "raija@example.com",
        suoritusaika = null,
        oppilaitosOid = oppilaitos,
        opettajanEmail = "ope@example.com",
        kurssiId = kurssiId,
        kurssi = "Kurssi $kurssiId",
        luetunYmmartaminen = null,
        kuullunYmmartaminen = null,
        puhe = null,
        kirjoittaminen = null,
        testikieli = null,
        tehtavapaketti = null,
        completed = false,
    )

    companion object {
        private val VIIMEISIMMAT = KielitestiSuoritusFilter(suorituskerrat = NaytettavatSuorituskerrat.VIIMEISIMMAT)
    }
}
