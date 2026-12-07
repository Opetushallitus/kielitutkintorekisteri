package fi.oph.kitu.kotoutumiskoulutus

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.Arvosana
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritus
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritusRepository
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KotoOppijanumeroLinkitysRepository
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.Testikieli
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.virkailijaSession
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.mock.web.MockHttpServletResponse
import org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.setup.DefaultMockMvcBuilder
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import org.springframework.web.context.WebApplicationContext
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

@SpringBootTest
@Import(DBContainerConfiguration::class)
class KielitestiOppijaViewTest(
    @param:Autowired private val context: WebApplicationContext,
    @param:Autowired private val suoritusRepository: KielitestiSuoritusRepository,
    @param:Autowired private val linkitysRepository: KotoOppijanumeroLinkitysRepository,
) {
    private lateinit var mockMvc: MockMvc

    private val oppija = Oid.parse("1.2.246.562.24.20281155246").getOrThrow()
    private val linkitetty = Oid.parse("1.2.246.562.24.59267607404").getOrThrow()
    private val toinenOppija = Oid.parse("1.2.246.562.24.33342764709").getOrThrow()

    private val tammikuu = Instant.parse("2025-01-15T10:00:00Z")
    private val maaliskuu = Instant.parse("2025-03-15T10:00:00Z")

    @BeforeEach
    fun setup() {
        mockMvc =
            MockMvcBuilders
                .webAppContextSetup(context)
                .apply<DefaultMockMvcBuilder>(springSecurity())
                .build()
        tyhjenna()
    }

    @AfterEach
    fun tyhjenna() {
        suoritusRepository.deleteAll()
        linkitysRepository.korvaa(emptyMap())
    }

    @Test
    fun `oppijan sivu nayttaa valilehden jokaiselle suoritukselle ja oletuksena viimeisimman valmiin`() {
        val ensimmainen = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val uusinta = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        val kesken = tallenna(keskenerainen(kurssiId = 3))
        tallenna(valmis(kurssiId = 9, suoritusaika = maaliskuu, oppijanumero = toinenOppija))

        val html = getHtml("/koto-kielitesti/oppijat/$oppija")

        assertEquals(
            listOf(
                Valilehti("15.1.2025 · Ensisuoritus", ensimmainen, valittu = false),
                Valilehti("15.3.2025 · 1. uusinta", uusinta, valittu = true),
                Valilehti("Keskeneräinen", kesken, valittu = false),
            ),
            valilehdet(html),
        )
        assertContains(html, "Kurssi 2 (2)")
        assertFalse(html.contains("Kurssi 1 (1)"))
    }

    @Test
    fun `suoritus-parametri valitsee naytettavan suorituksen`() {
        val ensimmainen = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))

        val html = getHtml("/koto-kielitesti/oppijat/$oppija?suoritus=$ensimmainen")

        assertEquals(listOf(ensimmainen), valilehdet(html).filter { it.valittu }.map { it.id })
        assertContains(html, "Kurssi 1 (1)")
    }

    @Test
    fun `linkitetyn oppijanumeron suoritukset nakyvat samalla sivulla kummallakin oppijanumerolla`() {
        val vanhallaOidilla = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu, oppijanumero = linkitetty))
        val masterilla = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        linkitysRepository.korvaa(mapOf(linkitetty to oppija))

        for (oid in listOf(oppija, linkitetty)) {
            assertEquals(
                listOf(vanhallaOidilla, masterilla),
                valilehdet(getHtml("/koto-kielitesti/oppijat/$oid")).map { it.id },
                oid.toString(),
            )
        }
    }

    @Test
    fun `vanhan version id valitsee suorituksen viimeisimman version valilehden`() {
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
        tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))

        val valilehdet = valilehdet(getHtml("/koto-kielitesti/oppijat/$oppija?suoritus=$vanhaVersio"))

        assertEquals(2, valilehdet.size)
        assertEquals(listOf(uusiVersio), valilehdet.filter { it.valittu }.map { it.id })
    }

    @Test
    fun `keskenerainen naytetaan oletuksena vain kun valmista ei ole`() {
        val kesken = tallenna(keskenerainen(kurssiId = 1))

        assertEquals(
            listOf(Valilehti("Keskeneräinen", kesken, valittu = true)),
            valilehdet(getHtml("/koto-kielitesti/oppijat/$oppija")),
        )
    }

    @Test
    fun `vanha suorituksen osoite ohjaa oppijan sivulle`() {
        val id = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))

        val vastaus = hae("/koto-kielitesti/suoritukset/$id")

        assertEquals(302, vastaus.status)
        assertTrue(
            vastaus.getHeader("Location")!!.endsWith("/koto-kielitesti/oppijat/$oppija?suoritus=$id"),
            vastaus.getHeader("Location"),
        )
    }

    @Test
    fun `oppijanumeroton suoritus naytetaan yhden valilehden sivuna`() {
        val id = tallenna(keskenerainen(kurssiId = 1, oppijanumero = null))

        val vastaus = hae("/koto-kielitesti/suoritukset/$id")

        assertEquals(200, vastaus.status)
        assertEquals(listOf(Valilehti("Keskeneräinen", id, valittu = true)), valilehdet(vastaus.contentAsString))
    }

    @Test
    fun `tuntematon tai toisen oppijan suorituksen id nayttaa oletusvalilehden`() {
        tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val uusinta = tallenna(valmis(kurssiId = 2, suoritusaika = maaliskuu))
        val toisen = tallenna(valmis(kurssiId = 3, suoritusaika = maaliskuu, oppijanumero = toinenOppija))

        for (id in listOf(toisen, 999999)) {
            val valilehdet = valilehdet(getHtml("/koto-kielitesti/oppijat/$oppija?suoritus=$id"))

            assertEquals(2, valilehdet.size)
            assertEquals(listOf(uusinta), valilehdet.filter { it.valittu }.map { it.id })
        }
    }

    @Test
    fun `tuonnissa vaihtunut keskeneraisen id ei riko oppijan sivua`() {
        val valmis = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val vanhaId = tallenna(keskenerainen(kurssiId = 2))
        suoritusRepository.deleteById(vanhaId)
        tallenna(keskenerainen(kurssiId = 2))

        val valilehdet = valilehdet(getHtml("/koto-kielitesti/oppijat/$oppija?suoritus=$vanhaId"))

        assertEquals(listOf(valmis), valilehdet.filter { it.valittu }.map { it.id })
    }

    @Test
    fun `oppijan sivu on 404 kun oppijalla ei ole suorituksia`() {
        assertEquals(404, hae("/koto-kielitesti/oppijat/$oppija").status)
        assertEquals(404, hae("/koto-kielitesti/oppijat/$oppija?suoritus=1").status)
    }

    @Test
    fun `listan linkki vie oppijan sivulle ja oppijanumerottomalla suorituksen sivulle`() {
        val valmis = tallenna(valmis(kurssiId = 1, suoritusaika = tammikuu))
        val oppijanumeroton = tallenna(keskenerainen(kurssiId = 2, oppijanumero = null))

        val html = getHtml("/koto-kielitesti/suoritukset?naytettavatSuoritukset=KAIKKI")

        assertContains(html, """/koto-kielitesti/oppijat/$oppija?suoritus=$valmis"""")
        assertContains(html, """/koto-kielitesti/suoritukset/$oppijanumeroton"""")
    }

    private data class Valilehti(
        val teksti: String,
        val id: Int,
        val valittu: Boolean,
    )

    private fun valilehdet(html: String): List<Valilehti> {
        val nav = Regex("""<nav class="tabs" data-testid="suoritukset">(.*?)</nav>""", RegexOption.DOT_MATCHES_ALL)
        val linkki = Regex("""<a href="[^"]*?(\d+)"( aria-current="page")?>([^<]*)</a>""")
        return linkki
            .findAll(nav.find(html)!!.groupValues[1])
            .map { Valilehti(it.groupValues[3], it.groupValues[1].toInt(), it.groupValues[2].isNotEmpty()) }
            .toList()
    }

    private fun hae(osoite: String): MockHttpServletResponse =
        mockMvc.perform(get(osoite).session(virkailijaSession())).andReturn().response

    private fun getHtml(osoite: String): String =
        hae(osoite).also { assertEquals(200, it.status, osoite) }.contentAsString

    private fun tallenna(suoritus: KielitestiSuoritus): Int = suoritusRepository.save(suoritus).id!!

    private fun valmis(
        kurssiId: Int,
        suoritusaika: Instant,
        oppijanumero: Oid = oppija,
    ) = KielitestiSuoritus(
        etunimet = "Raija Testi",
        sukunimi = "Öhman-Testi",
        kutsumanimi = "Raija",
        oppijanumero = oppijanumero,
        email = "raija@example.com",
        suoritusaika = suoritusaika,
        oppilaitosOid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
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
    ) = valmis(kurssiId, tammikuu).copy(
        oppijanumero = oppijanumero,
        suoritusaika = null,
        luetunYmmartaminen = null,
        kuullunYmmartaminen = null,
        puhe = null,
        kirjoittaminen = null,
        testikieli = null,
        completed = false,
    )
}
