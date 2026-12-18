package fi.oph.kitu.yki.suoritukset

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.dev.mockdata.generateRandomYkiSuoritusEntity
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.tyhjennaYkiSuoritukset
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.virkailijaSession
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.http.MediaType
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf
import org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.setup.DefaultMockMvcBuilder
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import org.springframework.web.context.WebApplicationContext
import java.time.Instant
import java.time.LocalDate
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiOppijanumeronVaihtoViewTest(
    @param:Autowired private val context: WebApplicationContext,
    @param:Autowired private val suoritusRepository: YkiSuoritusRepository,
    @param:Autowired private val jdbcTemplate: JdbcTemplate,
) {
    private val vaara = oid("1.2.246.562.24.11111111111")
    private val oikea = "1.2.246.562.24.74064782358"
    private lateinit var mockMvc: MockMvc

    @BeforeEach
    fun valmistele() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        mockMvc =
            MockMvcBuilders
                .webAppContextSetup(context)
                .apply<DefaultMockMvcBuilder>(springSecurity())
                .build()
    }

    @AfterEach
    fun siivoa() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
    }

    @Test
    fun `tietosivulla on vaihtopainike ja suljettu dialogi`() {
        val id = tallenna()

        val html = sivu("/yki/suoritukset/$id")

        assertContains(html, """data-testid="vaihdaOppijanumero"""")
        assertContains(html, """id="${YkiOppijanumeronVaihtoDialogit.SYOTTO_MODAL}" data-testid""")
        assertFalse(html.contains(YkiOppijanumeronVaihtoDialogit.VAHVISTUS_MODAL))
    }

    @Test
    fun `esikatselu avaa vahvistusdialogin oppijanumerorekisterin tiedoilla`() {
        val id = tallenna()

        val html = sivu("/yki/suoritukset/$id/oppijanumero?oppijanumero=$oikea")

        assertContains(html, """id="${YkiOppijanumeronVaihtoDialogit.VAHVISTUS_MODAL}" open=""""")
        assertContains(html, "Vesala-Testi")
        assertContains(html, """name="vahvistettuOppijanumero" value="$oikea"""")
    }

    @Test
    fun `virheellinen oppijanumero avaa syottodialogin virheen kanssa`() {
        val id = tallenna()

        val html = sivu("/yki/suoritukset/$id/oppijanumero?oppijanumero=abc")

        assertContains(html, """id="${YkiOppijanumeronVaihtoDialogit.SYOTTO_MODAL}" open=""""")
        assertContains(html, "Anna henkilön oppijanumero muodossa")
        assertContains(html, """value="abc"""")
    }

    @Test
    fun `vahvistus ohjaa uuteen versioon`() {
        val id = tallenna()

        val vastaus =
            mockMvc
                .perform(
                    post("/yki/suoritukset/$id/oppijanumero")
                        .session(virkailijaSession())
                        .with(csrf())
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .param("oppijanumero", oikea)
                        .param("vahvistettuOppijanumero", oikea),
                ).andReturn()
                .response

        assertEquals(303, vastaus.status, vastaus.contentAsString)
        val uusi = suoritusRepository.findLatestBySolkiIds(listOf(suoritusRepository.findById(id)!!.solkiId)).single()
        assertTrue(vastaus.getHeader("Location")!!.endsWith("/yki/suoritukset/${uusi.id}"))
        assertEquals(oikea, uusi.suorittajanOID.toString())

        val vanhanSivu = sivu("/yki/suoritukset/$id")
        assertFalse(vanhanSivu.contains("""data-testid="vaihdaOppijanumero""""))
    }

    private fun sivu(polku: String): String {
        val vastaus =
            mockMvc
                .perform(get(polku).session(virkailijaSession()))
                .andReturn()
                .response
        assertEquals(200, vastaus.status, vastaus.contentAsString)
        return vastaus.contentAsString
    }

    private fun tallenna(): Int =
        suoritusRepository.save(
            generateRandomYkiSuoritusEntity().copy(
                suorittajanOID = vaara,
                tutkintopaiva = LocalDate.of(2025, 5, 1),
                lastModified = Instant.parse("2026-01-01T10:00:00Z"),
                koskiOpiskeluoikeus = null,
            ),
            updateOnConflict = false,
            forceWrite = true,
        )!!

    private fun oid(arvo: String): Oid = Oid.parse(arvo).getOrThrow()
}
