package fi.oph.kitu.dev

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.dev.mockdata.generateRandomKielitestiSuorituksetUusinnoilla
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritusRepository
import fi.oph.kitu.virkailijaSession
import org.hamcrest.Matchers.greaterThanOrEqualTo
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity
import org.springframework.test.annotation.DirtiesContext
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.content
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import org.springframework.test.web.servlet.setup.DefaultMockMvcBuilder
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import org.springframework.web.context.WebApplicationContext
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@SpringBootTest
@ActiveProfiles("test", "local")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@Import(DBContainerConfiguration::class)
class CreateMockDataControllerTest(
    @param:Autowired private val context: WebApplicationContext,
    @param:Autowired private val kielitestiSuoritusRepository: KielitestiSuoritusRepository,
) {
    private lateinit var mockMvc: MockMvc

    @AfterEach
    fun tyhjennaKotoSuoritukset() = kielitestiSuoritusRepository.deleteAll()

    @BeforeEach
    fun setup() {
        mockMvc =
            MockMvcBuilders
                .webAppContextSetup(context)
                .apply<DefaultMockMvcBuilder>(springSecurity())
                .build()
    }

    @Test
    fun `selaimen Accept-otsakkeella mock-data palautetaan JSONina`() {
        mockMvc
            .perform(
                get("/dev/mockdata/yki/arvioija/1")
                    .session(virkailijaSession())
                    .header("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"),
            ).andExpect(status().isOk)
            .andExpect(content().contentTypeCompatibleWith("application/json"))
            .andExpect(jsonPath("$").isArray)
    }

    @Test
    fun `koton mock-data luo pyydettaessa uusintasuorituksia`() {
        val suoritukset = generateRandomKielitestiSuorituksetUusinnoilla(1000, Random(1))
        val oppijoittain = suoritukset.groupBy { it.oppijanumero }.values
        val uusijat = oppijoittain.filter { it.size > 1 }

        assertEquals(1000, oppijoittain.size)
        assertTrue(uusijat.size in 50..150)
        assertTrue(uusijat.all { it.size in 2..4 })
        assertTrue(uusijat.any { it.size > 2 })
        uusijat.forEach { kerrat ->
            assertEquals(kerrat.size, kerrat.map { it.kurssiId }.toSet().size)
            assertEquals(kerrat.map { it.suoritusaika }, kerrat.mapNotNull { it.suoritusaika }.sorted())
        }

        mockMvc
            .perform(get("/dev/mockdata/koto-kielitesti/suoritus/20?uusintoja=true").session(virkailijaSession()))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.length()").value(greaterThanOrEqualTo(20)))
    }
}
