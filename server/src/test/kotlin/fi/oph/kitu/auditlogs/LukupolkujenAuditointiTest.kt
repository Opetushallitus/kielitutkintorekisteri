package fi.oph.kitu.auditlogs

import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.dev.mockdata.VktSuoritusMockGenerator
import fi.oph.kitu.dev.mockdata.generateRandomYkiSuoritusEntity
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritus
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritusRepository
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.tiedontuontischema.VktValidation
import fi.oph.kitu.tyhjennaYkiSuoritukset
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.virkailijaSession
import fi.oph.kitu.vkt.VktSuoritusRepository
import fi.oph.kitu.yki.Arviointitila
import fi.oph.kitu.yki.suoritukset.YkiSuoritusRepository
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import org.springframework.test.web.servlet.setup.DefaultMockMvcBuilder
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import org.springframework.web.context.WebApplicationContext
import kotlin.test.Test
import kotlin.test.assertTrue
import ch.qos.logback.classic.Logger as LogbackLogger

@SpringBootTest
@Import(DBContainerConfiguration::class)
class LukupolkujenAuditointiTest(
    @param:Autowired private val context: WebApplicationContext,
    @param:Autowired private val ykiSuoritukset: YkiSuoritusRepository,
    @param:Autowired private val vktSuoritukset: VktSuoritusRepository,
    @param:Autowired private val kielitestiSuoritukset: KielitestiSuoritusRepository,
    @param:Autowired private val vktValidation: VktValidation,
    @param:Autowired private val jdbc: JdbcTemplate,
) {
    private lateinit var mockMvc: MockMvc

    @BeforeEach
    fun setup() {
        mockMvc =
            MockMvcBuilders
                .webAppContextSetup(context)
                .apply<DefaultMockMvcBuilder>(springSecurity())
                .build()
        jdbc.tyhjennaYkiSuoritukset()
        vktSuoritukset.deleteAll()
        kielitestiSuoritukset.deleteAll()
    }

    @AfterEach
    fun tyhjennaKielitestit() {
        kielitestiSuoritukset.deleteAll()
    }

    private fun auditoi(
        polku: String,
        avain: String,
        arvo: Any,
    ) {
        val auditLogger = LoggerFactory.getLogger(AUDIT_LOGGER_NAME) as LogbackLogger
        val loki = ListAppender<ILoggingEvent>().apply { start() }
        auditLogger.addAppender(loki)
        try {
            mockMvc.perform(get(polku).session(virkailijaSession())).andExpect(status().isOk)
            val loppu = System.currentTimeMillis() + 5_000
            while (System.currentTimeMillis() < loppu) {
                val loytyi =
                    loki.list
                        .toList()
                        .flatMap { it.keyValuePairs.orEmpty() }
                        .any { it.key == avain && it.value.toString() == arvo.toString() }
                if (loytyi) return
                Thread.sleep(20)
            }
            assertTrue(false, "$polku ei kirjannut auditlokiin $avain=$arvo")
        } finally {
            auditLogger.detachAppender(loki)
            loki.stop()
        }
    }

    @Test
    fun `VKT-suoritusten lista kirjataan auditlokiin`() {
        val suoritus = vktSuoritukset.save(VktSuoritusMockGenerator().generateRandomVktSuoritusEntity(vktValidation))

        auditoi("/vkt/", "suoritus.id", suoritus.id!!)
    }

    @Test
    fun `YKI-suorituksen KOSKI-pyynto kirjataan auditlokiin`() {
        val suoritus = generateRandomYkiSuoritusEntity().copy(solkiId = 4242, arviointitila = Arviointitila.ARVIOITU)
        ykiSuoritukset.save(suoritus, false)

        auditoi("/yki/koski-request/4242", "suoritus.solki_id", 4242)
    }

    @Test
    fun `oppijanumerottoman YKI-suorituksen tietosivu kirjataan auditlokiin`() {
        val id =
            ykiSuoritukset.save(
                generateRandomYkiSuoritusEntity().copy(solkiId = 4343, suorittajanOID = null),
                false,
            )!!

        auditoi("/yki/suoritukset/$id", "suoritus.id", id)
    }

    @Test
    fun `oppijanumerottoman kielitestin suorituksen tietosivu kirjataan auditlokiin`() {
        val id = kielitestiSuoritukset.save(keskenerainenKielitesti(oppijanumero = null)).id!!

        auditoi("/koto-kielitesti/suoritukset/$id", "suoritus.id", id)
    }

    @Test
    fun `kielitestin oppijan sivu kirjaa naytetyn suorituksen auditlokiin`() {
        val oppijanumero = Oid.parse("1.2.246.562.24.20281155246").getOrThrow()
        val id = kielitestiSuoritukset.save(keskenerainenKielitesti(oppijanumero)).id!!

        auditoi("/koto-kielitesti/oppijat/$oppijanumero", "suoritus.id", id)
    }

    private fun keskenerainenKielitesti(oppijanumero: Oid?) =
        KielitestiSuoritus(
            etunimet = "Raija Testi",
            sukunimi = "Öhman-Testi",
            kutsumanimi = "Raija",
            oppijanumero = oppijanumero,
            email = "raija@example.com",
            suoritusaika = null,
            oppilaitosOid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
            opettajanEmail = "ope@example.com",
            kurssiId = 1,
            kurssi = "Kurssi 1",
            luetunYmmartaminen = null,
            kuullunYmmartaminen = null,
            puhe = null,
            kirjoittaminen = null,
            testikieli = null,
            tehtavapaketti = null,
            completed = false,
        )
}
