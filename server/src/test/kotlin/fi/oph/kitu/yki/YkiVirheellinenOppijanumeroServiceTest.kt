package fi.oph.kitu.yki

import arrow.core.Either
import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.TestTimeService
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.dev.mockdata.generateRandomYkiSuoritusEntity
import fi.oph.kitu.koski.KoskiClient
import fi.oph.kitu.koski.KoskiYkiRequestMapper
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.tyhjennaYkiSuoritukset
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.yki.suoritukset.YkiSuoritusEntity
import fi.oph.kitu.yki.suoritukset.YkiSuoritusRepository
import org.hamcrest.Matchers.contains
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.http.HttpMethod
import org.springframework.http.MediaType
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.web.client.ExpectedCount
import org.springframework.test.web.client.MockRestServiceServer
import org.springframework.test.web.client.match.MockRestRequestMatchers.jsonPath
import org.springframework.test.web.client.match.MockRestRequestMatchers.method
import org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo
import org.springframework.test.web.client.response.MockRestResponseCreators.withBadRequest
import org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess
import org.springframework.web.client.RestClient
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull

@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiVirheellinenOppijanumeroServiceTest(
    @param:Autowired private val suoritusRepository: YkiSuoritusRepository,
    @param:Autowired private val koskiYkiRequestMapper: KoskiYkiRequestMapper,
    @param:Autowired private val auditLogger: AuditLogger,
    @param:Autowired private val timeService: TestTimeService,
    @param:Autowired private val jdbcTemplate: JdbcTemplate,
    @param:Autowired private val restClientBuilder: RestClient.Builder,
) {
    private val vaara = Oid.parse("1.2.246.562.24.11111111111").getOrThrow()
    private val oikea = Oid.parse("1.2.246.562.24.22222222222").getOrThrow()
    private val opiskeluoikeus = Oid.parse("1.2.246.562.15.50209741037").getOrThrow()
    private val nyt = Instant.parse("2026-12-18T10:00:00Z")

    private lateinit var koski: MockRestServiceServer
    private lateinit var service: YkiVirheellinenOppijanumeroService

    @BeforeEach
    fun alusta() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        timeService.fixClock(nyt)
        koski = MockRestServiceServer.bindTo(restClientBuilder).build()
        service =
            YkiVirheellinenOppijanumeroService(
                suoritusRepository,
                KoskiClient(restClientBuilder.build()),
                koskiYkiRequestMapper,
                auditLogger,
                timeService,
            )
    }

    @AfterEach
    fun palautaKello() {
        timeService.resetClock()
    }

    @Test
    fun `siirretty opiskeluoikeus mitatoidaan ja oppijanumero poistetaan jokaiselta versiolta`() {
        val suoritus = tallenna(vaara, Instant.parse("2026-01-01T00:00:00Z"), opiskeluoikeus)
        tallenna(vaara, Instant.parse("2026-02-01T00:00:00Z"), null, suoritus)
        koski
            .expect(requestTo("oppija"))
            .andExpect(method(HttpMethod.PUT))
            .andExpect(jsonPath("$.henkilö.oid").value(vaara.toString()))
            .andExpect(jsonPath("$.opiskeluoikeudet[0].oid").value(opiskeluoikeus.toString()))
            .andExpect(
                jsonPath(
                    "$.opiskeluoikeudet[0].tila.opiskeluoikeusjaksot[?(@.tila.koodiarvo == 'mitatoity')].alku",
                ).value(contains("2026-12-18")),
            ).andRespond(withSuccess(koskiVastaus(), MediaType.APPLICATION_JSON))

        val tulos = service.poista(suoritus.solkiId, vaara, kuivaharjoitus = false).getOrThrow()

        koski.verify()
        assertEquals(2, tulos.versioita)
        assertEquals(opiskeluoikeus, tulos.mitatoityOpiskeluoikeus)
        val versiot = versiot(suoritus.solkiId)
        assertEquals(listOf(null, null), versiot.map { it.suorittajanOID })
        assertEquals(listOf(null, null), versiot.map { it.koskiOpiskeluoikeus })
        assertEquals(listOf(nyt, null), versiot.map { it.koskiMitatoity })
        assertEquals(
            emptyList(),
            suoritusRepository.findKoskeenLahettamattomatSuoritukset().filter { it.solkiId == suoritus.solkiId },
        )
    }

    @Test
    fun `versio toisella oppijanumerolla ja sen opiskeluoikeus sailyvat`() {
        val suoritus = tallenna(vaara, Instant.parse("2026-01-01T00:00:00Z"), opiskeluoikeus)
        val toinenOpiskeluoikeus = Oid.parse("1.2.246.562.15.99999999999").getOrThrow()
        tallenna(oikea, Instant.parse("2026-02-01T00:00:00Z"), toinenOpiskeluoikeus, suoritus)
        koski
            .expect(requestTo("oppija"))
            .andExpect(jsonPath("$.opiskeluoikeudet[0].oid").value(opiskeluoikeus.toString()))
            .andRespond(withSuccess(koskiVastaus(), MediaType.APPLICATION_JSON))

        service.poista(suoritus.solkiId, vaara, kuivaharjoitus = false).getOrThrow()

        val versiot = versiot(suoritus.solkiId)
        assertEquals(listOf(null, oikea), versiot.map { it.suorittajanOID })
        assertEquals(listOf(null, toinenOpiskeluoikeus), versiot.map { it.koskiOpiskeluoikeus })
    }

    @Test
    fun `siirtamattomalta suoritukselta poistetaan vain oppijanumero`() {
        val suoritus = tallenna(vaara, Instant.parse("2026-01-01T00:00:00Z"), null)
        koski.expect(ExpectedCount.never(), requestTo("oppija"))

        val tulos = service.poista(suoritus.solkiId, vaara, kuivaharjoitus = false).getOrThrow()

        koski.verify()
        assertNull(tulos.mitatoityOpiskeluoikeus)
        val versio = versiot(suoritus.solkiId).single()
        assertNull(versio.suorittajanOID)
        assertNull(versio.koskiMitatoity)
    }

    @Test
    fun `kuivaharjoitus ei kutsu KOSKI-jarjestelmaa eika muuta mitaan`() {
        val suoritus = tallenna(vaara, Instant.parse("2026-01-01T00:00:00Z"), opiskeluoikeus)
        koski.expect(ExpectedCount.never(), requestTo("oppija"))

        val tulos = service.poista(suoritus.solkiId, vaara, kuivaharjoitus = true).getOrThrow()

        koski.verify()
        assertEquals(opiskeluoikeus, tulos.mitatoityOpiskeluoikeus)
        val versio = versiot(suoritus.solkiId).single()
        assertEquals(vaara, versio.suorittajanOID)
        assertEquals(opiskeluoikeus, versio.koskiOpiskeluoikeus)
    }

    @Test
    fun `KOSKI-jarjestelman hylkays jattaa oppijanumeron paikalleen`() {
        val suoritus = tallenna(vaara, Instant.parse("2026-01-01T00:00:00Z"), opiskeluoikeus)
        koski
            .expect(requestTo("oppija"))
            .andRespond(withBadRequest().body("""[{"key": "badRequest", "message": "hylatty"}]"""))

        val tulos = service.poista(suoritus.solkiId, vaara, kuivaharjoitus = false)

        assertIs<Either.Left<VirheellisenOppijanumeronPoistoVirhe.KoskiHylkasi>>(tulos)
        val versio = versiot(suoritus.solkiId).single()
        assertEquals(vaara, versio.suorittajanOID)
        assertEquals(opiskeluoikeus, versio.koskiOpiskeluoikeus)
    }

    @Test
    fun `tuntematon oppijanumero ei loydy`() {
        val suoritus = tallenna(vaara, Instant.parse("2026-01-01T00:00:00Z"), opiskeluoikeus)

        val tulos = service.poista(suoritus.solkiId, oikea, kuivaharjoitus = false)

        assertIs<Either.Left<VirheellisenOppijanumeronPoistoVirhe.EiLoydy>>(tulos)
        assertNotNull(versiot(suoritus.solkiId).single().suorittajanOID)
    }

    private fun tallenna(
        oppijanumero: Oid,
        lastModified: Instant,
        koskiOpiskeluoikeus: Oid?,
        pohja: YkiSuoritusEntity = generateRandomYkiSuoritusEntity(),
    ): YkiSuoritusEntity {
        val suoritus =
            pohja.copy(
                suorittajanOID = oppijanumero,
                lastModified = lastModified,
                koskiOpiskeluoikeus = koskiOpiskeluoikeus,
                koskiSiirtoKasitelty = koskiOpiskeluoikeus != null,
            )
        suoritusRepository.save(suoritus, updateOnConflict = false, forceWrite = true)
        return suoritus
    }

    private fun versiot(solkiId: Int): List<YkiSuoritusEntity> =
        jdbcTemplate
            .queryForList(
                "SELECT id FROM yki_suoritus WHERE solki_id = ? ORDER BY last_modified",
                Int::class.java,
                solkiId,
            ).map { suoritusRepository.findById(it!!)!! }

    private fun koskiVastaus(): String =
        """
        {
          "henkilö": { "oid": "$vaara" },
          "opiskeluoikeudet": [
            {
              "oid": "$opiskeluoikeus",
              "versionumero": 2,
              "lähdejärjestelmänId": {
                "id": "yki.1",
                "lähdejärjestelmä": { "koodiarvo": "kielitutkintorekisteri", "koodistoUri": "lahdejarjestelma" }
              }
            }
          ]
        }
        """.trimIndent()
}
