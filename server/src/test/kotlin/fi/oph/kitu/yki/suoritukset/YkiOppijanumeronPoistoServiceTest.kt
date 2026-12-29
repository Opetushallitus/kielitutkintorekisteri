package fi.oph.kitu.yki.suoritukset

import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.TestTimeService
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.dev.mockdata.generateRandomYkiSuoritusEntity
import fi.oph.kitu.koski.KoskiClient
import fi.oph.kitu.koski.KoskiErrorService
import fi.oph.kitu.koski.KoskiYkiRequestMapper
import fi.oph.kitu.koski.YkiMappingId
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.tyhjennaYkiSuoritukset
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.yki.Arviointitila
import org.hamcrest.Matchers.contains
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.assertThrows
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.http.HttpMethod
import org.springframework.http.MediaType
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.web.client.MockRestServiceServer
import org.springframework.test.web.client.match.MockRestRequestMatchers.jsonPath
import org.springframework.test.web.client.match.MockRestRequestMatchers.method
import org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo
import org.springframework.test.web.client.response.MockRestResponseCreators.withBadRequest
import org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess
import org.springframework.transaction.support.TransactionTemplate
import org.springframework.web.client.RestClient
import java.time.Instant
import java.time.LocalDate
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiOppijanumeronPoistoServiceTest(
    @param:Autowired private val suoritusRepository: YkiSuoritusRepository,
    @param:Autowired private val poistettuRepository: YkiPoistettuOppijanumeroRepository,
    @param:Autowired private val koskiYkiRequestMapper: KoskiYkiRequestMapper,
    @param:Autowired private val koskiErrors: KoskiErrorService,
    @param:Autowired private val auditLogger: AuditLogger,
    @param:Autowired private val timeService: TestTimeService,
    @param:Autowired private val transactionTemplate: TransactionTemplate,
    @param:Autowired private val jdbcTemplate: JdbcTemplate,
    @param:Autowired private val restClientBuilder: RestClient.Builder,
) {
    private val listattu = oid("1.2.246.562.24.11111111111")
    private val muu = oid("1.2.246.562.24.22222222222")
    private val opiskeluoikeus1 = oid("1.2.246.562.15.10000000001")
    private val opiskeluoikeus2 = oid("1.2.246.562.15.10000000002")
    private val nyt = Instant.parse("2026-12-29T10:00:00Z")

    private lateinit var koski: MockRestServiceServer
    private lateinit var service: YkiOppijanumeronPoistoService

    @BeforeEach
    fun alusta() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        jdbcTemplate.update("DELETE FROM koski_error")
        timeService.fixClock(nyt)
        koski = MockRestServiceServer.bindTo(restClientBuilder).build()
        service =
            YkiOppijanumeronPoistoService(
                suoritusRepository,
                poistettuRepository,
                KoskiClient(restClientBuilder.build()),
                koskiYkiRequestMapper,
                koskiErrors,
                auditLogger,
                timeService,
                transactionTemplate,
            )
    }

    @AfterEach
    fun siivoa() {
        timeService.resetClock()
        jdbcTemplate.tyhjennaYkiSuoritukset()
        jdbcTemplate.update("DELETE FROM koski_error")
    }

    @Test
    fun `oppijanumero poistetaan kaikkien suoritusten kaikilta versioilta ja opiskeluoikeus mitatoidaan`() {
        tallenna(1, listattu, opiskeluoikeus1)
        tallenna(1, listattu, null)
        tallenna(2, listattu, null)
        tallenna(3, muu, opiskeluoikeus2)
        jonoon(listattu)
        odotaMitatointi(opiskeluoikeus1)

        service.poistaJonossaOlevat()

        koski.verify()
        assertEquals(listOf(null, null), versiot(1).map { it.suorittajanOID })
        assertEquals(listOf(null, null), versiot(1).map { it.koskiOpiskeluoikeus })
        assertEquals(nyt, versiot(1).first().koskiMitatoity)
        assertNull(versiot(2).single().suorittajanOID)
        assertEquals(muu, versiot(3).single().suorittajanOID)
        assertEquals(opiskeluoikeus2, versiot(3).single().koskiOpiskeluoikeus)
        assertEquals(listOf(listattu), poistettuRepository.findPoistetut(1))
        assertEquals(emptyList(), poistettuRepository.findKasittelemattomatPyynnot())
        assertEquals(
            emptyList(),
            suoritusRepository.findKoskeenLahettamattomatSuoritukset().filter { it.solkiId in setOf(1, 2) },
        )
    }

    @Test
    fun `suorituksen jokainen opiskeluoikeus mitatoidaan`() {
        tallenna(1, listattu, opiskeluoikeus1)
        tallenna(1, listattu, opiskeluoikeus2)
        jonoon(listattu)
        odotaMitatointi(opiskeluoikeus1)
        odotaMitatointi(opiskeluoikeus2)

        service.poistaJonossaOlevat()

        koski.verify()
        assertEquals(listOf(null, null), versiot(1).map { it.koskiOpiskeluoikeus })
    }

    @Test
    fun `versio muulla oppijanumerolla sailyy`() {
        tallenna(1, listattu, opiskeluoikeus1)
        tallenna(1, muu, opiskeluoikeus2)
        jonoon(listattu)
        odotaMitatointi(opiskeluoikeus1)

        service.poistaJonossaOlevat()

        assertEquals(listOf(null, muu), versiot(1).map { it.suorittajanOID })
        assertEquals(listOf(null, opiskeluoikeus2), versiot(1).map { it.koskiOpiskeluoikeus })
    }

    @Test
    fun `KOSKI-jarjestelman hylkays jattaa suorituksen ennalleen ja muut kasitellaan`() {
        tallenna(1, listattu, opiskeluoikeus1)
        tallenna(2, listattu, opiskeluoikeus2)
        jonoon(listattu)
        odotaHylkays(opiskeluoikeus1)
        odotaMitatointi(opiskeluoikeus2)

        assertThrows<IllegalStateException> { service.poistaJonossaOlevat() }

        assertEquals(listattu, versiot(1).single().suorittajanOID)
        assertEquals(opiskeluoikeus1, versiot(1).single().koskiOpiskeluoikeus)
        assertNull(versiot(2).single().suorittajanOID)
        assertEquals(listOf(listattu), poistettuRepository.findKasittelemattomatPyynnot())
        assertContains(virhe(listattu)!!, "1: ")
    }

    @Test
    fun `uusi ajo jatkaa siita mihin edellinen jai`() {
        tallenna(1, listattu, opiskeluoikeus1)
        tallenna(1, listattu, opiskeluoikeus2)
        jonoon(listattu)
        odotaMitatointi(opiskeluoikeus1)
        odotaHylkays(opiskeluoikeus2)
        assertThrows<IllegalStateException> { service.poistaJonossaOlevat() }
        assertEquals(listOf(listattu, listattu), versiot(1).map { it.suorittajanOID })

        koski.reset()
        odotaMitatointi(opiskeluoikeus2)
        service.poistaJonossaOlevat()

        koski.verify()
        assertEquals(listOf(null, null), versiot(1).map { it.suorittajanOID })
        assertNull(virhe(listattu))
    }

    @Test
    fun `jos yhtakin mitatointia ei voi muodostaa mitaan ei laheteta`() {
        tallenna(1, listattu, opiskeluoikeus1)
        tallenna(1, listattu, opiskeluoikeus2, Arviointitila.EI_SUORITUSTA)
        jonoon(listattu)

        assertThrows<IllegalStateException> { service.poistaJonossaOlevat() }

        assertEquals(listOf(opiskeluoikeus1, opiskeluoikeus2), versiot(1).map { it.koskiOpiskeluoikeus })
        assertContains(virhe(listattu)!!, "Suoritus ei ole arvioitu")
    }

    @Test
    fun `vanha KOSKI-siirtovirhe poistuu`() {
        tallenna(1, listattu, null)
        koskiErrors.save(YkiMappingId(1), "vanha virhe")
        assertNotNull(koskiErrors.repository.find(YkiMappingId(1)))
        jonoon(listattu)

        service.poistaJonossaOlevat()

        assertNull(koskiErrors.repository.find(YkiMappingId(1)))
    }

    @Test
    fun `tyhja jono ei tee mitaan`() {
        tallenna(1, listattu, opiskeluoikeus1)

        assertEquals(0, service.poistaJonossaOlevat())

        assertEquals(listattu, versiot(1).single().suorittajanOID)
    }

    private fun odotaMitatointi(opiskeluoikeus: Oid) {
        koski
            .expect(requestTo("oppija"))
            .andExpect(method(HttpMethod.PUT))
            .andExpect(jsonPath("$.henkilö.oid").value(listattu.toString()))
            .andExpect(jsonPath("$.opiskeluoikeudet[0].oid").value(opiskeluoikeus.toString()))
            .andExpect(
                jsonPath(
                    "$.opiskeluoikeudet[0].tila.opiskeluoikeusjaksot[?(@.tila.koodiarvo == 'mitatoity')].alku",
                ).value(contains("2026-12-29")),
            ).andRespond(
                withSuccess(
                    """{"henkilö": {"oid": "$listattu"}, "opiskeluoikeudet": []}""",
                    MediaType.APPLICATION_JSON,
                ),
            )
    }

    private fun odotaHylkays(opiskeluoikeus: Oid) {
        koski
            .expect(requestTo("oppija"))
            .andExpect(jsonPath("$.opiskeluoikeudet[0].oid").value(opiskeluoikeus.toString()))
            .andRespond(withBadRequest().body("""[{"key": "badRequest", "message": "hylatty"}]"""))
    }

    private fun jonoon(oppijanumero: Oid) {
        jdbcTemplate.update(
            "INSERT INTO yki_oppijanumeron_poistopyynto (oppijanumero) VALUES (?)",
            oppijanumero.toString(),
        )
    }

    private fun virhe(oppijanumero: Oid): String? =
        jdbcTemplate.queryForObject(
            "SELECT virhe FROM yki_oppijanumeron_poistopyynto WHERE oppijanumero = ?",
            String::class.java,
            oppijanumero.toString(),
        )

    private fun tallenna(
        solkiId: Int,
        oppijanumero: Oid,
        koskiOpiskeluoikeus: Oid?,
        arviointitila: Arviointitila = Arviointitila.ARVIOITU,
    ) {
        val pohja = generateRandomYkiSuoritusEntity()
        val suoritus =
            pohja
                .copy(
                    id = null,
                    solkiId = solkiId,
                    lahdejarjestelmanTunnus = "yki.$solkiId",
                    suorittajanOID = oppijanumero,
                    tutkintopaiva = LocalDate.of(2020, 5, 1),
                    arviointipaiva = LocalDate.of(2020, 6, 1),
                    arviointitila = arviointitila,
                    lastModified = nyt.minusSeconds(86_400L - 60L * versiot(solkiId).size),
                    koskiOpiskeluoikeus = koskiOpiskeluoikeus,
                    koskiSiirtoKasitelty = koskiOpiskeluoikeus != null,
                ).also { it.ilmoitetutOsakokeet = pohja.ilmoitetutOsakokeet }
        suoritusRepository.save(suoritus, updateOnConflict = false, forceWrite = true)
    }

    private fun versiot(solkiId: Int): List<YkiSuoritusEntity> =
        jdbcTemplate
            .queryForList(
                "SELECT id FROM yki_suoritus WHERE solki_id = ? ORDER BY last_modified, id",
                Int::class.java,
                solkiId,
            ).map { suoritusRepository.findById(it!!)!! }

    private fun oid(arvo: String): Oid = Oid.parse(arvo).getOrThrow()
}
