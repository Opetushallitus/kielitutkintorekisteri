package fi.oph.kitu.yki.suoritukset

import arrow.core.Either
import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.TestTimeService
import fi.oph.kitu.VIRKAILIJAN_OID
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.dev.mockdata.generateRandomYkiSuoritusEntity
import fi.oph.kitu.koodisto.KoodistoService
import fi.oph.kitu.koodisto.KoodistopalveluRelaatio
import fi.oph.kitu.koski.KoskiClient
import fi.oph.kitu.koski.KoskiYkiRequestMapper
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oppijanumero.OppijanumeroService
import fi.oph.kitu.security.Authority
import fi.oph.kitu.security.cas.CasUserDetails
import fi.oph.kitu.tyhjennaYkiSuoritukset
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.yki.Sukupuoli
import org.hamcrest.Matchers.contains
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.http.HttpMethod
import org.springframework.http.MediaType
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken
import org.springframework.security.core.authority.SimpleGrantedAuthority
import org.springframework.security.core.context.SecurityContextHolder
import org.springframework.test.web.client.ExpectedCount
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
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiOppijanumeronVaihtoServiceTest(
    @param:Autowired private val suoritusRepository: YkiSuoritusRepository,
    @param:Autowired private val korjausRepository: YkiOppijanumeronKorjausRepository,
    @param:Autowired private val poistettuRepository: YkiPoistettuOppijanumeroRepository,
    @param:Autowired private val oppijanumeroService: OppijanumeroService,
    @param:Autowired private val koodistoService: KoodistoService,
    @param:Autowired private val koskiYkiRequestMapper: KoskiYkiRequestMapper,
    @param:Autowired private val auditLogger: AuditLogger,
    @param:Autowired private val timeService: TestTimeService,
    @param:Autowired private val transactionTemplate: TransactionTemplate,
    @param:Autowired private val jdbcTemplate: JdbcTemplate,
    @param:Autowired private val restClientBuilder: RestClient.Builder,
) {
    private val vaara = oid("1.2.246.562.24.11111111111")
    private val oikea = oid("1.2.246.562.24.74064782358")
    private val opiskeluoikeus = oid("1.2.246.562.15.50209741037")
    private val nyt = Instant.parse("2026-12-18T10:00:00Z")

    private lateinit var koski: MockRestServiceServer
    private lateinit var service: YkiOppijanumeronVaihtoService

    @BeforeEach
    fun alusta() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        timeService.fixClock(nyt)
        kirjauduVirkailijana()
        koski = MockRestServiceServer.bindTo(restClientBuilder).build()
        service = palvelu(koodistoService)
    }

    private fun palvelu(koodisto: KoodistoService) =
        YkiOppijanumeronVaihtoService(
            suoritusRepository,
            korjausRepository,
            poistettuRepository,
            oppijanumeroService,
            koodisto,
            KoskiClient(restClientBuilder.build()),
            koskiYkiRequestMapper,
            auditLogger,
            timeService,
            transactionTemplate,
        )

    private fun koodisto(rinnasteiset: (String) -> List<KoodistopalveluRelaatio>) =
        object : KoodistoService {
            override fun getKoodiviitteet(koodistoUri: String) = koodistoService.getKoodiviitteet(koodistoUri)

            override fun getRinnasteisetKoodit(koodiUri: String) = rinnasteiset(koodiUri)
        }

    @AfterEach
    fun siivoa() {
        timeService.resetClock()
        SecurityContextHolder.clearContext()
    }

    @Test
    fun `siirretty opiskeluoikeus mitatoidaan ja uusi versio jaa siirtojonoon`() {
        val suoritus = tallenna(vaara, opiskeluoikeus, LocalDate.of(2025, 5, 1))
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

        val uusiId = service.vaihda(suoritus, oikea.toString(), oikea.toString()).getOrThrow()

        koski.verify()
        val (vanha, uusi) = versiot(suoritus.solkiId)
        assertNull(vanha.koskiOpiskeluoikeus)
        assertEquals(nyt, vanha.koskiMitatoity)
        assertEquals(vaara, vanha.suorittajanOID)
        assertEquals(uusiId, uusi.id)
        assertEquals(oikea, uusi.suorittajanOID)
        assertEquals("Vesala-Testi", uusi.sukunimi)
        assertEquals("Fanni Testi", uusi.etunimet)
        assertEquals("010100A9846", uusi.hetu)
        assertEquals(Sukupuoli.N, uusi.sukupuoli)
        assertEquals("FIN", uusi.kansalaisuus)
        assertNull(uusi.koskiOpiskeluoikeus)
        assertNull(uusi.koskiMitatoity)
        assertEquals(nyt, uusi.lastModified)
        assertTrue(suoritusRepository.findKoskeenLahettamattomatSuoritukset().any { it.id == uusiId })

        val korjaus = assertNotNull(korjausRepository.find(suoritus.solkiId))
        assertEquals(vaara, korjaus.alkuperainenOid)
        assertEquals(oikea, korjaus.korjattuOid)
        assertEquals(VIRKAILIJAN_OID, korjaus.korjaajaOid.toString())
        assertEquals(Sukupuoli.N, korjaus.sukupuoli)
        assertEquals("FIN", korjaus.kansalaisuus)
    }

    @Test
    fun `kansalaisuus on tuntematon, kun oppijanumerorekisterin maalle ei ole vastinetta`() {
        val suoritus = tallenna(vaara, null, LocalDate.of(2025, 5, 1))

        val esikatselu = palvelu(koodisto { emptyList() }).esikatsele(suoritus, oikea.toString()).getOrThrow()

        assertEquals("XXX", esikatselu.kansalaisuus)
        assertEquals(Sukupuoli.N, esikatselu.sukupuoli)
    }

    @Test
    fun `koodistopalvelun virhe estaa vaihdon`() {
        val suoritus = tallenna(vaara, null, LocalDate.of(2025, 5, 1))
        val rikki = palvelu(koodisto { throw IllegalStateException("koodisto ei vastaa") })

        assertIs<Either.Left<OppijanumeronVaihtoVirhe.KoodistoVirhe>>(
            rikki.vaihda(suoritus, oikea.toString(), oikea.toString()),
        )
        assertEquals(1, versiot(suoritus.solkiId).size)
    }

    @Test
    fun `siirtamattoman suorituksen vaihto ei kutsu KOSKI-jarjestelmaa`() {
        val suoritus = tallenna(vaara, null, LocalDate.of(2026, 3, 1))
        koski.expect(ExpectedCount.never(), requestTo("oppija"))

        service.vaihda(suoritus, oikea.toString(), oikea.toString()).getOrThrow()

        koski.verify()
        val (vanha, uusi) = versiot(suoritus.solkiId)
        assertNull(vanha.koskiMitatoity)
        assertEquals(oikea, uusi.suorittajanOID)
        assertNull(uusi.hetu)
    }

    @Test
    fun `KOSKI-jarjestelman hylkays ei muuta mitaan`() {
        val suoritus = tallenna(vaara, opiskeluoikeus, LocalDate.of(2025, 5, 1))
        koski
            .expect(requestTo("oppija"))
            .andRespond(withBadRequest().body("""[{"key": "badRequest", "message": "hylatty"}]"""))

        val tulos = service.vaihda(suoritus, oikea.toString(), oikea.toString())

        assertIs<Either.Left<OppijanumeronVaihtoVirhe.KoskiHylkasi>>(tulos)
        val versio = versiot(suoritus.solkiId).single()
        assertEquals(vaara, versio.suorittajanOID)
        assertEquals(opiskeluoikeus, versio.koskiOpiskeluoikeus)
        assertNull(korjausRepository.find(suoritus.solkiId))
    }

    @Test
    fun `esikatselu kertoo mitatoitavan opiskeluoikeuden ja oppijanumerorekisterin tiedot`() {
        val suoritus = tallenna(vaara, opiskeluoikeus, LocalDate.of(2025, 5, 1))

        val esikatselu = service.esikatsele(suoritus, " $oikea ").getOrThrow()

        assertEquals(oikea, esikatselu.uusiOid)
        assertEquals(opiskeluoikeus, esikatselu.mitatoitavaOpiskeluoikeus)
        assertEquals("Vesala-Testi", esikatselu.sukunimi)
    }

    @Test
    fun `esikatselu tallentaa master-oppijanumeron`() {
        val suoritus = tallenna(vaara, null, LocalDate.of(2025, 5, 1))

        val esikatselu = service.esikatsele(suoritus, "1.2.246.562.24.00000000177").getOrThrow()

        assertEquals(oid("1.2.246.562.24.00000000177"), esikatselu.syotettyOid)
        assertEquals(oid("1.2.246.562.24.67409348034"), esikatselu.uusiOid)
    }

    @Test
    fun `virheelliset syotteet`() {
        val suoritus = tallenna(oikea, null, LocalDate.of(2025, 5, 1))

        assertIs<Either.Left<OppijanumeronVaihtoVirhe.VirheellinenOppijanumero>>(service.esikatsele(suoritus, "abc"))
        assertIs<Either.Left<OppijanumeronVaihtoVirhe.VirheellinenOppijanumero>>(
            service.esikatsele(suoritus, "1.2.246.562.10.14893989377"),
        )
        assertIs<Either.Left<OppijanumeronVaihtoVirhe.SamaOppijanumero>>(service.esikatsele(suoritus, oikea.toString()))
        assertIs<Either.Left<OppijanumeronVaihtoVirhe.OnrEiLoydy>>(
            service.esikatsele(suoritus, "1.2.246.562.24.99999999990"),
        )
        assertIs<Either.Left<OppijanumeronVaihtoVirhe.OnrEiLoydy>>(
            service.esikatsele(suoritus, "1.2.246.562.98.99999999990"),
        )
        assertIs<Either.Left<OppijanumeronVaihtoVirhe.EiYksiloity>>(
            service.esikatsele(suoritus, "1.2.246.562.24.10691606777"),
        )
    }

    @Test
    fun `vanhaa versiota ei voi vaihtaa`() {
        val vanha = tallenna(vaara, null, LocalDate.of(2025, 5, 1))
        tallenna(vaara, null, LocalDate.of(2025, 5, 1), vanha.copy(email = "uusi@example.com"))
        val vanhaTallennettu = versiot(vanha.solkiId).first()

        assertIs<Either.Left<OppijanumeronVaihtoVirhe.EiViimeisinVersio>>(
            service.esikatsele(vanhaTallennettu, oikea.toString()),
        )
        assertIs<Either.Left<OppijanumeronVaihtoVirhe.MuuttunutSamanaikaisesti>>(
            service.vaihda(vanhaTallennettu, oikea.toString(), oikea.toString()),
        )
    }

    @Test
    fun `vahvistettu oppijanumero ei vastaa esikatselua`() {
        val suoritus = tallenna(vaara, null, LocalDate.of(2025, 5, 1))

        val tulos = service.vaihda(suoritus, "1.2.246.562.24.00000000177", "1.2.246.562.24.00000000177")

        assertIs<Either.Left<OppijanumeronVaihtoVirhe.MuuttunutSamanaikaisesti>>(tulos)
        assertEquals(1, versiot(suoritus.solkiId).size)
    }

    @Test
    fun `toinen vaihto sailyttaa alkuperaisen oppijanumeron`() {
        val suoritus = tallenna(vaara, null, LocalDate.of(2025, 5, 1))
        val ensimmainen = service.vaihda(suoritus, oikea.toString(), oikea.toString()).getOrThrow()
        val toinenOid = oid("1.2.246.562.24.59267607404")

        service
            .vaihda(suoritusRepository.findById(ensimmainen)!!, toinenOid.toString(), toinenOid.toString())
            .getOrThrow()

        val korjaus = assertNotNull(korjausRepository.find(suoritus.solkiId))
        assertEquals(vaara, korjaus.alkuperainenOid)
        assertEquals(toinenOid, korjaus.korjattuOid)
        assertEquals("Kivinen-Testi", korjaus.sukunimi)
    }

    @Test
    fun `poistetun oppijanumeron tilalle vaihdettu kestaa Solkin lahetyksen poistetulla oppijanumerolla`() {
        val suoritus = tallenna(vaara, null, LocalDate.of(2025, 5, 1))
        val tyhjennetty = poistaOppijanumero(suoritus, vaara)

        service.vaihda(tyhjennetty, oikea.toString(), oikea.toString()).getOrThrow()

        val korjaus = assertNotNull(korjausRepository.find(suoritus.solkiId))
        assertEquals(vaara, korjaus.alkuperainenOid)
        val saapuva = poistettuRepository.ilmanPoistettuaOppijanumeroa(korjaus.sovella(suoritus))
        assertEquals(oikea, saapuva.suorittajanOID)
    }

    @Test
    fun `poistetun oppijanumeron voi vahvistaa oikeaksi`() {
        val suoritus = tallenna(oikea, null, LocalDate.of(2025, 5, 1))
        val tyhjennetty = poistaOppijanumero(suoritus, oikea)

        service.vaihda(tyhjennetty, oikea.toString(), oikea.toString()).getOrThrow()

        assertEquals(oikea, poistettuRepository.ilmanPoistettuaOppijanumeroa(suoritus).suorittajanOID)
    }

    @Test
    fun `korjaus sovelletaan vain alkuperaisella oppijanumerolla saapuvaan suoritukseen`() {
        val suoritus = tallenna(vaara, null, LocalDate.of(2025, 5, 1))
        service.vaihda(suoritus, oikea.toString(), oikea.toString()).getOrThrow()
        val korjaus = korjausRepository.find(suoritus.solkiId)!!
        val kolmas = oid("1.2.246.562.24.59267607404")

        val korjattu = korjaus.sovella(suoritus)
        val ohitettu = korjaus.sovella(suoritus.copy(suorittajanOID = kolmas))

        assertEquals(oikea, korjattu.suorittajanOID)
        assertEquals("Vesala-Testi", korjattu.sukunimi)
        assertEquals(Sukupuoli.N, korjattu.sukupuoli)
        assertEquals("FIN", korjattu.kansalaisuus)
        assertEquals(kolmas, ohitettu.suorittajanOID)
        assertEquals(suoritus.sukunimi, ohitettu.sukunimi)
    }

    private fun poistaOppijanumero(
        suoritus: YkiSuoritusEntity,
        oppijanumero: Oid,
    ): YkiSuoritusEntity {
        suoritusRepository.poistaOppijanumero(suoritus.solkiId, oppijanumero)
        poistettuRepository.tallennaPoistettu(suoritus.solkiId, oppijanumero, nyt)
        return versiot(suoritus.solkiId).last()
    }

    private fun tallenna(
        oppijanumero: Oid,
        koskiOpiskeluoikeus: Oid?,
        tutkintopaiva: LocalDate,
        pohja: YkiSuoritusEntity = generateRandomYkiSuoritusEntity(),
    ): YkiSuoritusEntity {
        val suoritus =
            pohja
                .copy(
                    id = null,
                    suorittajanOID = oppijanumero,
                    tutkintopaiva = tutkintopaiva,
                    hetu = "010190-123A",
                    sukupuoli = Sukupuoli.M,
                    kansalaisuus = "EST",
                    lastModified = nyt.minusSeconds(86_400L - 60L * versiot(pohja.solkiId).size),
                    koskiOpiskeluoikeus = koskiOpiskeluoikeus,
                    koskiSiirtoKasitelty = koskiOpiskeluoikeus != null,
                ).also { it.ilmoitetutOsakokeet = pohja.ilmoitetutOsakokeet }
        val id = suoritusRepository.save(suoritus, updateOnConflict = false, forceWrite = true)!!
        return suoritusRepository.findById(id)!!
    }

    private fun versiot(solkiId: Int): List<YkiSuoritusEntity> =
        jdbcTemplate
            .queryForList(
                "SELECT id FROM yki_suoritus WHERE solki_id = ? ORDER BY last_modified, id",
                Int::class.java,
                solkiId,
            ).map { suoritusRepository.findById(it!!)!! }

    private fun kirjauduVirkailijana() {
        val principal =
            CasUserDetails(
                name = "test-virkailija",
                oid = oid(VIRKAILIJAN_OID),
                strongAuth = false,
                kayttajaTyyppi = "VIRKAILIJA",
                asiointikieli = null,
                authorities = listOf(SimpleGrantedAuthority(Authority.VIRKAILIJA.role())),
            )
        SecurityContextHolder.getContext().authentication =
            UsernamePasswordAuthenticationToken(principal, null, principal.authorities)
    }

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

    private fun oid(arvo: String): Oid = Oid.parse(arvo).getOrThrow()
}
