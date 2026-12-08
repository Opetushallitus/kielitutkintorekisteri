package fi.oph.kitu.yki.arvioijat.hakemus

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.TestTimeService
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.tyhjennaArvioijahakemukset
import fi.oph.kitu.yki.Tutkintokieli
import fi.oph.kitu.yki.Tutkintotaso
import fi.oph.kitu.yki.arvioijat.TallennaArvioija
import fi.oph.kitu.yki.arvioijat.YkiArvioijaRepository
import fi.oph.kitu.yki.arvioijat.YkiArvioijaService
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTestidata.HETKI
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTestidata.MYOHEMMIN
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTestidata.OSOITTEETON_OID
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTestidata.PETRO_OID
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTestidata.TANAAN
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTestidata.TUNTEMATON_OID
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTestidata.YKSILOIMATON_OID
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTestidata.lomake
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTestidata.oid
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTestidata.siirtoHakemus
import fi.oph.kitu.yki.arvioijat.solki.SolkiArvioijaException
import fi.oph.kitu.yki.arvioijat.solki.SolkiArvioijaRequest
import fi.oph.kitu.yki.arvioijat.solki.SolkiKoulutettavaClient
import org.junit.jupiter.api.BeforeEach
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import java.time.Instant
import java.time.ZoneOffset
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull

@SpringBootTest
@Import(DBContainerConfiguration::class)
class KoulutettavienLahetysServiceTest(
    @param:Autowired private val repository: KoulutettavaRepository,
    @param:Autowired private val tarkistettavaRepository: ArvioijahakemusTarkistettavaRepository,
    @param:Autowired private val jdbcTemplate: JdbcTemplate,
    @param:Autowired private val arvioijaRepository: YkiArvioijaRepository,
    @param:Autowired private val arvioijaService: YkiArvioijaService,
    @param:Autowired private val auditLogger: AuditLogger,
) {
    private val ataru = FakeAtaruClient()
    private val solki = FakeSolki()

    private class FakeSolki : SolkiKoulutettavaClient {
        val lahetetyt = mutableListOf<SolkiArvioijaRequest>()
        var epaonnistuu = false

        override fun laheta(request: SolkiArvioijaRequest): Either<SolkiArvioijaException, String?> {
            lahetetyt += request
            return if (epaonnistuu) SolkiArvioijaException.NullResponse(request.arvioijaOid).left() else null.right()
        }
    }

    @BeforeEach
    fun setup() {
        jdbcTemplate.tyhjennaArvioijahakemukset()
        arvioijaRepository.deleteAll()
        ataru.tyhjenna()
        solki.lahetetyt.clear()
        solki.epaonnistuu = false
    }

    private fun laheta(
        timeService: TestTimeService,
        kello: Instant = HETKI,
    ): Koulutettavayhteenveto =
        timeService.runWithFixedClock(kello) {
            KoulutettavienLahetysService(
                ataru,
                lomake,
                repository,
                arvioijaService,
                solki,
                timeService,
                auditLogger,
            ).laheta()
        }

    private fun rivit() = repository.haeKaikki().associateBy { it.hakemusOid }

    @Test
    fun `kasittelyssa oleva hakija lahetetaan koulutettavana eika hanta tuoda rekisteriin`(
        @Autowired timeService: TestTimeService,
    ) {
        ataru.hakemukset =
            listOf(
                siirtoHakemus(
                    "h1",
                    PETRO_OID,
                    """{"kielet_0":"0","tasot_0":"0","tasot_1":"1","email":"hakemus@oph.fi"}""",
                ),
            )

        assertEquals(Koulutettavayhteenveto(lahetetty = 1), laheta(timeService))

        assertEquals(listOf(ArvioijahakemusKriteeri.koulutettavienTilat), ataru.listaustilat)
        val sanoma = solki.lahetetyt.single()
        assertEquals(PETRO_OID, sanoma.arvioijaOid)
        assertEquals(SolkiArvioijaRequest.Tila.KOULUTETTAVA, sanoma.tila)
        assertEquals(HETKI.atOffset(ZoneOffset.UTC), sanoma.versio)
        assertEquals("Kivinen-Testi", sanoma.sukunimi)
        assertEquals("Petro Testi", sanoma.etunimet)
        assertEquals("hakemus@oph.fi", sanoma.sahkopostiosoite)
        assertNull(sanoma.ensimmainenRekisterointipaiva)
        assertEquals(
            listOf(
                SolkiArvioijaRequest.Arviointikausi(
                    id = null,
                    alkupaiva = null,
                    paattymispaiva = null,
                    jatkorekisterointi = false,
                    arviointioikeudet =
                        listOf(
                            SolkiArvioijaRequest.Arviointioikeus(
                                id = null,
                                kieli = Tutkintokieli.FIN,
                                tasot = listOf(Tutkintotaso.PT, Tutkintotaso.KT),
                            ),
                        ),
                ),
            ),
            sanoma.arviointikaudet,
        )

        val rivi = rivit().getValue("h1")
        assertEquals(PETRO_OID, rivi.arvioijaOid)
        assertEquals(HETKI.atOffset(ZoneOffset.UTC).toInstant(), rivi.lahetetty?.toInstant())
        assertNotNull(rivi.tiiviste)
        assertNull(rivi.lahetysvirhe)
        assertNull(arvioijaRepository.findByArvioijaOid(oid(PETRO_OID)))
        assertEquals(emptyList(), tarkistettavaRepository.haeKaikki())
    }

    @Test
    fun `muuttumatonta hakijaa ei laheteta uudelleen mutta muuttunut lahetetaan`(
        @Autowired timeService: TestTimeService,
    ) {
        ataru.hakemukset = listOf(siirtoHakemus("h1", PETRO_OID, """{"kielet_0":"0","tasot_0":"0","tasot_1":"1"}"""))
        laheta(timeService)

        assertEquals(Koulutettavayhteenveto(eiMuutosta = 1), laheta(timeService, MYOHEMMIN))
        assertEquals(1, solki.lahetetyt.size)

        ataru.hakemukset = listOf(siirtoHakemus("h1", PETRO_OID, """{"kielet_0":"0","tasot_2":"2"}"""))

        assertEquals(Koulutettavayhteenveto(lahetetty = 1), laheta(timeService, MYOHEMMIN))
        assertEquals(
            listOf(Tutkintotaso.YT),
            solki.lahetetyt
                .last()
                .arviointikaudet
                .single()
                .arviointioikeudet
                .single()
                .tasot,
        )
        assertEquals(MYOHEMMIN, rivit().getValue("h1").lahetetty?.toInstant())
    }

    @Test
    fun `epaonnistunut lahetys kirjataan kaataa ajon ja yritetaan seuraavalla ajolla uudelleen`(
        @Autowired timeService: TestTimeService,
    ) {
        ataru.hakemukset =
            listOf(siirtoHakemus("h1", PETRO_OID), siirtoHakemus("h2", OSOITTEETON_OID))
        solki.epaonnistuu = true

        assertFailsWith<IllegalStateException> { laheta(timeService) }

        assertEquals(2, solki.lahetetyt.size, "yksi epaonnistuminen ei pysayta muita")
        val virherivi = rivit().getValue("h1")
        assertNotNull(virherivi.lahetysvirhe)
        assertNull(virherivi.lahetetty)
        assertNull(virherivi.tiiviste)

        solki.epaonnistuu = false

        assertEquals(Koulutettavayhteenveto(lahetetty = 2), laheta(timeService, MYOHEMMIN))
        assertNull(rivit().getValue("h1").lahetysvirhe)
    }

    @Test
    fun `rekisterissa jo olevaa arvioijaa ei laheteta koulutettavana`(
        @Autowired timeService: TestTimeService,
    ) {
        arvioijaService
            .luoArvioija(
                TallennaArvioija(
                    arvioijaOid = oid(PETRO_OID),
                    sukunimi = "Kivinen-Testi",
                    etunimet = "Petro Testi",
                    sahkopostiosoite = null,
                    puhelinnumero = null,
                    katuosoite = "Katu 1",
                    postinumero = "00100",
                    postitoimipaikka = "HELSINKI",
                    kaudenAlkupaiva = TANAAN,
                    ashaNumero = "OPH-1-2026",
                    arviointioikeudet =
                        listOf(TallennaArvioija.Arviointioikeus(Tutkintokieli.FIN, setOf(Tutkintotaso.PT))),
                ),
                tekija = null,
            ).onLeft { error("Arvioijan luonti epaonnistui: $it") }
        ataru.hakemukset = listOf(siirtoHakemus("h1", PETRO_OID))

        assertEquals(Koulutettavayhteenveto(joRekisterissa = 1), laheta(timeService))

        assertEquals(emptyList(), solki.lahetetyt)
        assertEquals(emptyMap(), rivit())
    }

    @Test
    fun `yksiloimaton hakija odottaa eika kaada ajoa mutta tuntematon henkilo kaataa`(
        @Autowired timeService: TestTimeService,
    ) {
        ataru.hakemukset = listOf(siirtoHakemus("h1", YKSILOIMATON_OID))

        assertEquals(Koulutettavayhteenveto(odottaaYksilointia = 1), laheta(timeService))

        ataru.hakemukset = listOf(siirtoHakemus("h2", TUNTEMATON_OID))

        assertFailsWith<IllegalStateException> { laheta(timeService) }
        assertEquals(emptyList(), solki.lahetetyt)
    }

    @Test
    fun `kartoittumaton hakemus kaataa ajon mutta muut lahetetaan`(
        @Autowired timeService: TestTimeService,
    ) {
        ataru.hakemukset =
            listOf(siirtoHakemus("h1", PETRO_OID, """{"kielet_11":"11"}"""), siirtoHakemus("h2", OSOITTEETON_OID))

        assertFailsWith<IllegalStateException> { laheta(timeService) }

        assertEquals(listOf(OSOITTEETON_OID), solki.lahetetyt.map { it.arvioijaOid })
        assertEquals(setOf("h2"), rivit().keys)
    }

    @Test
    fun `listaukselta poistuneen hakemuksen rivi poistetaan mutta tyhja listaus ei poista mitaan`(
        @Autowired timeService: TestTimeService,
    ) {
        ataru.hakemukset = listOf(siirtoHakemus("h1", PETRO_OID), siirtoHakemus("h2", OSOITTEETON_OID))
        laheta(timeService)

        ataru.hakemukset = emptyList()
        assertEquals(Koulutettavayhteenveto(), laheta(timeService, MYOHEMMIN))
        assertEquals(setOf("h1", "h2"), rivit().keys)

        ataru.hakemukset = listOf(siirtoHakemus("h2", OSOITTEETON_OID))
        assertEquals(Koulutettavayhteenveto(eiMuutosta = 1), laheta(timeService, MYOHEMMIN))
        assertEquals(setOf("h2"), rivit().keys)
    }
}
