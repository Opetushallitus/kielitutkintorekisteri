package fi.oph.kitu.yki

import arrow.core.Either
import arrow.core.left
import arrow.core.right
import fi.oph.kitu.DBContainerConfiguration
import fi.oph.kitu.TestTimeService
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.dev.mockdata.generateRandomYkiSuoritusEntity
import fi.oph.kitu.dev.mockdata.toInstant
import fi.oph.kitu.html.table.ColumnTag
import fi.oph.kitu.html.table.DisplayTableColumn
import fi.oph.kitu.html.table.DisplayTableCsvRenderer
import fi.oph.kitu.i18n.UiText
import fi.oph.kitu.isBadRequest
import fi.oph.kitu.isOk
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oppijanumero.OppijanumeroException
import fi.oph.kitu.oppijanumero.OppijanumeroService
import fi.oph.kitu.oppijanumero.OppijanumerorekisteriHenkilo
import fi.oph.kitu.tiedontuontischema.Henkilo
import fi.oph.kitu.tiedontuontischema.Henkilosuoritus
import fi.oph.kitu.tiedontuontischema.Lahdejarjestelma
import fi.oph.kitu.tiedontuontischema.LahdejarjestelmanTunniste
import fi.oph.kitu.tiedontuontischema.YkiJarjestaja
import fi.oph.kitu.tiedontuontischema.YkiOsa
import fi.oph.kitu.tiedontuontischema.YkiSuoritus
import fi.oph.kitu.tiedontuontischema.YkiTarkastusarviointi
import fi.oph.kitu.tyhjennaYkiSuoritukset
import fi.oph.kitu.util.defaultObjectMapper
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.yki.arvioijat.YkiArvioija
import fi.oph.kitu.yki.arvioijat.YkiArvioijaTila
import fi.oph.kitu.yki.arvioijat.YkiArviointioikeus
import fi.oph.kitu.yki.arvioijat.arvioija
import fi.oph.kitu.yki.arvioijat.arvioijaOid
import fi.oph.kitu.yki.suoritukset.Todistuskieli
import fi.oph.kitu.yki.suoritukset.YkiSuoritusAikaryhmittely
import fi.oph.kitu.yki.suoritukset.YkiSuoritusColumn
import fi.oph.kitu.yki.suoritukset.YkiSuoritusEntity
import fi.oph.kitu.yki.suoritukset.YkiSuoritusRepository
import fi.oph.kitu.yki.suoritukset.YkiSuoritusTilastoColumn
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.assertThrows
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.core.io.ClassPathResource
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.mock.web.MockHttpServletResponse
import org.springframework.mock.web.MockHttpSession
import org.springframework.security.test.web.reactive.server.SecurityMockServerConfigurers.springSecurity
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.MockMvcResultMatchersDsl
import org.springframework.test.web.servlet.post
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import org.springframework.web.context.WebApplicationContext
import org.testcontainers.postgresql.PostgreSQLContainer
import tools.jackson.databind.JsonNode
import java.io.ByteArrayOutputStream
import java.time.Instant
import java.time.LocalDate
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull

@SpringBootTest
@Import(DBContainerConfiguration::class)
class YkiApiControllerTest(
    @param:Autowired val timeService: TestTimeService,
    @param:Autowired val suoritusRepository: YkiSuoritusRepository,
    @param:Autowired private val jdbcTemplate: JdbcTemplate,
    @param:Autowired val ykiApiController: YkiApiController,
    @param:Autowired private val auditLogger: AuditLogger,
    @param:Autowired private val oppijanumeroService: OppijanumeroService,
) {
    @Autowired
    private lateinit var context: WebApplicationContext

    @Autowired private var postgres: PostgreSQLContainer? = null
    private var mockMvc: MockMvc? = null

    @BeforeEach
    fun setup() {
        mockMvc =
            MockMvcBuilders
                .webAppContextSetup(context)
                .apply { springSecurity() }
                .build()
    }

    @Test
    fun `Validin yki-suorituksen tallennus rajapinnan kautta onnistuu`() {
        val suoritus =
            Henkilosuoritus(
                henkilo =
                    Henkilo(
                        oid = Oid.parse("1.2.246.562.24.20281155246").getOrThrow(),
                        etunimet = "Ranja Testi",
                        sukunimi = "Öhman-Testi",
                        hetu = "010180-9026",
                        sukupuoli = Sukupuoli.N,
                        kansalaisuus = "EST",
                        katuosoite = "Testikuja 5",
                        postinumero = "40100",
                        postitoimipaikka = "Testilä",
                        email = "testi@testi.fi",
                    ),
                suoritus =
                    YkiSuoritus(
                        tutkintotaso = Tutkintotaso.YT,
                        kieli = Tutkintokieli.FIN,
                        todistuskieli = Todistuskieli.FIN,
                        jarjestaja =
                            YkiJarjestaja(
                                oid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
                                nimi = "Jyväskylän yliopisto, Soveltavan kielentutkimuksen keskus",
                            ),
                        tutkintopaiva = LocalDate.of(2024, 9, 1),
                        arviointipaiva = LocalDate.of(2024, 12, 13),
                        arviointitila = Arviointitila.TARKISTUSARVIOITU,
                        osat =
                            listOf(
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puhuminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puheenYmmartaminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.kirjoittaminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.tekstinYmmartaminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.rakenteetJaSanasto,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.yleisarvosana,
                                    arvosana = 5,
                                ),
                            ),
                        tarkistusarviointi =
                            YkiTarkastusarviointi(
                                saapumispaiva = LocalDate.of(2024, 12, 14),
                                kasittelypaiva = LocalDate.of(2024, 12, 14),
                                asiatunnus = "OPH-5000-1234",
                                tarkistusarvioidutOsakokeet = listOf(TutkinnonOsa.puhuminen),
                                arvosanaMuuttui = listOf(TutkinnonOsa.puhuminen),
                                perustelu =
                                    "Suorituksesta jäänyt viimeinen tehtävä arvioimatta. Arvioinnin jälkeen puhumisen taitotasoa 6.",
                            ),
                        lahdejarjestelmanId =
                            LahdejarjestelmanTunniste(
                                id = "183424",
                                lahde = Lahdejarjestelma.Solki,
                            ),
                    ),
            )

        postSuoritus(suoritus) {
            isOk()
        }
    }

    @Test
    fun `Validin yki-suorituksen tallennus rajapinnan kautta onnistuu 2026 alkaen, kunhan hetun jättää pois`() {
        val suoritus =
            Henkilosuoritus(
                henkilo =
                    Henkilo(
                        oid = Oid.parse("1.2.246.562.24.20281155246").getOrThrow(),
                        etunimet = "Ranja Testi",
                        sukunimi = "Öhman-Testi",
                        hetu = null,
                        sukupuoli = Sukupuoli.N,
                        kansalaisuus = "EST",
                        katuosoite = "Testikuja 5",
                        postinumero = "40100",
                        postitoimipaikka = "Testilä",
                        email = "testi@testi.fi",
                    ),
                suoritus =
                    YkiSuoritus(
                        tutkintotaso = Tutkintotaso.YT,
                        kieli = Tutkintokieli.FIN,
                        todistuskieli = Todistuskieli.FIN,
                        jarjestaja =
                            YkiJarjestaja(
                                oid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
                                nimi = "Jyväskylän yliopisto, Soveltavan kielentutkimuksen keskus",
                            ),
                        tutkintopaiva = LocalDate.of(2026, 9, 1),
                        arviointipaiva = LocalDate.of(2026, 12, 13),
                        arviointitila = Arviointitila.TARKISTUSARVIOITU,
                        osat =
                            listOf(
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puhuminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puheenYmmartaminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.kirjoittaminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.tekstinYmmartaminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.rakenteetJaSanasto,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.yleisarvosana,
                                    arvosana = 5,
                                ),
                            ),
                        tarkistusarviointi =
                            YkiTarkastusarviointi(
                                saapumispaiva = LocalDate.of(2024, 12, 14),
                                kasittelypaiva = LocalDate.of(2024, 12, 14),
                                asiatunnus = "OPH-5000-1234",
                                tarkistusarvioidutOsakokeet = listOf(TutkinnonOsa.puhuminen),
                                arvosanaMuuttui = listOf(TutkinnonOsa.puhuminen),
                                perustelu =
                                    "Suorituksesta jäänyt viimeinen tehtävä arvioimatta. Arvioinnin jälkeen puhumisen taitotasoa 6.",
                            ),
                        lahdejarjestelmanId =
                            LahdejarjestelmanTunniste(
                                id = "183424",
                                lahde = Lahdejarjestelma.Solki,
                            ),
                    ),
            )

        postSuoritus(suoritus) {
            isOk()
        }
    }

    @Test
    fun `Suoritus vanhentuneella kielikoodilla palauttaa virheen`() {
        val suoritus =
            Henkilosuoritus(
                henkilo =
                    Henkilo(
                        oid = Oid.parse("1.2.246.562.24.20281155246").getOrThrow(),
                        etunimet = "Ranja Testi",
                        sukunimi = "Öhman-Testi",
                        hetu = null,
                        sukupuoli = Sukupuoli.N,
                        kansalaisuus = "EST",
                        katuosoite = "Testikuja 5",
                        postinumero = "40100",
                        postitoimipaikka = "Testilä",
                        email = "testi@testi.fi",
                    ),
                suoritus =
                    YkiSuoritus(
                        tutkintotaso = Tutkintotaso.YT,
                        kieli = Tutkintokieli.ENG11,
                        todistuskieli = Todistuskieli.FIN,
                        jarjestaja =
                            YkiJarjestaja(
                                oid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
                                nimi = "Jyväskylän yliopisto, Soveltavan kielentutkimuksen keskus",
                            ),
                        tutkintopaiva = LocalDate.of(2026, 9, 1),
                        arviointipaiva = LocalDate.of(2026, 12, 13),
                        arviointitila = Arviointitila.TARKISTUSARVIOITU,
                        osat =
                            listOf(
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puhuminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puheenYmmartaminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.kirjoittaminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.tekstinYmmartaminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.rakenteetJaSanasto,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.yleisarvosana,
                                    arvosana = 5,
                                ),
                            ),
                        tarkistusarviointi =
                            YkiTarkastusarviointi(
                                saapumispaiva = LocalDate.of(2024, 12, 14),
                                kasittelypaiva = LocalDate.of(2024, 12, 14),
                                asiatunnus = "OPH-5000-1234",
                                tarkistusarvioidutOsakokeet = listOf(TutkinnonOsa.puhuminen),
                                arvosanaMuuttui = listOf(TutkinnonOsa.puhuminen),
                                perustelu =
                                    "Suorituksesta jäänyt viimeinen tehtävä arvioimatta. Arvioinnin jälkeen puhumisen taitotasoa 6.",
                            ),
                        lahdejarjestelmanId =
                            LahdejarjestelmanTunniste(
                                id = "183424",
                                lahde = Lahdejarjestelma.Solki,
                            ),
                    ),
            )

        postSuoritus(suoritus) {
            isBadRequest("suoritus.kieli: Käytöstä poistuneita kielikoodeja (SWE10, ENG11, ENG12) ei voi käyttää")
        }
    }

    @Test
    fun `YKI-suoritus virheellisellä OIDilla palauttaa virheen`() {
        val data =
            defaultObjectMapper
                .readValue(
                    ClassPathResource("./yki-suoritus-invalid-oid-example.json").file,
                    JsonNode::class.java,
                ).toString()

        post("/yki/api/suoritus", data) {
            isBadRequest(
                "JSON parse error: Cannot construct instance of `fi.oph.kitu.oid.Oid`, problem: Improperly formatted Object Identifier String - 123",
            )
        }
    }

    /**
     * Oppijanumeroton suoritus saa olla kannassa SQL-migraatioilla siirretyn historiadatan vuoksi, mutta sita ei saa
     * voida syottaa rajapinnasta. Esto on tyyppitasolla: Henkilo.oid on ei-nullable ilman
     * default-arvoa. Tama testi kiinnittaa sen, jottei takuu katoa vahingossa.
     */
    @Test
    fun `YKI-suoritus ilman oppijanumeroa palauttaa virheen`() {
        val data =
            defaultObjectMapper
                .readValue(
                    ClassPathResource("./yki-suoritus-missing-oid-example.json").file,
                    JsonNode::class.java,
                ).toString()

        post("/yki/api/suoritus", data) {
            isBadRequest(
                "JSON parse error: Instantiation of [simple type, class fi.oph.kitu.tiedontuontischema.Henkilo] " +
                    "value failed for JSON property oid due to missing (therefore NULL) value for creator " +
                    "parameter oid which is a non-nullable type",
            )
        }
    }

    @Test
    fun `YKI-suoritus puuttuvilla etunimillä palauttaa virheen`() {
        val data =
            defaultObjectMapper
                .readValue(
                    ClassPathResource("./yki-suoritus-missing-firstnames-example.json").file,
                    JsonNode::class.java,
                ).toString()

        post("/yki/api/suoritus", data) {
            isBadRequest(
                "Etunimet puuttuu",
            )
        }
    }

    @Test
    fun `Suoritus muuttuneilla arvosanoilla, joita ei oltu tarkistettavana, palauttaa virheen`() {
        val data =
            defaultObjectMapper
                .readValue(
                    ClassPathResource("./yki-suoritus-invalid-tarkistusarviointi-example.json").file,
                    JsonNode::class.java,
                ).toString()

        post("/yki/api/suoritus", data) {
            isBadRequest(
                "suoritus.tarkistusarviointi.arvosanaMuuttui: Muuttuneet arvosanat sisälsivät osakokeita, jotka eivät olleet osa tarkistettavia osakokeita",
                "suoritus.tarkistusarviointi.kasittelypaiva: Käsittelypäivä on ennen saapumispäivää",
            )
        }
    }

    @Test
    fun `YKI-suorituksen tallennus ilman todistuskieltä onnistuu`() {
        val json = ClassPathResource("./yki-suoritus-without-todistuskieli.json").file
        val data = defaultObjectMapper.readValue(json, JsonNode::class.java).toString()

        post("/yki/api/suoritus", data, { isOk() })
    }

    @Test
    fun `YKI-suoritus ylipitkällä UTF-8-koodauksella palauttaa virheen`() {
        val (alku, loppu) = suoritusJsonEtunimienKohdalta()

        post("/yki/api/suoritus", alku + byteArrayOf(0xC0.toByte(), 0xBC.toByte()) + loppu) {
            isBadRequest("JSON parse error: Pyynnön runko ei ole kelvollista UTF-8:aa (tavu ${alku.size})")
        }
    }

    @Test
    fun `YKI-suoritus NUL-merkillä palauttaa virheen`() {
        val (alku, loppu) = suoritusJsonEtunimienKohdalta()

        post("/yki/api/suoritus", alku + "Ranja\\u0000".toByteArray() + loppu) {
            isBadRequest("JSON parse error: Merkkijono ei saa sisältää NUL-merkkiä (\\u0000)")
        }
    }

    @Test
    fun `YKI-suoritus monitavuisilla UTF-8-merkeillä tallentuu`() {
        val (alku, loppu) = suoritusJsonEtunimienKohdalta()

        post("/yki/api/suoritus", alku + "Äijä 😀".toByteArray() + loppu) { isOk() }

        assertEquals(
            listOf("Äijä 😀"),
            jdbcTemplate.queryForList(
                "SELECT DISTINCT etunimet FROM yki_suoritus WHERE etunimet LIKE 'Äijä%'",
                String::class.java,
            ),
        )
    }

    private fun suoritusJsonEtunimienKohdalta(): Pair<ByteArray, ByteArray> {
        val json = ClassPathResource("./yki-suoritus-without-todistuskieli.json").file
        val (alku, loppu) =
            defaultObjectMapper.readValue(json, JsonNode::class.java).toString().split("Ranja Testi")
        return alku.toByteArray() to loppu.toByteArray()
    }

    @Test
    fun `Suoritus virheellisellä todistuskielellä palauttaa virheen`() {
        val data =
            defaultObjectMapper
                .readValue(
                    ClassPathResource("./yki-suoritus-invalid-todistuskieli.json").file,
                    JsonNode::class.java,
                ).toString()

        post("/yki/api/suoritus", data) {
            isBadRequest(
                "JSON parse error: Cannot deserialize value of type `fi.oph.kitu.yki.suoritukset.Todistuskieli` from String \"asdasd\": not one of the values accepted for Enum class: [swe, fin, eng]",
            )
        }
    }

    @Test
    fun `Suoritus jonka tila on ARVIOITU mutta jonka osakokeilla ei ole oikeita arvosanoja aiheuttaa virheen`() {
        val suoritus =
            Henkilosuoritus(
                henkilo =
                    Henkilo(
                        oid = Oid.parse("1.2.246.562.24.20281155246").getOrThrow(),
                        etunimet = "Ranja Testi",
                        sukunimi = "Öhman-Testi",
                        sukupuoli = Sukupuoli.N,
                        kansalaisuus = "EST",
                        katuosoite = "Testikuja 5",
                        postinumero = "40100",
                        postitoimipaikka = "Testilä",
                        maa = "FIN",
                        email = "testi@testi.fi",
                    ),
                suoritus =
                    YkiSuoritus(
                        tutkintotaso = Tutkintotaso.YT,
                        kieli = Tutkintokieli.ENG,
                        todistuskieli = Todistuskieli.FIN,
                        jarjestaja =
                            YkiJarjestaja(
                                oid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
                                nimi = "Jyväskylän yliopisto, Soveltavan kielentutkimuksen keskus",
                            ),
                        tutkintopaiva = LocalDate.of(2026, 9, 1),
                        arviointipaiva = LocalDate.of(2026, 12, 13),
                        arviointitila = Arviointitila.ARVIOITU,
                        osat =
                            listOf(
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puhuminen,
                                    arvosana = 12,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puheenYmmartaminen,
                                    arvosana = 12,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.kirjoittaminen,
                                    arvosana = 12,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.tekstinYmmartaminen,
                                    arvosana = 12,
                                ),
                            ),
                        lahdejarjestelmanId =
                            LahdejarjestelmanTunniste(
                                id = "183424",
                                lahde = Lahdejarjestelma.Solki,
                            ),
                    ),
            )

        postSuoritus(suoritus) {
            isBadRequest(
                "suoritus.arviointitila: Arviointitila 'ARVIOITU' edellyttää, " +
                    "että vähintään yhdellä osakokeella on oikea arvosana",
            )
        }
    }

    @Test
    fun `Ilmoittautumisen jossa on vain osa osakokeista tallentaminen onnistuu`() {
        val suoritus =
            Henkilosuoritus(
                henkilo =
                    Henkilo(
                        oid = Oid.parse("1.2.246.562.24.20281155246").getOrThrow(),
                        etunimet = "Ranja Testi",
                        sukunimi = "Öhman-Testi",
                        sukupuoli = Sukupuoli.N,
                        kansalaisuus = "EST",
                        katuosoite = "Testikuja 5",
                        postinumero = "40100",
                        postitoimipaikka = "Testilä",
                        maa = "FIN",
                        email = "testi@testi.fi",
                    ),
                suoritus =
                    YkiSuoritus(
                        tutkintotaso = Tutkintotaso.YT,
                        kieli = Tutkintokieli.ENG,
                        todistuskieli = Todistuskieli.FIN,
                        jarjestaja =
                            YkiJarjestaja(
                                oid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
                                nimi = "Jyväskylän yliopisto, Soveltavan kielentutkimuksen keskus",
                            ),
                        tutkintopaiva = LocalDate.of(2026, 9, 1),
                        arviointipaiva = null,
                        arviointitila = Arviointitila.ARVIOITAVA,
                        osat =
                            listOf(
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puhuminen,
                                    arvosana = null,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puheenYmmartaminen,
                                    arvosana = null,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.kirjoittaminen,
                                    arvosana = 12,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.tekstinYmmartaminen,
                                    arvosana = 12,
                                ),
                            ),
                        lahdejarjestelmanId =
                            LahdejarjestelmanTunniste(
                                id = "183424",
                                lahde = Lahdejarjestelma.Solki,
                            ),
                    ),
            )

        postSuoritus(suoritus) {
            isOk()
        }
    }

    @Test
    fun `Suoritus virheellisillä arvosanoilla aiheuttaa virheen`() {
        val suoritus =
            Henkilosuoritus(
                henkilo =
                    Henkilo(
                        oid = Oid.parse("1.2.246.562.24.20281155246").getOrThrow(),
                        etunimet = "Ranja Testi",
                        sukunimi = "Öhman-Testi",
                        sukupuoli = Sukupuoli.N,
                        kansalaisuus = "EST",
                        katuosoite = "Testikuja 5",
                        postinumero = "40100",
                        postitoimipaikka = "Testilä",
                        maa = "FIN",
                        email = "testi@testi.fi",
                    ),
                suoritus =
                    YkiSuoritus(
                        tutkintotaso = Tutkintotaso.YT,
                        kieli = Tutkintokieli.ENG,
                        todistuskieli = Todistuskieli.FIN,
                        jarjestaja =
                            YkiJarjestaja(
                                oid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
                                nimi = "Jyväskylän yliopisto, Soveltavan kielentutkimuksen keskus",
                            ),
                        tutkintopaiva = LocalDate.of(2026, 9, 1),
                        arviointipaiva = LocalDate.of(2026, 12, 13),
                        arviointitila = Arviointitila.ARVIOITU,
                        osat =
                            listOf(
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puhuminen,
                                    arvosana = 5,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.puheenYmmartaminen,
                                    arvosana = 666,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.kirjoittaminen,
                                    arvosana = 123,
                                ),
                                YkiOsa(
                                    tyyppi = TutkinnonOsa.tekstinYmmartaminen,
                                    arvosana = 12,
                                ),
                            ),
                        lahdejarjestelmanId =
                            LahdejarjestelmanTunniste(
                                id = "183424",
                                lahde = Lahdejarjestelma.Solki,
                            ),
                    ),
            )

        postSuoritus(suoritus) {
            isBadRequest(
                "suoritus.osat.arvosana: Suoritus sisältää tutkintotasolle YT virheellisiä arvosanoja: 666, 123",
            )
        }
    }

    @Test
    fun `Suoritus, jolla on tutkintotasolle liian korkea arvosana, aiheuttaa virheen`() {
        val suoritus =
            Henkilosuoritus(
                henkilo =
                    Henkilo(
                        oid = Oid.parse("1.2.246.562.24.20281155246").getOrThrow(),
                        etunimet = "Ranja Testi",
                        sukunimi = "Öhman-Testi",
                        sukupuoli = Sukupuoli.N,
                        kansalaisuus = "EST",
                        katuosoite = "Testikuja 5",
                        postinumero = "40100",
                        postitoimipaikka = "Testilä",
                        maa = "FIN",
                        email = "testi@testi.fi",
                    ),
                suoritus =
                    YkiSuoritus(
                        tutkintotaso = Tutkintotaso.PT,
                        kieli = Tutkintokieli.ENG,
                        todistuskieli = Todistuskieli.FIN,
                        jarjestaja =
                            YkiJarjestaja(
                                oid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
                                nimi = "Jyväskylän yliopisto, Soveltavan kielentutkimuksen keskus",
                            ),
                        tutkintopaiva = LocalDate.of(2026, 9, 1),
                        arviointipaiva = LocalDate.of(2026, 12, 13),
                        arviointitila = Arviointitila.ARVIOITU,
                        osat =
                            listOf(
                                YkiOsa(tyyppi = TutkinnonOsa.puhuminen, arvosana = 2),
                                YkiOsa(tyyppi = TutkinnonOsa.puheenYmmartaminen, arvosana = 1),
                                YkiOsa(tyyppi = TutkinnonOsa.kirjoittaminen, arvosana = 3),
                                YkiOsa(tyyppi = TutkinnonOsa.tekstinYmmartaminen, arvosana = 5),
                            ),
                        lahdejarjestelmanId =
                            LahdejarjestelmanTunniste(
                                id = "183424",
                                lahde = Lahdejarjestelma.Solki,
                            ),
                    ),
            )

        postSuoritus(suoritus) {
            isBadRequest("suoritus.osat.arvosana: Suoritus sisältää tutkintotasolle PT virheellisiä arvosanoja: 3, 5")
        }
    }

    @Test
    fun `YKI-arvoija-json deserialisoituu YkiArvioijaksi`() {
        val json = ClassPathResource("./yki-arvioija-example.json").file
        val data = defaultObjectMapper.readValue(json, YkiArvioija::class.java)

        assertEquals(Oid.parse("1.2.246.562.24.59267607404").getOrThrow(), data.arvioijaOid)
        assertEquals(setOf(Tutkintotaso.PT, Tutkintotaso.KT, Tutkintotaso.YT), data.arviointioikeudet.first().tasot)
    }

    @Test
    fun `Henkilötunnusta ei voi siirtää yki-arvioijalle vuodesta 2026 alkaen`() {
        timeService.runWithFixedClock(LocalDate.of(2026, 1, 1).toInstant()) {
            val arvioija =
                YkiArvioija(
                    arvioijaOid = Oid.parse("1.2.246.562.24.59267607404").getOrThrow(),
                    henkilotunnus = "160800A172A",
                    sukunimi = "Kivinen-Testi",
                    etunimet = "Petro Testi",
                    sahkopostiosoite = "devnull-2@oph.fi",
                    katuosoite = "Haltin vanha autiotupa",
                    postinumero = "99490",
                    postitoimipaikka = "Enontekiö",
                    ensimmainenRekisterointipaiva = LocalDate.of(2005, 1, 21),
                    arviointioikeudet =
                        listOf(
                            YkiArviointioikeus(
                                kaudenAlkupaiva = LocalDate.of(2005, 12, 7),
                                kaudenPaattymispaiva = LocalDate.of(2020, 12, 7),
                                jatkorekisterointi = false,
                                tila = YkiArvioijaTila.AKTIIVINEN,
                                kieli = Tutkintokieli.FIN,
                                tasot = setOf(Tutkintotaso.PT, Tutkintotaso.KT, Tutkintotaso.YT),
                            ),
                        ),
                )

            postArvioija(arvioija) {
                isBadRequest(
                    "henkilotunnus: Kenttää henkilotunnus ei voi siirtää 1.1.2026 alkaen",
                )
            }
        }
    }

    @Test
    fun `CSV-vienti näyttää taustalta täydennetyn opiskeluoikeus-OIDin`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()

        val opiskeluoikeusOid = Oid.parse("1.2.246.562.15.00000000001").getOrThrow()
        val vanhempiVersio =
            generateRandomYkiSuoritusEntity().copy(
                koskiOpiskeluoikeus = opiskeluoikeusOid,
                lastModified = Instant.parse("2025-01-01T10:00:00Z"),
                receivedAt = Instant.parse("2025-01-01T10:00:00Z"),
            )
        val viimeisinVersio =
            vanhempiVersio.copy(
                koskiOpiskeluoikeus = null,
                katuosoite = "Uusi katu 1",
                lastModified = Instant.parse("2025-02-01T10:00:00Z"),
                receivedAt = Instant.parse("2025-02-01T10:00:00Z"),
            )
        suoritusRepository.saveAllNewEntities(listOf(vanhempiVersio, viimeisinVersio))

        assertNull(
            suoritusRepository.findLatestBySolkiIds(listOf(viimeisinVersio.solkiId)).first().koskiOpiskeluoikeus,
            "Viimeisimmällä versiolla ei saa olla opiskeluoikeus-OIDia, jotta testi mittaa nimenomaan täydennystä",
        )

        val response = ykiApiController.getSuorituksetAsCsv(YkiSuorituksetParams())
        val csv =
            ByteArrayOutputStream()
                .also { response.body!!.writeTo(it) }
                .toString(Charsets.UTF_8)

        val rows = csv.trim().lines()
        val oidColumnIndex =
            rows
                .first()
                .split(DisplayTableCsvRenderer.SEPARATOR)
                .indexOf(YkiSuoritusColumn.OpiskeluoikeusOid.uiHeaderValue.toString())
        assertContains(csv, opiskeluoikeusOid.toString())
        assertEquals(
            opiskeluoikeusOid.toString(),
            rows.drop(1).single().split(DisplayTableCsvRenderer.SEPARATOR)[oidColumnIndex],
        )
    }

    @Test
    fun `CSV-viennin viimeinen sarake on suoritustulos myös henkilötiedot piilottaen`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        suoritusRepository.saveAllNewEntities(
            listOf(
                generateRandomYkiSuoritusEntity().copy(
                    tutkintotaso = Tutkintotaso.KT,
                    arviointitila = Arviointitila.ARVIOITU,
                    puhuminen = 3,
                    kirjoittaminen = 11,
                    tekstinYmmartaminen = 3,
                    puheenYmmartaminen = 3,
                ),
            ),
        )

        listOf(false, true).forEach { piilota ->
            val rivit =
                ByteArrayOutputStream()
                    .also {
                        ykiApiController
                            .getSuorituksetAsCsv(YkiSuorituksetParams(piilotaHenkilotiedot = piilota))
                            .body!!
                            .writeTo(it)
                    }.toString(Charsets.UTF_8)
                    .trim()
                    .lines()
                    .map { it.split(DisplayTableCsvRenderer.SEPARATOR) }

            assertEquals(
                UiText.Yki.Sarake.suoritustulos
                    .toString(),
                rivit.first().last(),
            )
            assertEquals(Suoritustulos.VILPPI.viewText, rivit.drop(1).single().last())
        }
    }

    @Test
    fun `CSV-vienti suodattaa istuntoon tallennetulla hakusanalla`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()

        val loydettava = generateRandomYkiSuoritusEntity().copy(sukunimi = "Zebrakalastaja")
        val muu = generateRandomYkiSuoritusEntity().copy(sukunimi = "Muukalainen")
        suoritusRepository.saveAllNewEntities(listOf(loydettava, muu))

        val session = MockHttpSession()
        session.setAttribute(YkiViewController.YKI_SEARCH_KEY, "Zebrakalastaja")

        val response =
            ykiApiController.getSuorituksetAsCsv(
                YkiSuorituksetParams(recallSearch = true),
                session,
            )
        val csv =
            ByteArrayOutputStream()
                .also { response.body!!.writeTo(it) }
                .toString(Charsets.UTF_8)

        assertContains(csv, "Zebrakalastaja")
        assertFalse(csv.contains("Muukalainen"), "CSV ei saa sisältää hakusanaan täsmäämättömiä suorituksia")
    }

    @Test
    fun `CSV-vienti suodattaa rekisteriintuontiajalla`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()

        val rajauksessa =
            generateRandomYkiSuoritusEntity().copy(
                sukunimi = "Tuontirajauksessa",
                receivedAt = Instant.parse("2026-03-15T10:00:00Z"),
            )
        val rajauksenUlkopuolella =
            generateRandomYkiSuoritusEntity().copy(
                sukunimi = "Tuontirajauksenulkopuolella",
                receivedAt = Instant.parse("2026-04-15T10:00:00Z"),
            )
        suoritusRepository.saveAllNewEntities(listOf(rajauksessa, rajauksenUlkopuolella))

        val response =
            ykiApiController.getSuorituksetAsCsv(
                YkiSuorituksetParams(
                    tuontialku = LocalDate.of(2026, 3, 1),
                    tuontiloppu = LocalDate.of(2026, 3, 31),
                ),
                MockHttpSession(),
            )
        val csv =
            ByteArrayOutputStream()
                .also { response.body!!.writeTo(it) }
                .toString(Charsets.UTF_8)

        assertContains(csv, "Tuontirajauksessa")
        assertFalse(csv.contains("Tuontirajauksenulkopuolella"))
    }

    private fun hetutSukunimittain(params: YkiSuorituksetParams): Map<String, String> {
        val csv =
            ByteArrayOutputStream()
                .also { ykiApiController.getSuorituksetAsCsv(params, MockHttpSession()).body!!.writeTo(it) }
                .toString(Charsets.UTF_8)
        val rivit = csv.trim().lines().map { it.split(DisplayTableCsvRenderer.SEPARATOR) }
        val sukunimi =
            rivit.first().indexOf(
                YkiSuoritusColumn.Sukunimi.uiHeaderValue
                    .toString(),
            )
        val hetu =
            rivit.first().indexOf(
                YkiSuoritusColumn.Hetu.uiHeaderValue
                    .toString(),
            )
        return rivit.drop(1).associate { it[sukunimi] to it[hetu] }
    }

    private fun hetutonSuoritus(
        sukunimi: String,
        oid: String?,
    ) = generateRandomYkiSuoritusEntity().copy(
        sukunimi = sukunimi,
        suorittajanOID = oid?.let { Oid.parse(it).getOrThrow() },
        hetu = null,
    )

    @Test
    fun `CSV-vienti täydentää puuttuvat henkilötunnukset oppijanumerorekisteristä`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        suoritusRepository.saveAllNewEntities(
            listOf(
                hetutonSuoritus("Taydennettava", "1.2.246.562.24.33342764709"),
                hetutonSuoritus("Hetutononrissa", "1.2.246.562.24.10691606777"),
                hetutonSuoritus("Tuntematon", "1.2.246.562.24.12345678910"),
                hetutonSuoritus("Oppijanumeroton", null),
                hetutonSuoritus("Tallennettu", "1.2.246.562.24.33342764709").copy(
                    hetu = "010180-9026",
                    tutkintopaiva = LocalDate.of(2020, 5, 1),
                ),
            ),
        )

        assertEquals(
            mapOf(
                "Taydennettava" to "010866-9260",
                "Hetutononrissa" to "",
                "Tuntematon" to "",
                "Oppijanumeroton" to "",
                "Tallennettu" to "010180-9026",
            ),
            hetutSukunimittain(YkiSuorituksetParams(taydennaHetut = true)),
        )
    }

    @Test
    fun `CSV-vienti ei täydennä henkilötunnuksia ilman valintaa`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        suoritusRepository.saveAllNewEntities(listOf(hetutonSuoritus("Taydennettava", "1.2.246.562.24.33342764709")))

        assertEquals(mapOf("Taydennettava" to ""), hetutSukunimittain(YkiSuorituksetParams()))
    }

    @Test
    fun `CSV-vienti täydentää henkilötunnuksen versiohistorian jokaiselle riville`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        val vanhempi =
            hetutonSuoritus("Vanhempiversio", "1.2.246.562.24.33342764709").copy(
                lastModified = Instant.parse("2025-01-01T10:00:00Z"),
            )
        suoritusRepository.saveAllNewEntities(
            listOf(
                vanhempi,
                vanhempi.copy(sukunimi = "Uudempiversio", lastModified = Instant.parse("2025-02-01T10:00:00Z")),
            ),
        )

        assertEquals(
            mapOf("Vanhempiversio" to "010866-9260", "Uudempiversio" to "010866-9260"),
            hetutSukunimittain(YkiSuorituksetParams(taydennaHetut = true, versionHistory = true)),
        )
    }

    @Test
    fun `henkilötunnuksia ei täydennetä kun henkilötiedot on piilotettu`() {
        assertFalse(YkiSuorituksetParams(taydennaHetut = true, piilotaHenkilotiedot = true).hetutTaydennetaan())
        assertEquals(
            "true",
            YkiSuorituksetParams(taydennaHetut = true).toMap()["taydennaHetut"],
        )
        assertNull(YkiSuorituksetParams().toMap()["taydennaHetut"])
    }

    private fun palvelu(
        haeHenkilot: (Collection<Oid>) -> Either<OppijanumeroException, Map<Oid, OppijanumerorekisteriHenkilo>>,
    ) = YkiService(
        suoritusRepository,
        auditLogger,
        object : OppijanumeroService by oppijanumeroService {
            override fun getHenkilotByHenkiloOids(henkiloOids: Collection<Oid>) = haeHenkilot(henkiloOids)
        },
        timeService,
        "0s",
    )

    @Test
    fun `henkilötunnusten täydennys kaatuu kun oppijanumerorekisteri ei vastaa`() {
        val suoritukset = listOf(hetutonSuoritus("Taydennettava", "1.2.246.562.24.33342764709"))

        assertThrows<OppijanumeroException> {
            palvelu {
                OppijanumeroException.MalformedOppijanumero(oppijanumero = "virhe").left()
            }.taydennaPuuttuvatHetut(suoritukset)
        }
        assertThrows<IllegalStateException> {
            palvelu { error("ei yhteyttä") }.taydennaPuuttuvatHetut(suoritukset)
        }
    }

    @Test
    fun `henkilötunnusten täydennys kysyy vain hetuttomien oppijanumerot`() {
        var kysytyt: Collection<Oid>? = null
        val hetullinen = hetutonSuoritus("Tallennettu", "1.2.246.562.24.20281155246").copy(hetu = "010180-9026")

        palvelu {
            kysytyt = it
            emptyMap<Oid, OppijanumerorekisteriHenkilo>().right()
        }.taydennaPuuttuvatHetut(listOf(hetullinen, hetutonSuoritus("Taydennettava", "1.2.246.562.24.33342764709")))
        assertEquals(listOf("1.2.246.562.24.33342764709"), kysytyt?.map { it.toString() })

        kysytyt = null
        palvelu {
            kysytyt = it
            emptyMap<Oid, OppijanumerorekisteriHenkilo>().right()
        }.taydennaPuuttuvatHetut(listOf(hetullinen, hetutonSuoritus("Oppijanumeroton", null)))
        assertNull(kysytyt)
    }

    @Test
    fun `tilastojen CSV-vienti ryhmittelee rajatut suoritukset ilman henkilötietoja`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()

        val paiva = LocalDate.of(2026, 3, 14)
        val tuonti = Instant.parse("2026-03-20T10:00:00Z")

        fun suoritus(kieli: Tutkintokieli) =
            generateRandomYkiSuoritusEntity().copy(
                tutkintopaiva = paiva,
                tutkintokieli = kieli,
                tutkintotaso = Tutkintotaso.KT,
                arviointitila = Arviointitila.ARVIOITU,
                receivedAt = tuonti,
            )
        suoritusRepository.saveAllNewEntities(
            listOf(
                suoritus(Tutkintokieli.FIN),
                suoritus(Tutkintokieli.FIN),
                suoritus(Tutkintokieli.SWE),
                suoritus(Tutkintokieli.FIN).copy(receivedAt = Instant.parse("2026-05-01T10:00:00Z")),
            ),
        )

        val response =
            ykiApiController.getSuoritustilastotAsCsv(
                YkiSuorituksetParams(
                    tutkintokieli = listOf(Tutkintokieli.FIN),
                    tuontialku = LocalDate.of(2026, 3, 1),
                    tuontiloppu = LocalDate.of(2026, 3, 31),
                ),
                MockHttpSession(),
            )
        val rivit =
            ByteArrayOutputStream()
                .also { response.body!!.writeTo(it) }
                .toString(Charsets.UTF_8)
                .removePrefix("\uFEFF")
                .lines()
                .filter { it.isNotBlank() }

        assertEquals(
            listOf(
                "Tutkintopäivä;Tutkintokieli;Tutkintotaso;Arviointitila;Lukumäärä",
                "14.3.2026;suomi;Keskitaso;${Arviointitila.ARVIOITU.viewText};2",
            ),
            rivit,
        )
        val tiedostonimi = response.headers.getFirst(HttpHeaders.CONTENT_DISPOSITION).orEmpty()
        assertContains(tiedostonimi, "yki_suoritustilastot_FIN")
        assertFalse(tiedostonimi.contains("henkilotiedot"))
    }

    @Test
    fun `tilastojen CSV-vienti sisältää vain valitut ryhmittelysarakkeet`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        suoritusRepository.saveAllNewEntities(
            listOf(
                generateRandomYkiSuoritusEntity().copy(tutkintokieli = Tutkintokieli.FIN),
                generateRandomYkiSuoritusEntity().copy(tutkintokieli = Tutkintokieli.FIN),
                generateRandomYkiSuoritusEntity().copy(tutkintokieli = Tutkintokieli.SWE),
            ),
        )

        val response =
            ykiApiController.getSuoritustilastotAsCsv(
                YkiSuorituksetParams(
                    aikaryhmittely = YkiSuoritusAikaryhmittely.Ei,
                    ryhmittely = listOf(YkiSuoritusTilastoColumn.Tutkintokieli),
                    tilastoSortColumn = YkiSuoritusTilastoColumn.Lukumaara,
                ),
                MockHttpSession(),
            )
        val rivit =
            ByteArrayOutputStream()
                .also { response.body!!.writeTo(it) }
                .toString(Charsets.UTF_8)
                .removePrefix("\uFEFF")
                .lines()
                .filter { it.isNotBlank() }

        assertEquals(listOf("Tutkintokieli;Lukumäärä", "suomi;2", "ruotsi;1"), rivit)
        assertContains(
            response.headers.getFirst(HttpHeaders.CONTENT_DISPOSITION).orEmpty(),
            "ryhmittely_tutkintokieli",
        )
    }

    @Test
    fun `tilastojen CSV-vienti ryhmittelee tutkintovuoden mukaan`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        suoritusRepository.saveAllNewEntities(
            listOf(
                generateRandomYkiSuoritusEntity()
                    .copy(tutkintopaiva = LocalDate.of(2025, 3, 1), tutkintokieli = Tutkintokieli.FIN),
                generateRandomYkiSuoritusEntity()
                    .copy(tutkintopaiva = LocalDate.of(2025, 9, 1), tutkintokieli = Tutkintokieli.FIN),
                generateRandomYkiSuoritusEntity()
                    .copy(tutkintopaiva = LocalDate.of(2026, 3, 1), tutkintokieli = Tutkintokieli.FIN),
            ),
        )

        val response =
            ykiApiController.getSuoritustilastotAsCsv(
                YkiSuorituksetParams(
                    aikaryhmittely = YkiSuoritusAikaryhmittely.Tutkintovuosi,
                    ryhmittely = listOf(YkiSuoritusTilastoColumn.Tutkintokieli),
                ),
                MockHttpSession(),
            )
        val rivit =
            ByteArrayOutputStream()
                .also { response.body!!.writeTo(it) }
                .toString(Charsets.UTF_8)
                .removePrefix("\uFEFF")
                .lines()
                .filter { it.isNotBlank() }

        assertEquals(listOf("Tutkintovuosi;Tutkintokieli;Lukumäärä", "2026;suomi;1", "2025;suomi;2"), rivit)
    }

    @Test
    fun `CSV-vienti sisältää tarkistusarviointitiedot ja rekisteriintuontiajan`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()

        val suoritus =
            generateRandomYkiSuoritusEntity().copy(
                receivedAt = Instant.parse("2025-01-15T08:30:00Z"),
                tarkistusarvioinninSaapumisPvm = LocalDate.of(2025, 3, 10),
                tarkistusarvioinninKasittelyPvm = LocalDate.of(2025, 3, 20),
                tarkistusarviointiHyvaksyttyPvm = LocalDate.of(2025, 4, 1),
                tarkistusarvioinninAsiatunnus = "OPH-9999-2025",
                tarkistusarvioidutOsakokeet = setOf(TutkinnonOsa.PU, TutkinnonOsa.KI),
                arvosanaMuuttui = setOf(TutkinnonOsa.PU),
                perustelu = "Testiperustelu",
            )
        suoritusRepository.saveAllNewEntities(listOf(suoritus))

        val response = ykiApiController.getSuorituksetAsCsv(YkiSuorituksetParams())
        val csv =
            ByteArrayOutputStream()
                .also { response.body!!.writeTo(it) }
                .toString(Charsets.UTF_8)

        val rows = csv.trim().lines()
        val header = rows.first().split(DisplayTableCsvRenderer.SEPARATOR)
        val dataRow = rows.drop(1).single().split(DisplayTableCsvRenderer.SEPARATOR)

        fun cell(column: YkiSuoritusColumn) = dataRow[header.indexOf(column.uiHeaderValue.toString())]

        assertEquals("10.3.2025", cell(YkiSuoritusColumn.TarkistusarvioinninSaapumisPvm))
        assertEquals("20.3.2025", cell(YkiSuoritusColumn.TarkistusarvioinninKasittelyPvm))
        assertContains(header, YkiSuoritusColumn.TarkistusarviointiHyvaksyttyPvm.uiHeaderValue.toString())
        assertEquals("OPH-9999-2025", cell(YkiSuoritusColumn.TarkistusarvioinninAsiatunnus))
        assertEquals("Puhuminen, Kirjoittaminen", cell(YkiSuoritusColumn.TarkistusarvioidutOsakokeet))
        assertEquals("Puhuminen", cell(YkiSuoritusColumn.ArvosanaMuuttui))
        assertEquals("Testiperustelu", cell(YkiSuoritusColumn.TarkistusarvioinninPerustelu))
        assertContains(
            header,
            UiText.Yki.Sarake.rekisteriintuontiaika
                .toString(),
        )

        val listViewHeaders =
            DisplayTableColumn
                .of<YkiSuoritusColumn, YkiSuoritusEntity>(setOf(ColumnTag.LIST_VIEW))
                .map { it.label }
        assertFalse(
            listViewHeaders.contains(
                UiText.Yki.Sarake.asiatunnus
                    .toString(),
            ),
            "Tarkistusarviointisarakkeet eivät saa näkyä HTML-listanäkymässä",
        )
        assertContains(
            listViewHeaders,
            UiText.Yki.Sarake.rekisteriintuontiaika
                .toString(),
            "Rekisteriintuontiaika näkyy myös HTML-listanäkymässä",
        )
    }

    private fun arvioitava(
        id: String,
        lahde: Lahdejarjestelma,
    ) = Henkilosuoritus(
        henkilo =
            Henkilo(
                oid = Oid.parse("1.2.246.562.24.20281155246").getOrThrow(),
                etunimet = "Ranja Testi",
                sukunimi = "Öhman-Testi",
                sukupuoli = Sukupuoli.N,
                kansalaisuus = "EST",
                katuosoite = "Testikuja 5",
                postinumero = "40100",
                postitoimipaikka = "Testilä",
                maa = "FIN",
                email = "testi@testi.fi",
            ),
        suoritus =
            YkiSuoritus(
                tutkintotaso = Tutkintotaso.YT,
                kieli = Tutkintokieli.ENG,
                todistuskieli = Todistuskieli.FIN,
                jarjestaja =
                    YkiJarjestaja(
                        oid = Oid.parse("1.2.246.562.10.14893989377").getOrThrow(),
                        nimi = "Jyväskylän yliopisto, Soveltavan kielentutkimuksen keskus",
                    ),
                tutkintopaiva = LocalDate.of(2026, 9, 1),
                arviointipaiva = null,
                arviointitila = Arviointitila.ARVIOITAVA,
                osat =
                    listOf(
                        YkiOsa(tyyppi = TutkinnonOsa.puhuminen, arvosana = null),
                        YkiOsa(tyyppi = TutkinnonOsa.puheenYmmartaminen, arvosana = null),
                        YkiOsa(tyyppi = TutkinnonOsa.kirjoittaminen, arvosana = 12),
                        YkiOsa(tyyppi = TutkinnonOsa.tekstinYmmartaminen, arvosana = 12),
                    ),
                lahdejarjestelmanId = LahdejarjestelmanTunniste(id = id, lahde = lahde),
            ),
    )

    @Test
    fun `CSV-vienti nayttaa hyvaksytyn tarkistusarvioinnin ilman hyvaksymispaivaa ennen rajapaivaa`() {
        jdbcTemplate.tyhjennaYkiSuoritukset()
        suoritusRepository.saveAllNewEntities(
            listOf(generateRandomYkiSuoritusEntity().copy(arviointitila = Arviointitila.TARKISTUSARVIOINTI_HYVAKSYTTY)),
        )

        val rows =
            ByteArrayOutputStream()
                .also { ykiApiController.getSuorituksetAsCsv(YkiSuorituksetParams()).body!!.writeTo(it) }
                .toString(Charsets.UTF_8)
                .trim()
                .lines()
        val header = rows.first().split(DisplayTableCsvRenderer.SEPARATOR)
        val dataRow = rows.drop(1).single().split(DisplayTableCsvRenderer.SEPARATOR)

        assertEquals(
            "Ennen 14.11.2025",
            dataRow[header.indexOf(YkiSuoritusColumn.TarkistusarviointiHyvaksyttyPvm.uiHeaderValue.toString())],
        )
    }

    @Test
    fun `testilahetys ei voi korvata Solkin suoritusta samalla tunnisteella`() {
        postSuoritus(arvioitava("777001", Lahdejarjestelma.Solki)) { isOk() }

        postSuoritus(arvioitava("777001", Lahdejarjestelma.OPHTesti)) { status { isConflict() } }

        assertEquals(
            "yki.777001",
            suoritusRepository.findLatestBySolkiIds(listOf(777001)).single().lahdejarjestelmanTunnus,
        )
    }

    @Test
    fun `Solkin suoritus korvaa testisuorituksen samalla tunnisteella`() {
        postSuoritus(arvioitava("777002", Lahdejarjestelma.OPHTesti)) { isOk() }

        postSuoritus(arvioitava("777002", Lahdejarjestelma.Solki)) { isOk() }

        assertEquals(
            "yki.777002",
            suoritusRepository.findLatestBySolkiIds(listOf(777002)).single().lahdejarjestelmanTunnus,
        )
    }

    private fun spanAttribuutit(block: () -> Unit): Map<String, Any?> {
        val exporter = InMemorySpanExporter.create()
        val tracerProvider =
            SdkTracerProvider
                .builder()
                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                .build()
        val span = tracerProvider.get("test").spanBuilder("pyynto").startSpan()
        try {
            span.makeCurrent().use { block() }
        } finally {
            span.end()
        }
        return exporter.finishedSpanItems
            .single { it.name == "pyynto" }
            .attributes
            .asMap()
            .mapKeys { it.key.key }
    }

    @Test
    fun `span kertoo, tallentuiko suorituksesta uusi versio`() {
        val uusi =
            spanAttribuutit { ykiApiController.postHenkilosuoritus(arvioitava("777003", Lahdejarjestelma.Solki)) }
        val sama =
            spanAttribuutit { ykiApiController.postHenkilosuoritus(arvioitava("777003", Lahdejarjestelma.Solki)) }
        val torjuttu =
            spanAttribuutit { ykiApiController.postHenkilosuoritus(arvioitava("777003", Lahdejarjestelma.OPHTesti)) }

        assertEquals(true, uusi["tallennettu"])
        assertEquals(false, sama["tallennettu"])
        assertNull(torjuttu["tallennettu"])
    }

    @Test
    fun `opiskeluoikeuksien haku ei kaadu JDBC-ajurin parametrirajaan`() {
        assertEquals(emptyMap(), suoritusRepository.findOpiskeluoikeusOidsBySolkiIds((1..70_000).map { -it }))
    }

    private fun postSuoritus(
        suoritus: Henkilosuoritus<*>,
        block: MockMvcResultMatchersDsl.() -> Unit,
    ) {
        post("/yki/api/suoritus", defaultObjectMapper.writeValueAsString(suoritus), block)
    }

    private fun postArvioija(
        suoritus: YkiArvioija,
        block: MockMvcResultMatchersDsl.() -> Unit,
    ) {
        post("/yki/api/arvioija", defaultObjectMapper.writeValueAsString(suoritus), block)
    }

    private fun post(
        url: String,
        body: Any,
        block: MockMvcResultMatchersDsl.() -> Unit,
    ): MockHttpServletResponse =
        mockMvc!!
            .post(url) {
                contentType = MediaType.APPLICATION_JSON
                accept = MediaType.APPLICATION_JSON
                content = body
            }.andExpect {
                content { contentType(MediaType.APPLICATION_JSON) }
                block()
            }.andReturn()
            .response
}
