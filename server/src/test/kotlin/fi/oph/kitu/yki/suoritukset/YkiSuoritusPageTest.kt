package fi.oph.kitu.yki.suoritukset

import arrow.core.Either
import fi.oph.kitu.config.ApplicationProperties
import fi.oph.kitu.config.KituApplicationProperties
import fi.oph.kitu.dev.mockdata.generateRandomYkiSuoritusEntity
import fi.oph.kitu.html.copyable
import fi.oph.kitu.i18n.Language
import fi.oph.kitu.i18n.Translations
import fi.oph.kitu.i18n.UiText
import fi.oph.kitu.i18n.finnishDateTime
import fi.oph.kitu.koski.KoskiErrorEntity
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oppijanumero.OppijanumerorekisteriHenkilo
import fi.oph.kitu.util.result.getOrThrow
import fi.oph.kitu.yki.Arviointitila
import fi.oph.kitu.yki.TutkinnonOsa
import kotlinx.html.div
import kotlinx.html.stream.createHTML
import kotlinx.html.td
import org.jsoup.Jsoup
import org.jsoup.nodes.Document
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.core.env.Environment
import org.springframework.mock.env.MockEnvironment
import java.sql.Timestamp
import java.time.Instant
import java.time.LocalDate
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class YkiSuoritusPageTest {
    private var aiemmatAsetukset: KituApplicationProperties? = null
    private var aiempiYmparisto: Environment? = null

    @BeforeEach
    fun asetaSovelluksenAsetukset() {
        aiemmatAsetukset = runCatching { ApplicationProperties.kitu }.getOrNull()
        aiempiYmparisto = runCatching { ApplicationProperties.environment }.getOrNull()
        ApplicationProperties.kitu = KituApplicationProperties(appUrl = "http://localhost/kielitutkinnot")
        ApplicationProperties.environment = MockEnvironment()
    }

    @AfterEach
    fun palautaSovelluksenAsetukset() {
        aiemmatAsetukset?.let { ApplicationProperties.kitu = it }
        aiempiYmparisto?.let { ApplicationProperties.environment = it }
    }

    private fun renderHenkilonTiedot(
        suoritus: YkiSuoritusEntity,
        henkilo: OppijanumerorekisteriHenkilo?,
    ) = with(YkiSuoritusPage) {
        createHTML()
            .div {
                henkilonTiedot(
                    henkilo?.let { Either.Right(it) },
                    suoritus,
                    Translations(Language.FI, emptyMap()),
                )
            }.replace(Regex(">\\s+<"), "><")
    }

    private fun onrHenkilo(
        hetu: String? = null,
        sukunimi: String? = null,
        etunimet: String? = null,
    ) = OppijanumerorekisteriHenkilo(
        oidHenkilo = null,
        hetu = hetu,
        kaikkiHetut = null,
        passivoitu = null,
        etunimet = etunimet,
        kutsumanimi = null,
        sukunimi = sukunimi,
        aidinkieli = null,
        asiointiKieli = null,
        kansalaisuus = null,
        kasittelijaOid = null,
        syntymaaika = null,
        sukupuoli = null,
        kotikunta = null,
        oppijanumero = null,
        turvakielto = null,
        eiSuomalaistaHetua = null,
        yksiloity = null,
        yksiloityVTJ = null,
        yksilointiYritetty = null,
        duplicate = null,
        created = null,
        modified = null,
        vtjsynced = null,
        yhteystiedotRyhma = null,
        yksilointivirheet = null,
        passinumerot = null,
    )

    private fun copyableTd(value: String) = createHTML(prettyPrint = false).td { copyable(value) }

    private fun renderArviointi(suoritus: YkiSuoritusEntity) =
        with(YkiSuoritusPage) {
            createHTML().div { arviointi(suoritus) }
        }

    private fun renderIntegraatiot(
        suoritus: YkiSuoritusEntity,
        koskiError: KoskiErrorEntity? = null,
        estonSyyt: List<String>? = null,
        opiskeluoikeusOid: Oid? = null,
    ) = with(YkiSuoritusPage) {
        createHTML().div {
            integraatiot(
                suoritus,
                YkiIntegraatiotilat.laske(suoritus, suoritus, koskiError, estonSyyt),
                koskiError,
                opiskeluoikeusOid,
            )
        }
    }

    private fun kaavio(html: String) = Jsoup.parse(html)

    private fun Document.testId(id: String) =
        selectFirst("[data-testid=$id]") ?: error("data-testid=$id puuttuu:\n${html()}")

    private fun ilmoittautunut(vararg osakokeet: TutkinnonOsa) =
        generateRandomYkiSuoritusEntity()
            .copy(
                arviointitila = Arviointitila.ILMOITTAUTUNUT,
                arviointipaiva = null,
                tekstinYmmartaminen = null,
                kirjoittaminen = null,
                rakenteetJaSanasto = null,
                puheenYmmartaminen = null,
                puhuminen = null,
                yleisarvosana = null,
                tarkistusarvioinninSaapumisPvm = null,
                tarkistusarvioinninAsiatunnus = null,
                tarkistusarvioidutOsakokeet = null,
                arvosanaMuuttui = null,
                perustelu = null,
                tarkistusarvioinninKasittelyPvm = null,
            ).also { it.ilmoitetutOsakokeet = osakokeet.toSet() }

    @Test
    fun `arviointi renders registered osakokeet even without arvosana`() {
        val html = renderArviointi(ilmoittautunut(TutkinnonOsa.TY, TutkinnonOsa.KI))

        assertTrue(html.contains(TutkinnonOsa.TY.viewText), "missing tekstin ymmärtäminen row:\n$html")
        assertTrue(html.contains(TutkinnonOsa.KI.viewText), "missing kirjoittaminen row:\n$html")
    }

    @Test
    fun `arviointi does not render osakokeet that were not registered`() {
        val html = renderArviointi(ilmoittautunut(TutkinnonOsa.TY))

        assertTrue(html.contains(TutkinnonOsa.TY.viewText), "missing tekstin ymmärtäminen row:\n$html")
        assertFalse(html.contains(TutkinnonOsa.YL.viewText), "unregistered yleisarvosana should not render:\n$html")
    }

    @Test
    fun `arviointi nayttaa tarkistusarvioinnin hyvaksymispaivan`() {
        fun hyvaksymispaiva(
            arviointitila: Arviointitila,
            pvm: LocalDate?,
        ): String {
            val html =
                renderArviointi(
                    generateRandomYkiSuoritusEntity().copy(
                        arviointitila = arviointitila,
                        tarkistusarvioinninSaapumisPvm = LocalDate.of(2025, 3, 1),
                        tarkistusarviointiHyvaksyttyPvm = pvm,
                    ),
                ).replace(Regex(">\\s+<"), "><")
            val otsikko = UiText.Yki.tarkistusarvioinninHyvaksymispaiva.toString()
            return Regex("$otsikko</th><td>([^<]*)</td>").find(html)?.groupValues?.get(1)
                ?: error("hyväksymispäivän rivi puuttuu:\n$html")
        }

        assertEquals("1.5.2025", hyvaksymispaiva(Arviointitila.TARKISTUSARVIOINTI_HYVAKSYTTY, LocalDate.of(2025, 5, 1)))
        assertEquals("Ennen 14.11.2025", hyvaksymispaiva(Arviointitila.TARKISTUSARVIOINTI_HYVAKSYTTY, null))
        assertEquals("–", hyvaksymispaiva(Arviointitila.TARKISTUSARVIOITU, null))
    }

    @Test
    fun `integraatiot renders rekisteriintuontiaika from receivedAt`() {
        val suoritus =
            generateRandomYkiSuoritusEntity().copy(
                lastModified = Instant.parse("2026-01-01T10:00:00Z"),
                receivedAt = Instant.parse("2025-06-15T08:30:00Z"),
            )

        val solki = kaavio(renderIntegraatiot(suoritus)).testId("integraatio-solki")

        assertEquals("ONNISTUI", solki.attr("data-tila"))
        assertContains(
            solki.text(),
            UiText.Yki.Sarake.rekisteriintuontiaika
                .toString(),
        )
        assertContains(solki.text(), suoritus.receivedAt.finnishDateTime(includeTimeZone = false))
    }

    @Test
    fun `integraatiokaavio nayttaa tunnisteet ja version tallennusajan laatikoissa`() {
        val suoritus = generateRandomYkiSuoritusEntity().copy(lastModified = Instant.parse("2026-01-01T10:00:00Z"))
        val oid = Oid.parse("1.2.246.562.15.00000000001").getOrThrow()

        val html = kaavio(renderIntegraatiot(suoritus, opiskeluoikeusOid = oid))

        assertContains(html.testId("jarjestelma-solki").text(), suoritus.solkiId.toString())
        assertEquals(
            suoritus.solkiId.toString(),
            html.testId("jarjestelma-solki").selectFirst("[data-copy]")?.attr("data-copy"),
        )
        assertContains(
            html.testId("viimeksi-muokattu").text(),
            suoritus.lastModified.finnishDateTime(includeTimeZone = false),
        )
        val linkki = html.testId("jarjestelma-koski").selectFirst("a") ?: error("opiskeluoikeuden linkki puuttuu")
        assertEquals(oid.toString(), linkki.text())
        assertEquals(
            "/koski/oppija/${suoritus.suorittajanOID}?opiskeluoikeudenTyyppi=kielitutkinto",
            linkki.attr("href"),
        )
    }

    @Test
    fun `integraatiokaavio nayttaa opiskeluoikeuden ilman linkkia kun oppijanumeroa ei ole`() {
        val suoritus = generateRandomYkiSuoritusEntity().copy(suorittajanOID = null)
        val oid = Oid.parse("1.2.246.562.15.00000000001").getOrThrow()

        val html = kaavio(renderIntegraatiot(suoritus, opiskeluoikeusOid = oid))

        val koski = html.testId("jarjestelma-koski")
        assertContains(koski.text(), oid.toString())
        assertEquals(null, koski.selectFirst("a"))
    }

    @Test
    fun `integraatiokaavio kertoo kun opiskeluoikeutta ei ole`() {
        val html = kaavio(renderIntegraatiot(generateRandomYkiSuoritusEntity()))

        assertEquals(
            UiText.Yki.Integraatio.eiOpiskeluoikeutta
                .toString(),
            html.testId("opiskeluoikeus-oid").text(),
        )
    }

    @Test
    fun `integraatiokaavio nayttaa koskin estosyyt ja virheet`() {
        val suoritus = generateRandomYkiSuoritusEntity()
        val virhe =
            KoskiErrorEntity(
                id = "1",
                entity = "yki",
                message = "400 Bad Request: \"{\"koodi\": \"badRequest\"}\"",
                timestamp = Instant.parse("2026-11-10T10:00:00Z"),
                hidden = false,
            )

        val estetty = kaavio(renderIntegraatiot(suoritus, estonSyyt = listOf("Syy A", "Syy B")))
        assertEquals("EI_SIIRRETA", estetty.testId("integraatio-koski").attr("data-tila"))
        assertEquals(
            listOf("Syy A", "Syy B"),
            estetty.testId("integraatio-koski").select("[data-testid=selite]").map { it.text() },
        )

        val epaonnistunut = kaavio(renderIntegraatiot(suoritus, koskiError = virhe))
        assertEquals("EPAONNISTUI", epaonnistunut.testId("integraatio-koski").attr("data-tila"))
        assertContains(
            epaonnistunut.testId("integraatio-koski").text(),
            virhe.timestamp.finnishDateTime(includeTimeZone = false),
        )
        assertContains(epaonnistunut.testId("koski-virheet").text(), "koodi: badRequest")
    }

    @Test
    fun `integraatiokaavio nayttaa kiosin virheen ja edellisen lahetyksen`() {
        val lahetetty = Instant.parse("2026-11-01T10:00:00Z")
        val suoritus =
            generateRandomYkiSuoritusEntity().copy(
                arviointitila = Arviointitila.ARVIOITU,
                tekstinYmmartaminen = 3,
                kirjoittaminen = 3,
                puheenYmmartaminen = 3,
                puhuminen = 3,
                rakenteetJaSanasto = null,
                yleisarvosana = null,
                lastModified = lahetetty.plusSeconds(60),
                arviointitilaLahetetty = Timestamp.from(lahetetty),
            )

        val odottaa = kaavio(renderIntegraatiot(suoritus)).testId("integraatio-kios")
        assertEquals("ODOTTAA", odottaa.attr("data-tila"))
        assertContains(
            odottaa.text(),
            UiText.Yki.Integraatio.edellinenLahetys
                .toString(),
        )
        assertContains(odottaa.text(), lahetetty.finnishDateTime(includeTimeZone = false))

        val virheellinen = kaavio(renderIntegraatiot(suoritus.copy(arviointitilanLahetysvirhe = "Palvelin ei vastaa")))
        assertEquals("EPAONNISTUI", virheellinen.testId("integraatio-kios").attr("data-tila"))
        assertContains(virheellinen.testId("kios-virhe").text(), "Palvelin ei vastaa")
    }

    @Test
    fun `henkilotunnus renders a dash for a hetuton suoritus instead of falling back to the ONR hetu`() {
        val suoritus = generateRandomYkiSuoritusEntity().copy(hetu = null)
        val henkilo = onrHenkilo(hetu = "010180-9026", sukunimi = suoritus.sukunimi, etunimet = suoritus.etunimet)

        val html = renderHenkilonTiedot(suoritus, henkilo)

        assertTrue(
            html.contains("<tr><th>Henkilötunnus</th><td>–</td>${copyableTd("010180-9026")}</tr>"),
            "hetu row should show a dash for the suoritus and the ONR hetu without a diff highlight:\n$html",
        )
    }

    @Test
    fun `henkilotunnus row is not highlighted as a diff even when the hetut differ`() {
        val suoritus = generateRandomYkiSuoritusEntity().copy(hetu = "111111-111C")
        val henkilo = onrHenkilo(hetu = "222222-222D", sukunimi = suoritus.sukunimi, etunimet = suoritus.etunimet)

        val html = renderHenkilonTiedot(suoritus, henkilo)

        assertTrue(
            html.contains("<tr><th>Henkilötunnus</th>${copyableTd("111111-111C")}${copyableTd("222222-222D")}</tr>"),
            "differing hetut should render without a diff highlight:\n$html",
        )
    }

    @Test
    fun `henkilotunnus renders a dash for the ONR column when ONR has no hetu`() {
        val suoritus = generateRandomYkiSuoritusEntity().copy(hetu = "111111-111C")
        val henkilo = onrHenkilo(hetu = null, sukunimi = suoritus.sukunimi, etunimet = suoritus.etunimet)

        val html = renderHenkilonTiedot(suoritus, henkilo)

        assertTrue(
            html.contains("<tr><th>Henkilötunnus</th>${copyableTd("111111-111C")}<td>–</td></tr>"),
            "missing ONR hetu should render as a dash without a diff highlight:\n$html",
        )
    }

    @Test
    fun `differing sukunimi is still highlighted as a diff`() {
        val suoritus = generateRandomYkiSuoritusEntity().copy(sukunimi = "Meikäläinen", hetu = null)
        val henkilo = onrHenkilo(hetu = "010180-9026", sukunimi = "Möykäläinen", etunimet = suoritus.etunimet)

        val html = renderHenkilonTiedot(suoritus, henkilo)

        assertTrue(
            html.contains("""<tr class="diff"><th>Sukunimi</th><td>Meikäläinen</td><td>Möykäläinen</td></tr>"""),
            "differing sukunimi should keep the diff highlight:\n$html",
        )
    }

    @Test
    fun `oppijanumeroton historiarivi nakyy eika tarjoa yksilointilinkkia`() {
        val suoritus = generateRandomYkiSuoritusEntity().copy(suorittajanOID = null)

        val html = renderHenkilonTiedot(suoritus, null)

        assertTrue(html.contains(UiText.Yki.eiOppijanumeroa.toString()), html)
        assertFalse(html.contains(UiText.Yki.teeYksilointi.toString()), "yksilointilinkki nakyi")
        assertFalse(html.contains("/henkilo-ui/oppija/"), "ONR-linkki nakyi")
    }

    @Test
    fun `yksiloimaton henkilo tarjoaa yhä yksilointilinkin`() {
        val suoritus = generateRandomYkiSuoritusEntity()

        val html = renderHenkilonTiedot(suoritus, onrHenkilo())

        assertTrue(html.contains(UiText.Yki.teeYksilointi.toString()), html)
        assertFalse(html.contains(UiText.Yki.eiOppijanumeroa.toString()), html)
    }

    @Test
    fun `koko tietosivu renderoityy ilman oppijanumeroa ja ilman ONR-vastausta`() {
        val suoritus = generateRandomYkiSuoritusEntity().copy(id = 1, suorittajanOID = null)

        val html =
            YkiSuoritusPage.render(
                henkilo = null,
                suoritus = suoritus,
                viimeisinSuoritus = suoritus,
                koskiError = null,
                koskiSiirronEstonSyyt = listOf("Suorituksella ei ole oppijanumeroa"),
                opiskeluoikeusOid = null,
                t = Translations(Language.FI, emptyMap()),
            )

        assertTrue(html.contains(UiText.Yki.eiOppijanumeroa.toString()), "oppijanumeron puute ei nakynyt")
        assertTrue(html.contains("Suorituksella ei ole oppijanumeroa"), "KOSKI-eston syy ei nakynyt")
    }
}
