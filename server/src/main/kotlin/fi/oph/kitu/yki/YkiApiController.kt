package fi.oph.kitu.yki

import fi.oph.kitu.csv.csvAttachmentResponse
import fi.oph.kitu.ilmoittautumisjarjestelma.IlmoittautumisjarjestelmaService
import fi.oph.kitu.tiedontuontischema.Henkilosuoritus
import fi.oph.kitu.tiedontuontischema.Lahdejarjestelma
import fi.oph.kitu.tiedontuontischema.LahdejarjestelmanTunniste
import fi.oph.kitu.tiedontuontischema.TiedonsiirtoFailure
import fi.oph.kitu.tiedontuontischema.TiedonsiirtoSuccess
import fi.oph.kitu.tiedontuontischema.TiedonsiirtoValidation
import fi.oph.kitu.tiedontuontischema.YkiSuoritus
import fi.oph.kitu.util.TimeService
import fi.oph.kitu.util.validation.orThrowBadRequest
import fi.oph.kitu.util.validation.validate
import fi.oph.kitu.yki.Arviointitila.ARVIOITU
import fi.oph.kitu.yki.arvioijat.ArvioijarekisteriAsetukset
import fi.oph.kitu.yki.arvioijat.Tallennuslahde
import fi.oph.kitu.yki.arvioijat.YkiArvioija
import fi.oph.kitu.yki.arvioijat.YkiArvioijaColumn
import fi.oph.kitu.yki.arvioijat.YkiArvioijaParams
import fi.oph.kitu.yki.arvioijat.YkiArvioijaRepository
import fi.oph.kitu.yki.arvioijat.YkiArvioijaService
import fi.oph.kitu.yki.arvioijat.YkiArvioijaValidation
import fi.oph.kitu.yki.suoritukset.PoistaSuoritusError
import fi.oph.kitu.yki.suoritukset.YkiOppijanumeronKorjausRepository
import fi.oph.kitu.yki.suoritukset.YkiPoistettuOppijanumeroRepository
import fi.oph.kitu.yki.suoritukset.YkiSuoritusColumn
import fi.oph.kitu.yki.suoritukset.YkiSuoritusEntity
import fi.oph.kitu.yki.suoritukset.YkiSuoritusRepository
import fi.oph.kitu.yki.suoritukset.YkiSuoritusTilastoColumn
import fi.oph.kitu.yki.suoritukset.YkiTarkistusarvioinnitParams
import fi.oph.kitu.yki.suoritukset.YkiTarkistusarviointiColumn
import fi.oph.kitu.yki.suoritukset.YkiTarkistusarviointiTilastoColumn
import fi.oph.kitu.yki.suoritukset.YkiTarkistusarviointiTilastoValinnat
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.StatusCode
import io.swagger.v3.oas.annotations.Operation
import io.swagger.v3.oas.annotations.media.Content
import io.swagger.v3.oas.annotations.media.ExampleObject
import io.swagger.v3.oas.annotations.media.Schema
import io.swagger.v3.oas.annotations.responses.ApiResponse
import io.swagger.v3.oas.annotations.responses.ApiResponses
import io.swagger.v3.oas.annotations.tags.Tag
import jakarta.servlet.http.HttpSession
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.ModelAttribute
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody
import io.swagger.v3.oas.annotations.parameters.RequestBody as SwaggerRequestBody

@RestController
@RequestMapping("/yki/api")
@Tag(name = "Yleinen kielitutkinto")
class YkiApiController(
    private val service: YkiService,
    private val tiedonsiirtoValidation: TiedonsiirtoValidation,
    private val arvioijaValidation: YkiArvioijaValidation,
    private val ykiArvioijaRepository: YkiArvioijaRepository,
    private val ykiSuoritusRepository: YkiSuoritusRepository,
    private val ilmoittautumisjarjestelma: IlmoittautumisjarjestelmaService,
    private val arvioijaService: YkiArvioijaService,
    private val asetukset: ArvioijarekisteriAsetukset,
    private val timeService: TimeService,
    private val oppijanumeronKorjaukset: YkiOppijanumeronKorjausRepository,
    private val poistetutOppijanumerot: YkiPoistettuOppijanumeroRepository,
) {
    @GetMapping("/suoritukset", "/suoritus", produces = ["text/csv"])
    fun getSuorituksetAsCsv(
        @ModelAttribute params: YkiSuorituksetParams = YkiSuorituksetParams(),
        session: HttpSession? = null,
    ): ResponseEntity<StreamingResponseBody> =
        params.withRecalledSearch(session).let { withSearch ->
            csvAttachmentResponse<YkiSuoritusColumn, _>(
                filename = withSearch.csvFileName(),
                data =
                    service
                        .allSuorituksetIncludingOpiskeluoikeusOid(
                            withSearch.versionHistory,
                            service.extendFilterWithLinkedOidsOrThrow(withSearch.toFilter()),
                        ).let { if (withSearch.hetutTaydennetaan()) service.taydennaPuuttuvatHetut(it) else it },
                excludeTags = withSearch.excludeTags(),
            )
        }

    @GetMapping("/suoritukset/tilastot", produces = ["text/csv"])
    fun getSuoritustilastotAsCsv(
        @ModelAttribute params: YkiSuorituksetParams = YkiSuorituksetParams(),
        session: HttpSession? = null,
    ): ResponseEntity<StreamingResponseBody> =
        params.withRecalledSearch(session).let { withSearch ->
            val ryhmittely = withSearch.valittuRyhmittely()
            val (sarake, suunta) = withSearch.tilastoJarjestys()
            val sarakkeet = YkiSuoritusTilastoColumn.sarakkeet(ryhmittely)
            csvAttachmentResponse<YkiSuoritusTilastoColumn, _>(
                filename = withSearch.tilastoCsvFileName(),
                data =
                    YkiSuoritusTilastoColumn.jarjesta(
                        service.countSuorituksetRyhmittain(
                            service.extendFilterWithLinkedOidsOrThrow(withSearch.toFilter()),
                            withSearch.versionHistory,
                            ryhmittely,
                        ),
                        sarake,
                        suunta,
                    ),
                includeColumn = { it in sarakkeet },
            )
        }

    @GetMapping("/arvioijat", produces = ["text/csv"])
    fun getArvioijatCsv(
        @ModelAttribute params: YkiArvioijaParams = YkiArvioijaParams(),
    ): ResponseEntity<StreamingResponseBody> =
        csvAttachmentResponse<YkiArvioijaColumn, _>(
            filename = params.csvFileName(),
            data = arvioijaService.haeKaikki(params),
            excludeTags = params.excludeTags(),
        )

    @GetMapping("/tarkistusarvioinnit", produces = ["text/csv"])
    fun getTarkistusarvioinnitCsv(
        @ModelAttribute params: YkiTarkistusarvioinnitParams = YkiTarkistusarvioinnitParams(),
    ): ResponseEntity<StreamingResponseBody> =
        csvAttachmentResponse<YkiTarkistusarviointiColumn, _>(
            filename = params.csvFileName("yki_tarkistusarvioinnit"),
            data =
                service.findTarkistusarvioidut(
                    Arviointitila.TARKISTUSARVIOITU,
                    service.extendFilterWithLinkedOidsOrThrow(params.toFilter()),
                ),
            excludeTags = params.excludeTags(),
            includeColumn = { it != YkiTarkistusarviointiColumn.Hyvaksymispaiva },
        )

    @GetMapping("/tarkistusarvioinnit/hyvaksytyt", produces = ["text/csv"])
    fun getHyvaksytytTarkistusarvioinnitCsv(
        @ModelAttribute params: YkiTarkistusarvioinnitParams = YkiTarkistusarvioinnitParams(),
    ): ResponseEntity<StreamingResponseBody> =
        csvAttachmentResponse<YkiTarkistusarviointiColumn, _>(
            filename = params.csvFileName("yki_tarkistusarvioinnit_hyvaksytyt"),
            data =
                service.findTarkistusarvioidut(
                    Arviointitila.TARKISTUSARVIOINTI_HYVAKSYTTY,
                    service.extendFilterWithLinkedOidsOrThrow(params.toFilter()),
                ),
            excludeTags = params.excludeTags(),
        )

    @GetMapping("/tarkistusarvioinnit/tilastot", produces = ["text/csv"])
    fun getTarkistusarviointiTilastotCsv(
        @ModelAttribute params: YkiTarkistusarvioinnitParams = YkiTarkistusarvioinnitParams(),
        @ModelAttribute valinnat: YkiTarkistusarviointiTilastoValinnat = YkiTarkistusarviointiTilastoValinnat(),
    ): ResponseEntity<StreamingResponseBody> {
        val sarakkeet = YkiTarkistusarviointiTilastoColumn.sarakkeet(valinnat.valittuRyhmittely())
        return csvAttachmentResponse<YkiTarkistusarviointiTilastoColumn, _>(
            filename = valinnat.csvFileName(params),
            data =
                service.tarkistusarviointiTilastot(
                    valinnat,
                    service.extendFilterWithLinkedOidsOrThrow(params.toFilter()),
                ),
            includeColumn = { it in sarakkeet },
        )
    }

    @PostMapping("/suoritus")
    @Tag(name = "oauth2")
    @Operation(
        summary = "Yleisen kielitutkinnon suoritusten siirto Kielitutkintorekisteriin",
        requestBody =
            SwaggerRequestBody(
                description = "Yleisen kielitutkinnon suoritus",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = YkiSuoritus::class),
                        examples = [
                            ExampleObject(
                                name = "Ilmoittautunut",
                                externalValue = "/kielitutkinnot/schema-examples/yki-suoritus-ilmoittautunut.json",
                            ),
                            ExampleObject(
                                name = "Arvioitava",
                                externalValue = "/kielitutkinnot/schema-examples/yki-suoritus-arvioitava.json",
                            ),
                            ExampleObject(
                                name = "Arvioitu",
                                externalValue = "/kielitutkinnot/schema-examples/yki-suoritus-arvioitu.json",
                            ),
                            ExampleObject(
                                name = "Ei suoritusta",
                                externalValue = "/kielitutkinnot/schema-examples/yki-suoritus-ei-suoritusta.json",
                            ),
                            ExampleObject(
                                name = "Tarkistusarvioitava",
                                externalValue = "/kielitutkinnot/schema-examples/yki-suoritus-tarkistusarvioitava.json",
                            ),
                            ExampleObject(
                                name = "Tarkistusarvioitu",
                                externalValue = "/kielitutkinnot/schema-examples/yki-suoritus.json",
                            ),
                        ],
                    ),
                ],
            ),
    )
    @ApiResponses(
        value = [
            ApiResponse(
                responseCode = "200",
                description = "OK",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = TiedonsiirtoSuccess::class),
                        examples = [
                            ExampleObject(
                                name = "Onnistunut siirto",
                                externalValue = "/kielitutkinnot/schema-examples/tiedonsiirto-ok.json",
                            ),
                        ],
                    ),
                ],
            ),
            ApiResponse(
                responseCode = "400",
                description = "Virheellinen suorituksen rakenne",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = TiedonsiirtoFailure::class),
                        examples = [
                            ExampleObject(
                                name = "virheellinen henkilö-oid",
                                externalValue = "/kielitutkinnot/schema-examples/bad-request-invalid-oid.json",
                            ),
                        ],
                    ),
                ],
            ),
            ApiResponse(
                responseCode = "401",
                description = "Ei käyttöoikeuksia tai yritettiin siirtää väärän tyyppistä suoritusta",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = TiedonsiirtoFailure::class),
                        examples = [
                            ExampleObject(
                                name = "Ei oikeutta siirtää kyseistä suoritusta",
                                externalValue = "/kielitutkinnot/schema-examples/tiedonsiirto-forbidden-yki.json",
                            ),
                        ],
                    ),
                ],
            ),
        ],
    )
    fun postHenkilosuoritus(
        @RequestBody data: Henkilosuoritus<YkiSuoritus>,
    ): ResponseEntity<*> {
        val enrichedData = tiedonsiirtoValidation.validateAndEnrich(data).orThrowBadRequest()
        val saapunut =
            try {
                YkiSuoritusEntity.from(enrichedData)
            } catch (e: IllegalArgumentException) {
                return TiedonsiirtoFailure
                    .badRequest(e.message.toString())
                    .toResponseEntity()
                    .also {
                        val span = Span.current()
                        span.recordException(e)
                        span.setStatus(StatusCode.ERROR)
                    }
            }
        val entity =
            poistetutOppijanumerot.ilmanPoistettuaOppijanumeroa(
                oppijanumeronKorjaukset.find(saapunut.solkiId)?.sovella(saapunut) ?: saapunut,
            )

        Span
            .current()
            .setAttribute(
                "arvioitu",
                entity.arviointitila == ARVIOITU || entity.arviointitila == Arviointitila.TARKISTUSARVIOITU,
            ).setAttribute("tutkintopaiva", entity.tutkintopaiva.toString())
            .setAttribute("tutkintokieli", entity.tutkintokieli.name)
            .setAttribute("tutkintotaso", entity.tutkintotaso.name)
            .setAttribute("arviointitila", entity.arviointitila.name)

        val tallennettuLahde =
            ykiSuoritusRepository
                .findViimeisinLahdejarjestelmanTunnus(entity.solkiId)
                ?.let(Lahdejarjestelma::ofTunnus)
                ?.takeIf { it != Lahdejarjestelma.Unknown && it != Lahdejarjestelma.OPHTesti }
        if (tallennettuLahde != null && tallennettuLahde != Lahdejarjestelma.ofTunnus(entity.lahdejarjestelmanTunnus)) {
            return TiedonsiirtoFailure
                .conflict("Tunniste ${entity.solkiId} kuuluu lähdejärjestelmän $tallennettuLahde suoritukselle")
                .toResponseEntity()
        }

        val tallennettu = ykiSuoritusRepository.save(entity, false) != null
        Span.current().setAttribute("tallennettu", tallennettu)
        ilmoittautumisjarjestelma.sendArvioinninTila(entity)
        return TiedonsiirtoSuccess().toResponseEntity()
    }

    @DeleteMapping("/suoritus")
    @Tag(name = "oauth2")
    @Operation(
        summary = "Yleisen kielitutkinnon suorituksen poisto",
        description = """
            Kirjoittaa suoritukselle uuden version, jonka arviointitila on EI_SUORITUSTA ja jokaisen osakokeen
            arvosana 12 (Ei suoritusta). Suoritus ja sen aiemmat versiot säilyvät rekisterissä.
            Sallittu vain, kun suorituksen arviointitila on ILMOITTAUTUNUT. Jo poistetun suorituksen tila on
            EI_SUORITUSTA, joten sen uusi poisto palauttaa 409:n.
        """,
        requestBody =
            SwaggerRequestBody(
                description = """Suorituksen lähdejärjestelmän tunniste, esim. {"id": "183424", "lahde": "Solki"}""",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = LahdejarjestelmanTunniste::class),
                    ),
                ],
            ),
    )
    @ApiResponses(
        value = [
            ApiResponse(
                responseCode = "200",
                description = "Suoritus poistettu",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = TiedonsiirtoSuccess::class),
                        examples = [
                            ExampleObject(
                                name = "Onnistunut poisto",
                                externalValue = "/kielitutkinnot/schema-examples/tiedonsiirto-ok.json",
                            ),
                        ],
                    ),
                ],
            ),
            ApiResponse(
                responseCode = "400",
                description = "Virheellinen lähdejärjestelmän tunniste",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = TiedonsiirtoFailure::class),
                    ),
                ],
            ),
            ApiResponse(responseCode = "403", description = "Ei käyttöoikeuksia"),
            ApiResponse(
                responseCode = "404",
                description = "Tunnisteella ei löydy suoritusta",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = TiedonsiirtoFailure::class),
                    ),
                ],
            ),
            ApiResponse(
                responseCode = "409",
                description = "Suorituksen arviointitila ei ole ILMOITTAUTUNUT",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = TiedonsiirtoFailure::class),
                    ),
                ],
            ),
        ],
    )
    fun deleteHenkilosuoritus(
        @RequestBody tunniste: LahdejarjestelmanTunniste,
    ): ResponseEntity<*> =
        service.poistaSuoritus(tunniste.toTunnus()).fold(
            ifLeft = { virhe ->
                when (virhe) {
                    is PoistaSuoritusError.SuoritustaEiLoydy -> TiedonsiirtoFailure.notFound(virhe.message)
                    is PoistaSuoritusError.TilaEstaaPoiston -> TiedonsiirtoFailure.conflict(virhe.message)
                }.toResponseEntity()
            },
            ifRight = { TiedonsiirtoSuccess().toResponseEntity() },
        )

    @PostMapping("/arvioija")
    @Tag(name = "oauth2")
    @Operation(
        summary = "Yleisen kielitutkinnon arvioijan siirto Kielitutkintorekisteriin",
        requestBody =
            SwaggerRequestBody(
                description = "Yleisen kielitutkinnon arvioija",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = YkiArvioija::class),
                        examples = [
                            ExampleObject(
                                name = "Yleisen kielitutkinnon arvioija",
                                externalValue = "/kielitutkinnot/schema-examples/yki-arvioija.json",
                            ),
                        ],
                    ),
                ],
            ),
    )
    @ApiResponses(
        value = [
            ApiResponse(
                responseCode = "200",
                description = "OK",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = TiedonsiirtoSuccess::class),
                        examples = [
                            ExampleObject(
                                name = "Onnistunut siirto",
                                externalValue = "/kielitutkinnot/schema-examples/tiedonsiirto-ok.json",
                            ),
                        ],
                    ),
                ],
            ),
            ApiResponse(
                responseCode = "400",
                description = "Virheellinen arvioijan rakenne",
                content = [
                    Content(
                        mediaType = "application/json",
                        schema = Schema(implementation = TiedonsiirtoFailure::class),
                        examples = [
                            ExampleObject(
                                name = "Puuttuva kenttä",
                                externalValue =
                                    "/kielitutkinnot/schema-examples/bad-request-arvioija-missing-value.json",
                            ),
                        ],
                    ),
                ],
            ),
        ],
    )
    fun postArvioija(
        @RequestBody arvioija: YkiArvioija,
    ): ResponseEntity<*> {
        val validatedArvioija = arvioijaValidation.validate(arvioija).orThrowBadRequest()

        return if (asetukset.integraatioKaytossa) {
            paivitaYhteystiedot(validatedArvioija)
        } else {
            // Siirtymavaihe: kitu ei ole viela master, joten Solkin koko payload otetaan vastaan.
            ykiArvioijaRepository.tallennaSolkinLahetys(validatedArvioija, timeService.today())
            TiedonsiirtoSuccess().toResponseEntity()
        }
    }

    /**
     * Kavennettu sisaantulo (§4.2): kitun ollessa master Solki saa paivittaa vain yhteystiedot.
     * Nimet omistaa ONR ja arviointioikeudet kitu, joten muu payload ohitetaan. Tuntematonta
     * arvioijaa ei luoda: kitu paattaa kuka rekisterissa on.
     */
    private fun paivitaYhteystiedot(arvioija: YkiArvioija): ResponseEntity<*> {
        val olemassaoleva =
            ykiArvioijaRepository.findByArvioijaOid(arvioija.arvioijaOid)
                ?: return TiedonsiirtoFailure
                    .badRequest("Arvioijaa ${arvioija.arvioijaOid} ei ole rekisterissa")
                    .toResponseEntity()

        ykiArvioijaRepository.tallenna(
            olemassaoleva.copy(
                sahkopostiosoite = arvioija.sahkopostiosoite,
                katuosoite = arvioija.katuosoite,
                postinumero = arvioija.postinumero,
                postitoimipaikka = arvioija.postitoimipaikka,
            ),
            lahde = Tallennuslahde.SOLKI,
        )

        return TiedonsiirtoSuccess().toResponseEntity()
    }
}
