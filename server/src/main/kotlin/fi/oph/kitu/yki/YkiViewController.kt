package fi.oph.kitu.yki
import fi.oph.kitu.html.KituRequest
import fi.oph.kitu.html.ViewMessage
import fi.oph.kitu.html.ViewMessageData
import fi.oph.kitu.html.ViewMessageType
import fi.oph.kitu.html.table.httpParams
import fi.oph.kitu.html.table.pagination
import fi.oph.kitu.i18n.LocalizationService
import fi.oph.kitu.i18n.UiText
import fi.oph.kitu.ilmoittautumisjarjestelma.IlmoittautumisjarjestelmaService
import fi.oph.kitu.koski.KoskiErrorService
import fi.oph.kitu.koski.KoskiYkiMappingError
import fi.oph.kitu.koski.KoskiYkiRequestMapper
import fi.oph.kitu.koski.YkiMappingId
import fi.oph.kitu.oppijanumero.OppijanumeroService
import fi.oph.kitu.util.TimeService
import fi.oph.kitu.webmvc.Links
import fi.oph.kitu.webmvc.ResourceNotFoundException
import fi.oph.kitu.yki.suoritukset.OppijanumeronVaihtoTila
import fi.oph.kitu.yki.suoritukset.YkiOppijanumeronVaihtoDialogit
import fi.oph.kitu.yki.suoritukset.YkiOppijanumeronVaihtoService
import fi.oph.kitu.yki.suoritukset.YkiSuorituksetPage
import fi.oph.kitu.yki.suoritukset.YkiSuoritusEntity
import fi.oph.kitu.yki.suoritukset.YkiSuoritusPage
import fi.oph.kitu.yki.suoritukset.YkiSuoritusTilastoColumn
import fi.oph.kitu.yki.suoritukset.YkiSuoritusTilastotPage
import fi.oph.kitu.yki.suoritukset.YkiTarkistusarvioinnitPage
import fi.oph.kitu.yki.suoritukset.YkiTarkistusarvioinnitParams
import fi.oph.kitu.yki.suoritukset.YkiTarkistusarviointiTilastoValinnat
import fi.oph.kitu.yki.suoritukset.YkiTarkistusarviointiTilastotPage
import fi.oph.kitu.yki.suoritukset.error.YkiKoskiErrors
import jakarta.servlet.http.HttpSession
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.security.web.csrf.CsrfToken
import org.springframework.stereotype.Controller
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.ModelAttribute
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.servlet.view.RedirectView
import java.net.URI
import java.time.LocalDate

@Controller
@RequestMapping("/yki")
class YkiViewController(
    private val ykiService: YkiService,
    private val koskiErrorService: KoskiErrorService,
    private val koskiYkiRequestMapper: KoskiYkiRequestMapper,
    private val ilmoittautumisjarjestelma: IlmoittautumisjarjestelmaService,
    private val oppijanumeroService: OppijanumeroService,
    private val localizationService: LocalizationService,
    private val timeService: TimeService,
    private val oppijanumeronVaihtoService: YkiOppijanumeronVaihtoService,
) {
    @GetMapping("/suoritukset/{id}", produces = ["text/html"])
    fun suoritusView(
        @PathVariable id: Int,
    ): ResponseEntity<String> = renderSuoritus(id, null)

    @GetMapping("/suoritukset/{id}/oppijanumero", produces = ["text/html"])
    fun oppijanumeronVaihtoView(
        @PathVariable id: Int,
        @RequestParam(name = YkiOppijanumeronVaihtoDialogit.OPPIJANUMERO, required = false) oppijanumero: String?,
    ): ResponseEntity<String> {
        val suoritus = ykiService.findSuoritusById(id) ?: throw YkiSuoritusNotFoundError()
        val syotetty = oppijanumero.orEmpty()
        val tila =
            oppijanumeronVaihtoService
                .esikatsele(suoritus, syotetty)
                .fold(
                    ifLeft = { OppijanumeronVaihtoTila.Syotto(syotetty, it.viesti) },
                    ifRight = { OppijanumeronVaihtoTila.Vahvistus(it) },
                )
        return renderSuoritus(id, tila, suoritus)
    }

    @PostMapping("/suoritukset/{id}/oppijanumero", produces = ["text/html"])
    fun vaihdaOppijanumero(
        @PathVariable id: Int,
        @RequestParam(name = YkiOppijanumeronVaihtoDialogit.OPPIJANUMERO) oppijanumero: String,
        @RequestParam(name = YkiOppijanumeronVaihtoDialogit.VAHVISTETTU_OPPIJANUMERO) vahvistettu: String,
    ): ResponseEntity<String> {
        val suoritus = ykiService.findSuoritusById(id) ?: throw YkiSuoritusNotFoundError()
        return oppijanumeronVaihtoService
            .vaihda(suoritus, oppijanumero, vahvistettu)
            .fold(
                ifLeft = { renderSuoritus(id, OppijanumeronVaihtoTila.Syotto(oppijanumero, it.viesti), suoritus) },
                ifRight = { uusiId ->
                    ResponseEntity
                        .status(HttpStatus.SEE_OTHER)
                        .location(URI.create(Links.Yki.suoritus(uusiId)))
                        .build()
                },
            )
    }

    private fun renderSuoritus(
        id: Int,
        oppijanumeronVaihto: OppijanumeronVaihtoTila?,
        haettu: YkiSuoritusEntity? = null,
    ): ResponseEntity<String> {
        val suoritus = haettu ?: ykiService.findSuoritusById(id)
        return suoritus?.let {
            val viimeisinSuoritus = ykiService.findViimeisinBySolkiId(suoritus.solkiId)
            val opiskeluoikeusOid = ykiService.findOpiskeluoikeusOid(suoritus.solkiId)
            val (koskiError, koskiSiirronEstonSyyt) =
                if (suoritus.id == viimeisinSuoritus.id) {
                    Pair(
                        koskiErrorService.findById(YkiMappingId(suoritus.solkiId)),
                        when (val left = koskiYkiRequestMapper.ykiSuoritusToKoskiRequest(suoritus).leftOrNull()) {
                            is KoskiYkiMappingError.EstoSyyt -> left.syyt
                            else -> null
                        },
                    )
                } else {
                    Pair(null, null)
                }
            val henkilo =
                suoritus.suorittajanOID?.let { oppijanumeroService.getHenkiloByHenkiloOid(it) }
            val t = localizationService.translationBuilder().koodistot("maatjavaltiot1", "maatjavaltiot2").build()
            ResponseEntity.ok(
                YkiSuoritusPage.render(
                    henkilo,
                    suoritus = it,
                    viimeisinSuoritus,
                    koskiError,
                    koskiSiirronEstonSyyt,
                    opiskeluoikeusOid,
                    t,
                    oppijanumeronVaihto,
                ),
            )
        } ?: throw YkiSuoritusNotFoundError()
    }

    @GetMapping("/suoritukset", produces = ["text/html"])
    fun suorituksetGetView(
        @ModelAttribute params: YkiSuorituksetParams = YkiSuorituksetParams(),
        session: HttpSession? = null,
    ): ResponseEntity<String> =
        handleSuorituksetView(
            params.withRecalledSearch(session),
            KituRequest.currentCsrfToken(),
        )

    @PostMapping("/suoritukset", produces = ["text/html"])
    fun suorituksetPostView(
        @ModelAttribute params: YkiSuorituksetParams,
        csrfToken: CsrfToken? = KituRequest.currentCsrfToken(),
        session: HttpSession,
    ): ResponseEntity<String> {
        session.setAttribute(YKI_SEARCH_KEY, params.search)
        return handleSuorituksetView(params, csrfToken)
    }

    private fun handleSuorituksetView(
        params: YkiSuorituksetParams,
        csrfToken: CsrfToken?,
    ): ResponseEntity<String> {
        val extended = ykiService.extendFilterWithLinkedOids(params.toFilter())
        val sivu =
            ykiService.findSuorituksetSivu(
                extended.filter,
                params.toListOrder(),
                params.versionHistory,
                params.sivunKoko,
                offset = params.sivunKoko * (params.sivu - 1),
            )
        return ResponseEntity.ok(
            YkiSuorituksetPage.render(
                suoritukset = sivu.suoritukset,
                totalSuoritukset = sivu.kokonaismaara,
                filterParams = params,
                pagination =
                    params.pagination(sivu.kokonaismaara.toInt()),
                koskiErrorsCount = koskiErrorService.countByEntity(YkiMappingId.ENTITY, false).toLong(),
                csrfToken = csrfToken,
                varhaisinTutkintopaiva = ykiService.findVarhaisinTutkintopaiva(),
                warning = if (extended.oppijanumeroUnavailable) ONR_UNAVAILABLE_WARNING else null,
            ),
        )
    }

    @GetMapping("/suoritukset/tilastot", produces = ["text/html"])
    fun tilastotGetView(
        @ModelAttribute params: YkiSuorituksetParams = YkiSuorituksetParams(),
        session: HttpSession? = null,
    ): ResponseEntity<String> =
        handleTilastotView(
            params.withRecalledSearch(session),
            KituRequest.currentCsrfToken(),
        )

    @PostMapping("/suoritukset/tilastot", produces = ["text/html"])
    fun tilastotPostView(
        @ModelAttribute params: YkiSuorituksetParams,
        csrfToken: CsrfToken? = KituRequest.currentCsrfToken(),
        session: HttpSession,
    ): ResponseEntity<String> {
        session.setAttribute(YKI_SEARCH_KEY, params.search)
        return handleTilastotView(params, csrfToken)
    }

    private fun handleTilastotView(
        params: YkiSuorituksetParams,
        csrfToken: CsrfToken?,
    ): ResponseEntity<String> {
        val extended = ykiService.extendFilterWithLinkedOids(params.toFilter())
        val (sarake, suunta) = params.tilastoJarjestys()
        return ResponseEntity.ok(
            YkiSuoritusTilastotPage.render(
                tilastot =
                    YkiSuoritusTilastoColumn.jarjesta(
                        ykiService.countSuorituksetRyhmittain(
                            extended.filter,
                            params.versionHistory,
                            params.valittuRyhmittely(),
                        ),
                        sarake,
                        suunta,
                    ),
                filterParams = params,
                csrfToken = csrfToken,
                varhaisinTutkintopaiva = ykiService.findVarhaisinTutkintopaiva(),
                warning = if (extended.oppijanumeroUnavailable) ONR_UNAVAILABLE_WARNING else null,
            ),
        )
    }

    @GetMapping("/koski-virheet", produces = ["text/html"])
    fun koskiVirheetView(hidden: Boolean = false): ResponseEntity<String> {
        val errors = koskiErrorService.findAllByEntity(YkiMappingId.ENTITY, hidden)
        val hiddenCount = if (hidden) null else koskiErrorService.countByEntity(YkiMappingId.ENTITY, true)
        val suoritusIds = errors.mapNotNull { YkiMappingId.parse(it.id)?.suoritusId }

        return ResponseEntity.ok(
            YkiKoskiErrors.render(
                errors = errors,
                suoritukset = ykiService.findLatestBySolkiIds(suoritusIds),
                hiddenCount = hiddenCount,
            ),
        )
    }

    @PostMapping("/koski-virheet/piilota/{suoritusId}/{hidden}", produces = ["text/html"])
    fun hideKoskiVirheet(
        @PathVariable suoritusId: Int,
        @PathVariable hidden: Boolean,
    ): RedirectView {
        koskiErrorService.setHidden(
            id = YkiMappingId(suoritusId),
            hidden = hidden,
        )
        return RedirectView(Links.Yki.koskiVirheet())
    }

    @GetMapping("/tarkistusarvioinnit", produces = ["text/html"])
    fun tarkistusArvioinnitView(
        @ModelAttribute params: YkiTarkistusarvioinnitParams = YkiTarkistusarvioinnitParams(),
        viewMessage: ViewMessage? = null,
    ): ResponseEntity<String> {
        val extended = ykiService.extendFilterWithLinkedOids(params.toFilter())
        val sivu = ykiService.findTarkistusarvioidutSivu(Arviointitila.TARKISTUSARVIOITU, extended.filter)
        return ResponseEntity.ok(
            YkiTarkistusarvioinnitPage.render(
                suoritukset = sivu.suoritukset,
                pagination = params.pagination(sivu),
                params = params,
                message = viewMessage?.consume(),
                oletuspaiva = timeService.today(),
                warning = if (extended.oppijanumeroUnavailable) ONR_UNAVAILABLE_WARNING else null,
            ),
        )
    }

    @GetMapping("/tarkistusarvioinnit/hyvaksytyt", produces = ["text/html"])
    fun hyvaksytytTarkistusArvioinnitView(
        @ModelAttribute params: YkiTarkistusarvioinnitParams = YkiTarkistusarvioinnitParams(),
        viewMessage: ViewMessage? = null,
    ): ResponseEntity<String> {
        val extended = ykiService.extendFilterWithLinkedOids(params.toFilter())
        val sivu = ykiService.findTarkistusarvioidutSivu(Arviointitila.TARKISTUSARVIOINTI_HYVAKSYTTY, extended.filter)
        return ResponseEntity.ok(
            YkiTarkistusarvioinnitPage.renderHyvaksytyt(
                suoritukset = sivu.suoritukset,
                pagination = params.pagination(sivu),
                params = params,
                message = viewMessage?.consume(),
                oletuspaiva = timeService.today(),
                warning = if (extended.oppijanumeroUnavailable) ONR_UNAVAILABLE_WARNING else null,
            ),
        )
    }

    @GetMapping("/tarkistusarvioinnit/tilastot", produces = ["text/html"])
    fun tarkistusarviointiTilastotView(
        @ModelAttribute params: YkiTarkistusarvioinnitParams = YkiTarkistusarvioinnitParams(),
        @ModelAttribute valinnat: YkiTarkistusarviointiTilastoValinnat = YkiTarkistusarviointiTilastoValinnat(),
    ): ResponseEntity<String> {
        val extended = ykiService.extendFilterWithLinkedOids(params.toFilter())
        return ResponseEntity.ok(
            YkiTarkistusarviointiTilastotPage.render(
                rivit = ykiService.tarkistusarviointiTilastot(valinnat, extended.filter),
                params = params,
                valinnat = valinnat,
                warning = if (extended.oppijanumeroUnavailable) ONR_UNAVAILABLE_WARNING else null,
            ),
        )
    }

    @PostMapping("/tarkistusarvioinnit")
    fun hyvaksyTarkistusArvioinnit(
        @RequestParam suoritukset: List<Int>? = null,
        @RequestParam hyvaksyttyPvm: LocalDate? = null,
        viewMessage: ViewMessage? = null,
        @ModelAttribute params: YkiTarkistusarvioinnitParams = YkiTarkistusarvioinnitParams(),
    ): RedirectView {
        hyvaksyTarkistusarvioinnit(suoritukset, hyvaksyttyPvm, viewMessage)
        return RedirectView(Links.Yki.tarkistusArvioinnit() + httpParams(params.toMap()))
    }

    @PostMapping("/tarkistusarvioinnit/hyvaksytyt")
    fun korjaaHyvaksytytTarkistusArvioinnit(
        @RequestParam suoritukset: List<Int>? = null,
        @RequestParam hyvaksyttyPvm: LocalDate? = null,
        viewMessage: ViewMessage? = null,
        @ModelAttribute params: YkiTarkistusarvioinnitParams = YkiTarkistusarvioinnitParams(),
    ): RedirectView {
        hyvaksyTarkistusarvioinnit(suoritukset, hyvaksyttyPvm, viewMessage)
        return RedirectView(Links.Yki.hyvaksytytTarkistusArvioinnit() + httpParams(params.toMap()))
    }

    private fun hyvaksyTarkistusarvioinnit(
        suoritukset: List<Int>?,
        hyvaksyttyPvm: LocalDate?,
        viewMessage: ViewMessage?,
    ) {
        suoritukset?.let {
            ykiService
                .hyvaksyTarkistusarvioinnit(
                    suoritusIds = suoritukset,
                    pvm = hyvaksyttyPvm,
                ).fold(
                    ifLeft = { error -> viewMessage?.showError(error.message) },
                    ifRight = { updated ->
                        viewMessage?.showSuccess(
                            if (updated > 1) {
                                "$updated tarkistusarviointia merkitty hyväksytyksi"
                            } else {
                                "1 tarkistusarviointi merkitty hyväksytyksi"
                            },
                        )
                        ilmoittautumisjarjestelma.sendAllUpdatedArvioinninTilat()
                    },
                )
        }
    }

    companion object {
        const val YKI_SEARCH_KEY = "YkiSearch"

        private val ONR_UNAVAILABLE_WARNING: ViewMessageData
            get() = ViewMessageData(UiText.Yki.onrEiYhteytta.toString(), ViewMessageType.WARNING)
    }
}

fun YkiSuorituksetParams.withRecalledSearch(session: HttpSession?): YkiSuorituksetParams =
    copy(
        search =
            if (recallSearch) {
                session?.getAttribute(YkiViewController.YKI_SEARCH_KEY) as? String ?: ""
            } else {
                ""
            },
    )

class YkiSuoritusNotFoundError : ResourceNotFoundException("YKI-suoritusta ei löytynyt")
