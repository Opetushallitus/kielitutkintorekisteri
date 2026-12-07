package fi.oph.kitu.kotoutumiskoulutus

import fi.oph.kitu.html.table.pagination
import fi.oph.kitu.jdbc.SortDirection
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuorituksetPage
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuorituksetParams
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritus
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritusColumn
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritusPage
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritusService
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.error.KielitestiErrorService
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.error.KielitestiSuoritusErrorColumn
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.error.KielitestiSuoritusErrorPage
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.sortByOrgName
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.organisaatiot.OrganisaatioService
import fi.oph.kitu.webmvc.Links
import fi.oph.kitu.webmvc.ResourceNotFoundException
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.stereotype.Controller
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.ModelAttribute
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import java.net.URI

@Controller
@RequestMapping("/koto-kielitesti", produces = ["text/html"])
class KielitestiViewController(
    private val suoritusService: KielitestiSuoritusService,
    private val errorService: KielitestiErrorService,
    private val organisaatioService: OrganisaatioService,
) {
    @GetMapping("/suoritukset")
    fun suorituksetView(
        @ModelAttribute
        params: KielitestiSuorituksetParams = KielitestiSuorituksetParams(),
    ): ResponseEntity<String> {
        val organisaatiot = organisaatioService.getOrganisaatiot()
        val filter = params.toFilter()
        val suoritukset = suoritusService.getSuoritukset(filter, params.toOrder())
        val numberOfSuoritukset = suoritusService.countSuoritukset(filter)

        return ResponseEntity.ok(
            KielitestiSuorituksetPage.render(
                suoritukset =
                    suoritukset
                        .map { it.copy(oppilaitos = organisaatiot.nimet[it.oppilaitosOid]?.fi) }
                        .let {
                            when (params.sortColumn) {
                                KielitestiSuoritusColumn.Oppilaitos -> {
                                    it.sortByOrgName(
                                        params.sortDirection,
                                        organisaatiot,
                                    )
                                }

                                else -> {
                                    it
                                }
                            }
                        },
                errorsCount = errorService.countErrors(),
                filterParams = params,
                numberOfSuoritukset = numberOfSuoritukset,
                pagination =
                    params.pagination(numberOfSuoritukset),
                varhaisinSuorituspaiva = suoritusService.findVarhaisinSuorituspaiva(),
            ),
        )
    }

    @GetMapping("/suoritukset/{id}", produces = ["text/html"])
    fun suoritusView(
        @PathVariable id: Int,
    ): ResponseEntity<String> {
        val suoritus = suoritusService.findSuoritusById(id) ?: throw KielitestiSuoritusNotFoundError()
        val oppijanumero =
            suoritus.oppijanumero
                ?: return ResponseEntity.ok(
                    KielitestiSuoritusPage.render(listOf(suoritus), suoritus, organisaatioService.getOrganisaatiot()),
                )
        return ResponseEntity
            .status(HttpStatus.FOUND)
            .location(URI.create(Links.Kielitesti.oppija(oppijanumero, id)))
            .build()
    }

    @GetMapping("/oppijat/{oppijanumero}", produces = ["text/html"])
    fun oppijaView(
        @PathVariable oppijanumero: String,
        @RequestParam(required = false) suoritus: Int? = null,
    ): ResponseEntity<String> {
        val oid = Oid.parse(oppijanumero).getOrNull() ?: throw KielitestiSuoritusNotFoundError()
        val suoritukset = suoritusService.getOppijanSuoritukset(oid)
        val valittu =
            (
                if (suoritus != null) {
                    suoritukset.find { it.id == suoritus } ?: suoritukset.viimeisinVersio(suoritus)
                } else {
                    suoritukset.lastOrNull { it.completed } ?: suoritukset.firstOrNull()
                }
            ) ?: throw KielitestiSuoritusNotFoundError()
        suoritusService.kirjaaKatselu(valittu)

        return ResponseEntity.ok(
            KielitestiSuoritusPage.render(suoritukset, valittu, organisaatioService.getOrganisaatiot()),
        )
    }

    private fun List<KielitestiSuoritus>.viimeisinVersio(vanhanVersionId: Int): KielitestiSuoritus? =
        suoritusService.findSuoritusById(vanhanVersionId)?.takeIf { it.completed }?.let { vanha ->
            find {
                it.completed &&
                    it.kurssiId == vanha.kurssiId &&
                    it.oppijanumero == vanha.oppijanumero &&
                    it.suoritusaika == vanha.suoritusaika
            }
        }

    @GetMapping("/suoritukset/virheet")
    fun virheetView(
        sortColumn: KielitestiSuoritusErrorColumn = KielitestiSuoritusErrorColumn.VirheenLuontiaika,
        sortDirection: SortDirection = SortDirection.DESC,
    ): ResponseEntity<String> =
        ResponseEntity.ok(
            KielitestiSuoritusErrorPage.render(
                sortColumn = sortColumn,
                sortDirection = sortDirection,
                errors = errorService.getErrors(sortColumn, sortDirection),
            ),
        )
}

class KielitestiSuoritusNotFoundError : ResourceNotFoundException("Kielitestin suoritusta ei löytynyt")
