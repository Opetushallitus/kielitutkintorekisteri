package fi.oph.kitu.kotoutumiskoulutus.suoritukset

import fi.oph.kitu.oid.Oid
import fi.oph.kitu.oppijanumero.OppijanumeroService
import fi.oph.kitu.util.result.getOrThrow
import io.opentelemetry.api.trace.Span
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.stereotype.Service

@Service
class KotoOppijanumeroLinkitystenPaivitys(
    private val repository: KotoOppijanumeroLinkitysRepository,
    private val oppijanumeroService: OppijanumeroService,
) {
    @WithSpan
    fun paivita(): Map<Oid, Oid> {
        val oppijanumerot = repository.findSuoritustenOppijanumerot()
        val linkitykset =
            oppijanumeroService
                .getHenkilotByHenkiloOids(oppijanumerot)
                .getOrThrow()
                .mapNotNull { (oppijanumero, henkilo) ->
                    Oid
                        .parse(henkilo.oidHenkilo)
                        .getOrNull()
                        ?.takeIf { it != oppijanumero }
                        ?.let { oppijanumero to it }
                }.toMap()

        repository.korvaa(linkitykset)

        Span
            .current()
            .setAttribute("oppijanumeroitaTarkistettu", oppijanumerot.size.toLong())
            .setAttribute("linkityksia", linkitykset.size.toLong())
        return linkitykset
    }
}
