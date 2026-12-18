package fi.oph.kitu.yki

import arrow.core.Either
import arrow.core.raise.either
import arrow.core.raise.ensure
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.koski.KoskiClient
import fi.oph.kitu.koski.KoskiYkiMappingError
import fi.oph.kitu.koski.KoskiYkiRequestMapper
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.util.TimeService
import fi.oph.kitu.yki.suoritukset.YkiSuoritusRepository
import io.opentelemetry.api.trace.Span
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.security.core.context.SecurityContextHolder
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.stereotype.Service
import org.springframework.web.client.RestClientException

data class VirheellisenOppijanumeronPoisto(
    val solkiId: Int,
    val oppijanumero: Oid,
    val kuivaharjoitus: Boolean,
    val versioita: Int,
    val mitatoityOpiskeluoikeus: Oid?,
)

sealed interface VirheellisenOppijanumeronPoistoVirhe {
    val message: String

    data class EiLoydy(
        val solkiId: Int,
        val oppijanumero: Oid,
    ) : VirheellisenOppijanumeronPoistoVirhe {
        override val message =
            "Suoritukselta $solkiId ei löydy versiota oppijanumerolla $oppijanumero. Se on voitu jo poistaa."
    }

    data class MuunnosEpaonnistui(
        override val message: String,
    ) : VirheellisenOppijanumeronPoistoVirhe

    data class KoskiHylkasi(
        override val message: String,
    ) : VirheellisenOppijanumeronPoistoVirhe
}

@Service
class YkiVirheellinenOppijanumeroService(
    private val suoritusRepository: YkiSuoritusRepository,
    private val koskiClient: KoskiClient,
    private val koskiYkiRequestMapper: KoskiYkiRequestMapper,
    private val auditLogger: AuditLogger,
    private val timeService: TimeService,
) {
    @WithSpan
    fun poista(
        solkiId: Int,
        oppijanumero: Oid,
        kuivaharjoitus: Boolean,
    ): Either<VirheellisenOppijanumeronPoistoVirhe, VirheellisenOppijanumeronPoisto> =
        either {
            Span.current().setAttribute("poisto.kuivaharjoitus", kuivaharjoitus)
            val versioita = suoritusRepository.countVersiotOppijanumerolla(solkiId, oppijanumero)
            ensure(versioita > 0) { VirheellisenOppijanumeronPoistoVirhe.EiLoydy(solkiId, oppijanumero) }

            val siirretty = suoritusRepository.findKoskeenSiirrettyVersio(solkiId, oppijanumero)
            val opiskeluoikeus = siirretty?.koskiOpiskeluoikeus
            val mitatointi =
                siirretty?.let {
                    koskiYkiRequestMapper
                        .ykiSuoritusToKoskiRequest(it)
                        .mapLeft { virhe -> VirheellisenOppijanumeronPoistoVirhe.MuunnosEpaonnistui(virhe.kuvaus()) }
                        .bind()
                        .mitatoi(timeService.today())
                }

            if (!kuivaharjoitus) {
                if (mitatointi != null) {
                    Either
                        .catch { koskiClient.put(mitatointi) }
                        .mapLeft { e ->
                            val viesti = (e as? RestClientException)?.message ?: e.toString()
                            VirheellisenOppijanumeronPoistoVirhe.KoskiHylkasi(
                                "KOSKI-järjestelmä hylkäsi mitätöinnin: $viesti",
                            )
                        }.bind()
                }
                auditoi(solkiId, oppijanumero, opiskeluoikeus)
                suoritusRepository.poistaVirheellinenOppijanumero(
                    solkiId,
                    oppijanumero,
                    opiskeluoikeus,
                    timeService.now(),
                )
            }

            VirheellisenOppijanumeronPoisto(
                solkiId = solkiId,
                oppijanumero = oppijanumero,
                kuivaharjoitus = kuivaharjoitus,
                versioita = versioita,
                mitatoityOpiskeluoikeus = opiskeluoikeus,
            )
        }

    private fun auditoi(
        solkiId: Int,
        oppijanumero: Oid,
        opiskeluoikeus: Oid?,
    ) {
        val jwtSubject = (SecurityContextHolder.getContext().authentication?.principal as? Jwt)?.subject
        auditLogger.logAllInternalOnly("Yki suorituksen virheellinen oppijanumero poistettu", listOf(solkiId)) {
            arrayOf(
                "suoritus.solki_id" to it,
                "suoritus.suorittajan_oid" to oppijanumero,
                "koski.mitatoity_opiskeluoikeus" to opiskeluoikeus,
                "auth.principal_oid" to jwtSubject,
            )
        }
    }
}

private fun KoskiYkiMappingError.kuvaus(): String =
    when (this) {
        is KoskiYkiMappingError.EstoSyyt -> "Suoritusta ei voi muuntaa KOSKI-pyynnöksi: ${syyt.joinToString("; ")}"
        is KoskiYkiMappingError.InvalidArvosana -> "Suorituksen muuntaminen epäonnistui: ${cause.message}"
        is KoskiYkiMappingError.InvalidKoodistoValue -> "Suorituksen muuntaminen epäonnistui: ${cause.message}"
    }
