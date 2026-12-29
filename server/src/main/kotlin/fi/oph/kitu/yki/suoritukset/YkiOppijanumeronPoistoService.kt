package fi.oph.kitu.yki.suoritukset

import arrow.core.getOrElse
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.koski.KoskiClient
import fi.oph.kitu.koski.KoskiErrorService
import fi.oph.kitu.koski.KoskiRequest
import fi.oph.kitu.koski.KoskiYkiRequestMapper
import fi.oph.kitu.koski.YkiMappingId
import fi.oph.kitu.oid.Oid
import fi.oph.kitu.util.TimeService
import io.opentelemetry.api.trace.Span
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.support.TransactionTemplate

@Service
class YkiOppijanumeronPoistoService(
    private val suoritusRepository: YkiSuoritusRepository,
    private val poistettuRepository: YkiPoistettuOppijanumeroRepository,
    private val koskiClient: KoskiClient,
    private val koskiYkiRequestMapper: KoskiYkiRequestMapper,
    private val koskiErrors: KoskiErrorService,
    private val auditLogger: AuditLogger,
    private val timeService: TimeService,
    private val transactionTemplate: TransactionTemplate,
) {
    private val logger = LoggerFactory.getLogger(javaClass)

    @WithSpan
    fun poistaJonossaOlevat(): Int {
        val tulokset = poistettuRepository.findKasittelemattomatPyynnot().map(::poista)
        val epaonnistui = tulokset.count { !it }
        Span.current().apply {
            setAttribute("oppijanumeronPoisto.kasitelty", tulokset.count { it }.toLong())
            setAttribute("oppijanumeronPoisto.epaonnistui", epaonnistui.toLong())
        }
        check(epaonnistui == 0) {
            "$epaonnistui oppijanumeron poisto epäonnistui, ks. yki_oppijanumeron_poistopyynto.virhe"
        }
        return tulokset.size
    }

    private fun poista(oppijanumero: Oid): Boolean {
        val virheet =
            suoritusRepository.findSolkiIdtOppijanumerolla(oppijanumero).mapNotNull { solkiId ->
                try {
                    poistaSuoritukselta(solkiId, oppijanumero)
                    null
                } catch (e: Exception) {
                    logger.error("Oppijanumeron poisto YKI-suoritukselta $solkiId epäonnistui", e)
                    "$solkiId: ${e.message ?: e}"
                }
            }

        if (virheet.isEmpty()) {
            poistettuRepository.merkitseKasitellyksi(oppijanumero, timeService.now())
        } else {
            poistettuRepository.merkitseEpaonnistuneeksi(oppijanumero, virheet.joinToString("\n"))
        }
        return virheet.isEmpty()
    }

    private fun poistaSuoritukselta(
        solkiId: Int,
        oppijanumero: Oid,
    ) {
        val mitatoinnit =
            suoritusRepository
                .findKoskeenSiirretytVersiot(solkiId, oppijanumero)
                .map { versio -> versio.koskiOpiskeluoikeus!! to mitatointi(versio) }

        mitatoinnit.forEach { (opiskeluoikeus, pyynto) ->
            koskiClient.put(pyynto)
            suoritusRepository.merkitseOpiskeluoikeusMitatoiduksi(solkiId, opiskeluoikeus, timeService.now())
        }

        transactionTemplate.executeWithoutResult {
            suoritusRepository.poistaOppijanumero(solkiId, oppijanumero)
            check(suoritusRepository.findOpiskeluoikeudetIlmanOppijanumeroa(solkiId).isEmpty()) {
                "Suoritus siirtyi KOSKI-järjestelmään kesken poiston, yritä uudelleen"
            }
            poistettuRepository.tallennaPoistettu(solkiId, oppijanumero, timeService.now())
            koskiErrors.reset(YkiMappingId(solkiId))
            auditLogger.logAllInternalOnly("Yki suorituksen oppijanumero poistettu", listOf(solkiId)) {
                arrayOf(
                    "suoritus.solki_id" to it,
                    "suoritus.suorittajan_oid" to oppijanumero,
                    "koski.mitatoidyt_opiskeluoikeudet" to
                        mitatoinnit.joinToString(",") { (opiskeluoikeus, _) -> opiskeluoikeus.toString() },
                )
            }
        }
    }

    private fun mitatointi(versio: YkiSuoritusEntity): KoskiRequest =
        koskiYkiRequestMapper
            .ykiSuoritusToKoskiRequest(versio)
            .getOrElse { error("Mitätöintipyyntöä ei voi muodostaa: ${it.kuvaus()}") }
            .mitatoi(timeService.today())
}
