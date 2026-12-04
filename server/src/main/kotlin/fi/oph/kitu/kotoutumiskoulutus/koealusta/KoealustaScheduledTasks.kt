package fi.oph.kitu.kotoutumiskoulutus.koealusta

import com.github.kagkarlsson.scheduler.task.Task
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KotoOppijanumeroLinkitystenPaivitys
import fi.oph.kitu.util.scheduling.recurringStatefulTask
import fi.oph.kitu.util.scheduling.recurringTask
import io.opentelemetry.api.trace.Tracer
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.time.Instant

@Configuration
@ConditionalOnBooleanProperty(name = ["kitu.kotoutumiskoulutus.koealusta.scheduling.enabled"])
class KoealustaScheduledTasks(
    private val tracer: Tracer,
) {
    @Value($$"${kitu.kotoutumiskoulutus.koealusta.scheduling.import.schedule}")
    lateinit var koealustaImportSchedule: String

    @Value($$"${kitu.kotoutumiskoulutus.scheduling.paivitaOppijanumeroLinkitykset.schedule}")
    lateinit var oppijanumeroLinkitystenSchedule: String

    @Bean
    fun dailyImportKotoSuoritukset(koealustaService: KoealustaService): Task<Instant> =
        tracer.recurringStatefulTask(
            "Hae kotoutumiskoulutuksen kielitaidon päättötestit",
            koealustaImportSchedule,
            Instant.EPOCH,
        ) { previous ->
            koealustaService.importValmiitSuoritukset(previous)
        }

    @Bean
    fun dailyImportKeskeneraisetKotoSuoritukset(koealustaService: KoealustaService): Task<Void> =
        tracer.recurringTask(
            "Hae kotoutumiskoulutuksen keskeneräiset suoritukset",
            koealustaImportSchedule,
        ) {
            koealustaService.importKeskeneraisetSuoritukset()
        }

    @Bean
    fun paivitaKotoOppijanumeroLinkitykset(paivitys: KotoOppijanumeroLinkitystenPaivitys): Task<Void> =
        tracer.recurringTask(
            "Päivitä kotoutumiskoulutuksen oppijanumeroiden linkitykset",
            oppijanumeroLinkitystenSchedule,
        ) {
            paivitys.paivita()
        }
}
