package fi.oph.kitu.yki.arvioijat

import com.github.kagkarlsson.scheduler.task.Task
import fi.oph.kitu.util.scheduling.recurringTask
import io.opentelemetry.api.trace.Tracer
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class YkiArvioijaScheduledTasks(
    private val tracer: Tracer,
) {
    @Value($$"${kitu.yki.scheduling.anonymisoiVanhentuneetArvioijat.schedule}")
    lateinit var sailytysaikaSchedule: String

    @Value($$"${kitu.yki.scheduling.tarkistaMenehtyneetArvioijat.schedule}")
    lateinit var menehtyneetSchedule: String

    @Bean
    fun tarkistaMenehtyneetArvioijat(tarkistus: MenehtyneidenArvioijienTarkistus): Task<Void> =
        tracer.recurringTask(
            "Tarkista YKI-arvioijien tila oppijanumerorekisterista",
            menehtyneetSchedule,
        ) {
            tarkistus.tarkista()
        }

    @Bean
    fun anonymisoiVanhentuneetArvioijat(arvioijaService: YkiArvioijaService): Task<Void> =
        tracer.recurringTask(
            "Anonymisoi sailytysajan ylittaneet YKI-arvioijamerkinnat",
            sailytysaikaSchedule,
        ) {
            arvioijaService.anonymisoiSailytysajanYlittaneet()
        }
}
