package fi.oph.kitu.yki.arvioijat.hakemus

import fi.oph.kitu.ataru.AtaruClient
import fi.oph.kitu.auditlogs.AuditLogger
import fi.oph.kitu.config.ConditionalOnNonEmptyProperty
import fi.oph.kitu.util.TimeService
import fi.oph.kitu.yki.arvioijat.YkiArvioijaService
import fi.oph.kitu.yki.arvioijat.solki.SolkiKoulutettavaClient
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

/** Lahetys on paalla vain, kun seka atarun osoite etta koulutettavien Solki-osoite on asetettu. */
@Configuration
@ConditionalOnNonEmptyProperty("kitu.ataru.service.url")
class KoulutettavatConfig {
    @Bean
    @ConditionalOnNonEmptyProperty("kitu.yki.arvioijarekisteri.koulutettavat.baseUrl")
    fun koulutettavienLahetysService(
        ataru: AtaruClient,
        lomake: ArvioijahakemusLomake,
        repository: KoulutettavaRepository,
        arvioijaService: YkiArvioijaService,
        solki: SolkiKoulutettavaClient,
        timeService: TimeService,
        auditLogger: AuditLogger,
    ) = KoulutettavienLahetysService(ataru, lomake, repository, arvioijaService, solki, timeService, auditLogger)
}
