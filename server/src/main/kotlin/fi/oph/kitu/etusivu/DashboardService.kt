package fi.oph.kitu.etusivu

import fi.oph.kitu.koski.KoskiErrorService
import fi.oph.kitu.koski.VktMappingId
import fi.oph.kitu.koski.YkiMappingId
import fi.oph.kitu.kotoutumiskoulutus.koealusta.tehtavapankki.TehtavapankkiService
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.CustomKielitestiSuoritusRepository
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.error.KielitestiSuoritusErrorRepository
import fi.oph.kitu.util.cache.InMemoryCache
import fi.oph.kitu.util.scheduling.SchedulerStatsRepository
import fi.oph.kitu.vkt.CustomVktSuoritusRepository
import fi.oph.kitu.yki.arvioijat.ArvioijarekisteriAsetukset
import fi.oph.kitu.yki.arvioijat.YkiArvioijaRepository
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusTarkistettavaRepository
import fi.oph.kitu.yki.arvioijat.hakemus.ArvioijahakemusVirheRepository
import fi.oph.kitu.yki.suoritukset.YkiSuoritusRepository
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.beans.factory.ObjectProvider
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import java.time.Instant
import kotlin.time.Duration

@Service
class DashboardService(
    private val ykiSuoritusRepository: YkiSuoritusRepository,
    private val ykiArvioijaRepository: YkiArvioijaRepository,
    private val customVktSuoritusRepository: CustomVktSuoritusRepository,
    private val customKielitestiSuoritusRepository: CustomKielitestiSuoritusRepository,
    private val kielitestiSuoritusErrorRepository: KielitestiSuoritusErrorRepository,
    private val tehtavapankkiServiceProvider: ObjectProvider<TehtavapankkiService>,
    private val schedulerStatsRepository: SchedulerStatsRepository,
    private val koskiErrorService: KoskiErrorService,
    private val arvioijahakemusVirheRepository: ArvioijahakemusVirheRepository,
    private val arvioijahakemusTarkistettavaRepository: ArvioijahakemusTarkistettavaRepository,
    private val arvioijarekisteriAsetukset: ArvioijarekisteriAsetukset,
    /**
     * Konstruktorissa eika @Value-kenttana, koska valimuistit alustetaan property-initialisoijissa
     * — kenttainjektio tapahtuisi vasta niiden jalkeen. Nolla poistaa valimuistin kaytosta;
     * e2e-profiili tekee niin, koska sovelluksen valimuisti ei tyhjenny kun testi tyhjentaa kannan.
     */
    @param:Value($$"${kitu.dashboard.cache.ttl}")
    private val cacheTtlSetting: String,
) {
    private val cacheTtl = Duration.parse(cacheTtlSetting)

    private val ykiSuoritusCache = InMemoryCache<Unit, YkiSuoritusStats>(ttl = cacheTtl) { computeYkiSuoritukset() }
    private val ykiArvioijaCache = InMemoryCache<Unit, YkiArvioijaStats>(ttl = cacheTtl) { computeYkiArvioijat() }
    private val vktCache = InMemoryCache<Unit, VktStats>(ttl = cacheTtl) { computeVkt() }
    private val kotoCache = InMemoryCache<Unit, KotoStats>(ttl = cacheTtl) { computeKoto() }
    private val adminCache = InMemoryCache<Unit, AdminStats>(ttl = cacheTtl) { computeAdmin() }

    @WithSpan
    fun getYkiSuoritusStats(): YkiSuoritusStats =
        ykiSuoritusCache.get(Unit)
            ?: error("ykiSuoritusCache returned null; computeYkiSuoritukset must yield non-null")

    @WithSpan
    fun getYkiArvioijaStats(): YkiArvioijaStats =
        ykiArvioijaCache.get(Unit)
            ?: error("ykiArvioijaCache returned null; computeYkiArvioijat must yield non-null")

    @WithSpan
    fun getVktStats(): VktStats = vktCache.get(Unit) ?: error("vktCache returned null; computeVkt must yield non-null")

    @WithSpan
    fun getKotoStats(): KotoStats =
        kotoCache.get(Unit) ?: error("kotoCache returned null; computeKoto must yield non-null")

    @WithSpan
    fun getAdminStats(): AdminStats =
        adminCache.get(Unit) ?: error("adminCache returned null; computeAdmin must yield non-null")

    private fun computeYkiSuoritukset(): YkiSuoritusStats =
        YkiSuoritusStats(
            suoritusCount = ykiSuoritusRepository.countSuoritukset(),
            tarkistusarvioinnitOdottamassaCount =
                ykiSuoritusRepository.countTarkistusarvioinnitOdottamassaHyvaksyntaa(),
            latestReceivedAt = ykiSuoritusRepository.findLatestReceivedAt(),
            koskiErrorCount = koskiErrorService.countByEntity(YkiMappingId.ENTITY, hidden = false).toLong(),
        )

    private fun computeYkiArvioijat(): YkiArvioijaStats =
        YkiArvioijaStats(
            arvioijaCount = ykiArvioijaRepository.countAnonymisoimattomat(),
            arvioijaSolkiErrorCount = ykiArvioijaRepository.countSolkiLahetysvirheet(),
            arvioijahakemusVirheCount =
                arvioijahakemusVirheRepository.takeIf { arvioijarekisteriAsetukset.hakemustenTuontiKaytossa }?.count(),
            arvioijahakemusTarkistettavaCount =
                arvioijahakemusTarkistettavaRepository
                    .takeIf { arvioijarekisteriAsetukset.hakemustenTuontiKaytossa }
                    ?.count(),
        )

    private fun computeVkt(): VktStats {
        val counts = customVktSuoritusRepository.countSuorituksetByTaitotaso()
        return VktStats(
            suoritusCount = counts.total,
            ilmoittautuneetErinomaisenTaso = counts.erinomaisenTasonIlmoittautuneet,
            suorituksetErinomaisenTaso = counts.erinomaisenTasonSuoritukset,
            suorituksetHyvaJaTyydyttavaTaso = counts.hyvanJaTyydyttavanTasonSuoritukset,
            latestReceivedAt = customVktSuoritusRepository.findLatestCreatedAt()?.toInstant(),
            koskiErrorCount = koskiErrorService.countByEntity(VktMappingId.ENTITY, hidden = false).toLong(),
        )
    }

    private fun computeKoto(): KotoStats =
        KotoStats(
            suoritusCount = customKielitestiSuoritusRepository.countSuoritukset().toLong(),
            tehtavapaketitCount = tehtavapankkiServiceProvider.getIfAvailable()?.countTehtavapaketit() ?: 0L,
            latestReceivedAt = customKielitestiSuoritusRepository.findLatestLastModified(),
            importErrorCount = kielitestiSuoritusErrorRepository.count(),
        )

    private fun computeAdmin(): AdminStats =
        AdminStats(
            runningCount = schedulerStatsRepository.countCurrentlyRunning(),
            failingCount = schedulerStatsRepository.countCurrentlyFailing(),
        )
}

data class YkiSuoritusStats(
    val suoritusCount: Long,
    val tarkistusarvioinnitOdottamassaCount: Long,
    val latestReceivedAt: Instant?,
    val koskiErrorCount: Long,
)

data class YkiArvioijaStats(
    val arvioijaCount: Long,
    val arvioijaSolkiErrorCount: Long,
    val arvioijahakemusVirheCount: Long?,
    val arvioijahakemusTarkistettavaCount: Long?,
)

data class VktStats(
    val suoritusCount: Long,
    val ilmoittautuneetErinomaisenTaso: Long,
    val suorituksetErinomaisenTaso: Long,
    val suorituksetHyvaJaTyydyttavaTaso: Long,
    val latestReceivedAt: Instant?,
    val koskiErrorCount: Long,
)

data class KotoStats(
    val suoritusCount: Long,
    val tehtavapaketitCount: Long,
    val latestReceivedAt: Instant?,
    val importErrorCount: Long,
)

data class AdminStats(
    val runningCount: Long,
    val failingCount: Long,
)
