package fi.oph.kitu.dev

import fi.oph.kitu.dev.mockdata.VktSuoritusMockGenerator
import fi.oph.kitu.dev.mockdata.generateRandomKielitestiSuorituksetUusinnoilla
import fi.oph.kitu.dev.mockdata.generateRandomKielitestiSuoritus
import fi.oph.kitu.dev.mockdata.generateRandomYkiArvioija
import fi.oph.kitu.dev.mockdata.generateRandomYkiSuoritusEntity
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritus
import fi.oph.kitu.kotoutumiskoulutus.suoritukset.KielitestiSuoritusRepository
import fi.oph.kitu.tiedontuontischema.VktValidation
import fi.oph.kitu.util.TimeService
import fi.oph.kitu.vkt.VktSuoritusEntity
import fi.oph.kitu.vkt.VktSuoritusRepository
import fi.oph.kitu.yki.arvioijat.YkiArvioijaEntity
import fi.oph.kitu.yki.arvioijat.YkiArvioijaRepository
import fi.oph.kitu.yki.suoritukset.YkiSuoritusEntity
import fi.oph.kitu.yki.suoritukset.YkiSuoritusRepository
import jakarta.annotation.PostConstruct
import org.springframework.context.annotation.Profile
import org.springframework.core.env.Environment
import org.springframework.http.MediaType
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.context.WebApplicationContext

@RestController
@RequestMapping("/dev", produces = [MediaType.APPLICATION_JSON_VALUE])
@Profile("local", "e2e")
class CreateMockDataController(
    private val environment: Environment,
    private val applicationContext: WebApplicationContext,
    private val suoritusRepository: YkiSuoritusRepository,
    private val arvioijaRepository: YkiArvioijaRepository,
    private val kielitestiSuoritusRepository: KielitestiSuoritusRepository,
    private val vktSuoritusRepository: VktSuoritusRepository,
    private val vktValidation: VktValidation,
    private val timeService: TimeService,
) {
    @PostConstruct
    fun init() = environment.exitIfProdLike(applicationContext, this)

    @GetMapping(
        "/mockdata/yki/suoritus/",
        "/mockdata/yki/suoritus/{count}",
    )
    fun createYkiSuoritusMockData(
        @PathVariable count: Int?,
    ): Iterable<YkiSuoritusEntity> =
        suoritusRepository.saveAllNewEntities(
            List(count ?: 1000) {
                generateRandomYkiSuoritusEntity()
            },
        )

    @GetMapping(
        "/mockdata/yki/arvioija/",
        "/mockdata/yki/arvioija/{count}",
    )
    fun createYkiArvioijaMockData(
        @PathVariable count: Int?,
    ): Iterable<YkiArvioijaEntity> {
        val ids =
            List(count ?: 1000) {
                val (arvioija, kausi) = generateRandomYkiArvioija()
                arvioijaRepository.tallennaArvioijaJaKausi(arvioija, kausi, timeService.today())
            }
        return arvioijaRepository.findAllById(ids)
    }

    @GetMapping(
        "/mockdata/koto-kielitesti/suoritus/",
        "/mockdata/koto-kielitesti/suoritus/{count}",
    )
    fun createKotoSuoritusMockData(
        @PathVariable count: Int?,
        @RequestParam(defaultValue = "false") uusintoja: Boolean,
    ): Iterable<KielitestiSuoritus> =
        kielitestiSuoritusRepository.saveAll(
            if (uusintoja) {
                generateRandomKielitestiSuorituksetUusinnoilla(count ?: 1000)
            } else {
                List(count ?: 1000) { generateRandomKielitestiSuoritus() }
            },
        )

    @GetMapping(
        "/mockdata/vkt/suoritus/",
        "/mockdata/vkt/suoritus/{count}",
    )
    fun createVktSuoritusMockData(
        @PathVariable count: Int?,
    ): Iterable<VktSuoritusEntity> {
        val generator = VktSuoritusMockGenerator()
        return vktSuoritusRepository.saveAll(
            List(count ?: 1000) {
                generator.generateRandomVktSuoritusEntity(vktValidation)
            },
        )
    }
}
