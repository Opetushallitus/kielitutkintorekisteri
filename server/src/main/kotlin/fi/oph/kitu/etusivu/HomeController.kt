package fi.oph.kitu.etusivu

import fi.oph.kitu.html.ViewMessage
import org.springframework.http.CacheControl
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RestController
import java.time.Duration

@RestController
class HomeController(
    private val dashboardService: DashboardService,
) {
    @GetMapping("/", produces = ["text/html"])
    fun home(viewMessage: ViewMessage? = null): ResponseEntity<String> =
        ResponseEntity.ok(HomePage.render(message = viewMessage?.consume()))

    @GetMapping("/dashboard/yki-suoritukset", produces = ["text/html"])
    fun ykiSuorituksetCard(): ResponseEntity<String> =
        cachedFragment(HomePage.renderYkiSuorituksetCardContent(dashboardService.getYkiSuoritusStats()))

    @GetMapping("/dashboard/yki-arvioijat", produces = ["text/html"])
    fun ykiArvioijatCard(): ResponseEntity<String> =
        cachedFragment(HomePage.renderYkiArvioijatCardContent(dashboardService.getYkiArvioijaStats()))

    @GetMapping("/dashboard/vkt", produces = ["text/html"])
    fun vktCard(): ResponseEntity<String> =
        cachedFragment(HomePage.renderVktCardContent(dashboardService.getVktStats()))

    @GetMapping("/dashboard/koto", produces = ["text/html"])
    fun kotoCard(): ResponseEntity<String> =
        cachedFragment(HomePage.renderKotoCardContent(dashboardService.getKotoStats()))

    @GetMapping("/dashboard/admin", produces = ["text/html"])
    fun adminCard(): ResponseEntity<String> =
        cachedFragment(HomePage.renderAdminCardContent(dashboardService.getAdminStats()))

    private fun cachedFragment(body: String): ResponseEntity<String> =
        ResponseEntity
            .ok()
            .cacheControl(CacheControl.maxAge(Duration.ofSeconds(60)).mustRevalidate())
            .body(body)
}
