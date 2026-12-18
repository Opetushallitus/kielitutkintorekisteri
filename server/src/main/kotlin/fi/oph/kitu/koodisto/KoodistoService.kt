package fi.oph.kitu.koodisto

import fi.oph.kitu.observability.use
import fi.oph.kitu.util.cache.InMemoryCache
import fi.oph.kitu.util.retry.RetryOutboundIntegration
import io.opentelemetry.api.trace.Tracer
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.context.annotation.Profile
import org.springframework.http.MediaType
import org.springframework.stereotype.Service
import org.springframework.web.client.RestClient
import org.springframework.web.client.toEntity
import kotlin.time.Duration.Companion.hours

interface KoodistoService {
    fun getKoodiviitteet(koodistoUri: String): List<KoodistopalveluKoodiviite>?

    fun getRinnasteisetKoodit(koodiUri: String): List<KoodistopalveluRelaatio>
}

fun KoodistoService.rinnasteinenKoodiarvo(
    koodisto: String,
    koodiArvo: String,
    kohdekoodisto: String,
): String? =
    getRinnasteisetKoodit("${koodisto}_${koodiArvo.lowercase()}")
        .firstOrNull { it.koodiUri.startsWith("${kohdekoodisto}_") }
        ?.koodiArvo

@Service
@Profile("!test && !e2e && !local-opintopolku")
class KoodistoServiceImpl(
    @param:Qualifier("koodistopalveluRestClient")
    private val restClient: RestClient,
    private val tracer: Tracer,
) : KoodistoService {
    @WithSpan("KoodistoService.getKoodiviitteet")
    override fun getKoodiviitteet(koodistoUri: String): List<KoodistopalveluKoodiviite>? =
        cachedKoodistot.get(koodistoUri)

    @WithSpan
    @RetryOutboundIntegration
    private fun fetchKoodisto(koodistoUri: String): List<KoodistopalveluKoodiviite>? =
        tracer
            .spanBuilder("fetchKoodisto")
            .startSpan()
            .use { span ->
                span.setAttribute("uri", koodistoUri)
                restClient
                    .get()
                    .uri("codeelement/codes/{uri}", mapOf("uri" to koodistoUri))
                    .accept(MediaType.APPLICATION_JSON)
                    .retrieve()
                    .toEntity<List<KoodistopalveluKoodiviite>>()
                    .body
            }

    @WithSpan("KoodistoService.getRinnasteisetKoodit")
    override fun getRinnasteisetKoodit(koodiUri: String): List<KoodistopalveluRelaatio> =
        cachedRinnasteiset.get(koodiUri).orEmpty()

    @RetryOutboundIntegration
    private fun fetchRinnasteiset(koodiUri: String): List<KoodistopalveluRelaatio> =
        restClient
            .get()
            .uri("json/relaatio/rinnasteinen/{uri}", mapOf("uri" to koodiUri))
            .accept(MediaType.APPLICATION_JSON)
            .retrieve()
            .toEntity<List<KoodistopalveluRelaatio>>()
            .body
            .orEmpty()

    private val cachedRinnasteiset =
        InMemoryCache<String, List<KoodistopalveluRelaatio>>(ttl = 1.hours) {
            fetchRinnasteiset(it)
        }

    private val cachedKoodistot =
        InMemoryCache<String, List<KoodistopalveluKoodiviite>>(ttl = 1.hours) {
            fetchKoodisto(it)
        }
}
