package fi.oph.kitu.koodisto

import fi.oph.kitu.util.defaultObjectMapper
import org.springframework.core.io.support.PathMatchingResourcePatternResolver
import tools.jackson.core.type.TypeReference

private val rinnasteisetKoodit: Map<String, List<KoodistopalveluRelaatio>> by lazy {
    PathMatchingResourcePatternResolver()
        .getResources("classpath*:opintopolku-mocks/koodisto-service/relaatio/rinnasteinen/*.json")
        .map { resource ->
            resource.inputStream.use {
                defaultObjectMapper
                    .readValue(it, object : TypeReference<Map<String, List<KoodistopalveluRelaatio>>>() {})
            }
        }.fold(emptyMap()) { kaikki, tiedosto -> kaikki + tiedosto }
}

fun rinnasteisetKooditFixturesta(koodiUri: String): List<KoodistopalveluRelaatio> =
    rinnasteisetKoodit[koodiUri].orEmpty()
