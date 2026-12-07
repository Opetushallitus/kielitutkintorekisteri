package fi.oph.kitu.yki.arvioijat.solki

import arrow.core.Either
import fi.oph.kitu.config.ConditionalOnNonEmptyProperty
import fi.oph.kitu.restclient.withBasicAuth
import fi.oph.kitu.restclient.withLenientStringConverter
import io.opentelemetry.instrumentation.annotations.WithSpan
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import org.springframework.web.client.RestClient

/**
 * Koulutettavat lahetetaan samalla sanomalla kuin arvioijat, mutta osoite on oma asetuksensa
 * (`kitu.yki.arvioijarekisteri.koulutettavat.baseUrl`): Solki voi kouluttaa arvioijia tuotannossa
 * tai erillisessa koulutusymparistossa. Tyhja osoite = koulutettavia ei laheteta.
 */
interface SolkiKoulutettavaClient {
    /** Palauttaa aina tuloksen: yhteysvirhekin on Left, ei poikkeus. */
    fun laheta(request: SolkiArvioijaRequest): Either<SolkiArvioijaException, String?>
}

@Service
@ConditionalOnNonEmptyProperty("kitu.yki.arvioijarekisteri.koulutettavat.baseUrl")
class SolkiKoulutettavaClientImpl(
    restClientBuilder: RestClient.Builder,
    @Value($$"${kitu.yki.arvioijarekisteri.koulutettavat.baseUrl}")
    baseUrl: String,
    @Value($$"${kitu.yki.arvioijarekisteri.koulutettavat.username}")
    username: String,
    @Value($$"${kitu.yki.arvioijarekisteri.koulutettavat.password}")
    password: String,
) : SolkiKoulutettavaClient {
    private val restClient: RestClient =
        restClientBuilder
            .baseUrl(baseUrl)
            .withBasicAuth(username, password)
            .withLenientStringConverter()
            .build()

    @WithSpan
    override fun laheta(request: SolkiArvioijaRequest): Either<SolkiArvioijaException, String?> =
        lahetaSolkiin(restClient, request.arvioijaOid, "${request.arvioijaOid}:${request.versio}", request)
            .map(::solkiTunnus)
}
