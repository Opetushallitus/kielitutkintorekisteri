package fi.oph.kitu.yki.arvioijat.solki

import fi.oph.kitu.util.defaultObjectMapper
import org.springframework.http.HttpMethod
import org.springframework.http.MediaType
import org.springframework.mock.http.client.MockClientHttpRequest
import org.springframework.test.web.client.MockRestServiceServer
import org.springframework.test.web.client.match.MockRestRequestMatchers.header
import org.springframework.test.web.client.match.MockRestRequestMatchers.method
import org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo
import org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess
import org.springframework.web.client.RestClient
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.Base64
import kotlin.test.Test
import kotlin.test.assertEquals

class SolkiKoulutettavaClientTest {
    @Test
    fun `koulutettava lahetetaan omaan osoitteeseensa omilla tunnuksillaan`() {
        val builder = RestClient.builder()
        val server = MockRestServiceServer.bindTo(builder).build()
        val client = SolkiKoulutettavaClientImpl(builder, "https://koulutus.solki.test/oph/", "kouluttaja", "salasana")
        val versio = OffsetDateTime.of(2026, 6, 1, 9, 0, 0, 0, ZoneOffset.UTC)
        var runko = ""
        server
            .expect(requestTo("https://koulutus.solki.test/oph/arvioija"))
            .andExpect(method(HttpMethod.POST))
            .andExpect(
                header(
                    "Authorization",
                    "Basic " + Base64.getEncoder().encodeToString("kouluttaja:salasana".toByteArray()),
                ),
            ).andExpect(header("Idempotency-Key", "1.2.246.562.24.20281155246:$versio"))
            .andExpect { req -> runko = (req as MockClientHttpRequest).bodyAsString }
            .andRespond(withSuccess("""{"tunnus":"K00001"}""", MediaType.APPLICATION_JSON))

        val tulos =
            client.laheta(
                SolkiArvioijaRequest(
                    arvioijaOid = "1.2.246.562.24.20281155246",
                    versio = versio,
                    tila = SolkiArvioijaRequest.Tila.KOULUTETTAVA,
                    sukunimi = "Öhman-Testi",
                    etunimet = "Ranja Testi",
                    syntymapaiva = null,
                    sahkopostiosoite = null,
                    katuosoite = "",
                    postinumero = "",
                    postitoimipaikka = "",
                    ensimmainenRekisterointipaiva = null,
                    arviointikaudet = emptyList(),
                ),
            )

        server.verify()
        assertEquals("K00001", tulos.getOrNull())
        assertEquals("KOULUTETTAVA", defaultObjectMapper.readTree(runko)["tila"].asString())
    }
}
