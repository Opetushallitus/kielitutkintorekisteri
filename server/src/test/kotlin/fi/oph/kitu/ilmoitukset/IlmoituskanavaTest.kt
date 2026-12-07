package fi.oph.kitu.ilmoitukset

import fi.oph.kitu.util.defaultObjectMapper
import org.junit.jupiter.api.assertThrows
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class IlmoituskanavaTest {
    private val ilmoitus = Ilmoitus(otsikko = "Otsikko", rivit = listOf("Ohje:", "• https://example.org/1 – syy"))

    private data class Julkaisu(
        val topicArn: String,
        val otsikko: String?,
        val viesti: String,
    )

    @Test
    fun `Slack-viesti on Chatbotin custom notification`() {
        val json = defaultObjectMapper.readTree(ilmoitus.slackViesti())

        assertEquals("1.0", json["version"].asString())
        assertEquals("custom", json["source"].asString())
        assertEquals("client-markdown", json["content"]["textType"].asString())
        assertEquals("⚠️ Otsikko", json["content"]["title"].asString())
        assertEquals("Ohje:\n• https://example.org/1 – syy", json["content"]["description"].asString())
    }

    @Test
    fun `sahkoposti on pelkkaa tekstia ja otsikko mahtuu SNSn rajaan`() {
        assertEquals("Otsikko\n\nOhje:\n• https://example.org/1 – syy\n", ilmoitus.sahkopostinTeksti())

        val pitka = Ilmoitus(otsikko = "x".repeat(150), rivit = emptyList())
        assertEquals(Ilmoitus.SNS_OTSIKON_MAKSIMIPITUUS, pitka.sahkopostinOtsikko().length)
    }

    @Test
    fun `ilmoitus julkaistaan Slack- ja sahkopostitopiciin`() {
        val julkaisut = mutableListOf<Julkaisu>()
        val kanava =
            SnsIlmoituskanava({ arn, otsikko, viesti -> julkaisut += Julkaisu(arn, otsikko, viesti) }, "slack", "email")

        kanava.laheta(ilmoitus)

        assertEquals(listOf("slack", "email"), julkaisut.map { it.topicArn })
        assertNull(julkaisut[0].otsikko)
        assertEquals(ilmoitus.slackViesti(), julkaisut[0].viesti)
        assertEquals("Otsikko", julkaisut[1].otsikko)
        assertEquals(ilmoitus.sahkopostinTeksti(), julkaisut[1].viesti)
    }

    @Test
    fun `vain Slackiin tarkoitettu ilmoitus ei mene sahkopostitopiciin ja saa oman kuvakkeensa`() {
        val topicit = mutableListOf<String>()
        val kanava = SnsIlmoituskanava({ arn, _, _ -> topicit += arn }, "slack", "email")
        val tiedote = ilmoitus.copy(kuvake = "📥", sahkopostiin = false)

        kanava.laheta(tiedote)

        assertEquals(listOf("slack"), topicit)
        assertEquals("📥 Otsikko", defaultObjectMapper.readTree(tiedote.slackViesti())["content"]["title"].asString())
    }

    @Test
    fun `ilman sahkopostitopicia julkaistaan vain Slackiin`() {
        val topicit = mutableListOf<String>()
        val kanava = SnsIlmoituskanava({ arn, _, _ -> topicit += arn }, "slack", null)

        kanava.laheta(ilmoitus)

        assertEquals(listOf("slack"), topicit)
    }

    @Test
    fun `Slack-julkaisun virhe ei esta sahkopostia mutta kaataa lahetyksen`() {
        val topicit = mutableListOf<String>()
        val kanava =
            SnsIlmoituskanava(
                { arn, _, _ ->
                    topicit += arn
                    if (arn == "slack") error("SNS ei vastaa")
                },
                "slack",
                "email",
            )

        assertThrows<IllegalStateException> { kanava.laheta(ilmoitus) }
        assertEquals(listOf("slack", "email"), topicit)
    }
}
