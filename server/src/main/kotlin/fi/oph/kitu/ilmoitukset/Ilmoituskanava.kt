package fi.oph.kitu.ilmoitukset

import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import software.amazon.awssdk.services.sns.SnsClient

interface Ilmoituskanava {
    fun laheta(ilmoitus: Ilmoitus)
}

fun interface SnsJulkaisija {
    fun julkaise(
        topicArn: String,
        otsikko: String?,
        viesti: String,
    )
}

class SnsIlmoituskanava(
    private val julkaisija: SnsJulkaisija,
    private val slackTopicArn: String,
    private val emailTopicArn: String?,
) : Ilmoituskanava {
    override fun laheta(ilmoitus: Ilmoitus) {
        val virheet =
            listOfNotNull(
                runCatching { julkaisija.julkaise(slackTopicArn, null, ilmoitus.slackViesti()) }.exceptionOrNull(),
                emailTopicArn?.takeIf { ilmoitus.sahkopostiin }?.let { arn ->
                    runCatching {
                        julkaisija.julkaise(arn, ilmoitus.sahkopostinOtsikko(), ilmoitus.sahkopostinTeksti())
                    }.exceptionOrNull()
                },
            )

        virheet.firstOrNull()?.let { ensimmainen ->
            virheet.drop(1).forEach(ensimmainen::addSuppressed)
            throw IllegalStateException("Ilmoituksen julkaisu epäonnistui: ${ilmoitus.otsikko}", ensimmainen)
        }
    }
}

class LokittavaIlmoituskanava : Ilmoituskanava {
    private val logger = LoggerFactory.getLogger(javaClass)

    override fun laheta(ilmoitus: Ilmoitus) {
        logger.info("Ilmoituskanavaa ei ole määritetty, ilmoitus vain lokiin:\n{}", ilmoitus.sahkopostinTeksti())
    }
}

@Configuration
class IlmoituskanavaConfig {
    @Bean
    fun ilmoituskanava(
        @Value($$"${kitu.ilmoitukset.slackTopicArn:}") slackTopicArn: String,
        @Value($$"${kitu.ilmoitukset.emailTopicArn:}") emailTopicArn: String,
    ): Ilmoituskanava {
        if (slackTopicArn.isBlank()) return LokittavaIlmoituskanava()

        val sns = SnsClient.create()
        return SnsIlmoituskanava(
            julkaisija = { topicArn, otsikko, viesti ->
                sns.publish { it.topicArn(topicArn).subject(otsikko).message(viesti) }
            },
            slackTopicArn = slackTopicArn,
            emailTopicArn = emailTopicArn.ifBlank { null },
        )
    }
}
