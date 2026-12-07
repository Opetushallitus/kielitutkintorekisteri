package fi.oph.kitu.kotoutumiskoulutus.suoritukset
import fi.oph.kitu.html.Page
import fi.oph.kitu.html.Tab
import fi.oph.kitu.html.card
import fi.oph.kitu.html.copyable
import fi.oph.kitu.html.copyableOrDash
import fi.oph.kitu.html.infoTable
import fi.oph.kitu.html.orDash
import fi.oph.kitu.html.tabs
import fi.oph.kitu.i18n.UiText
import fi.oph.kitu.i18n.finnishDate
import fi.oph.kitu.i18n.finnishDateTime
import fi.oph.kitu.i18n.unaryPlus
import fi.oph.kitu.organisaatiot.Organisaatiot
import fi.oph.kitu.util.TimeService
import fi.oph.kitu.webmvc.Links
import kotlinx.html.FlowContent
import kotlinx.html.h1
import kotlinx.html.h2
import kotlinx.html.h3

object KielitestiSuoritusPage {
    fun render(
        suoritukset: List<KielitestiSuoritus>,
        suoritus: KielitestiSuoritus,
        orgs: Organisaatiot,
    ) = Page.renderHtml(ohje = UiText.Ohje.Koto.suoritus) {
        h1 { +"${suoritus.sukunimi} ${suoritus.etunimet}" }
        h2 { +UiText.Nav.kotoutumiskoulutuksenPaattotesti }
        tabs(
            suoritukset.map { Tab(valilehdenTeksti(it), valilehdenOsoite(it), it.id == suoritus.id) },
            testId = "suoritukset",
        )
        henkilonTiedot(suoritus)
        tutkintotiedot(suoritus, orgs)
        arviointi(suoritus)
        integraatiot(suoritus)
    }

    fun valilehdenTeksti(suoritus: KielitestiSuoritus): String =
        listOfNotNull(
            suoritus.suoritusaika
                ?.atZone(TimeService.zoneId)
                ?.toLocalDate()
                ?.finnishDate(),
            when {
                !suoritus.completed -> {
                    UiText.Koto.Suorituskerta.keskenerainen
                        .toString()
                }

                else -> {
                    suoritus.suorituskerta?.let(::suorituskerranNimi)
                }
            },
        ).joinToString(" · ")

    private fun suorituskerranNimi(suorituskerta: Suorituskerta): String =
        suorituskerta.uusinnanNumero
            ?.let {
                UiText.Koto.Suorituskerta
                    .uusinta(it.toLong())
                    .toString()
            }
            ?: UiText.Koto.Suorituskerta.ensisuoritus
                .toString()

    private fun valilehdenOsoite(suoritus: KielitestiSuoritus): String {
        val id = suoritus.id ?: return ""
        return suoritus.oppijanumero?.let { Links.Kielitesti.oppija(it, id) } ?: Links.Kielitesti.suoritus(id)
    }

    fun FlowContent.henkilonTiedot(suoritus: KielitestiSuoritus) {
        h3 { +UiText.Koto.henkilotiedot }
        card(compact = true) {
            infoTable(
                UiText.Koto.Sarake.oppijanumero to { copyableOrDash(suoritus.oppijanumero?.toString()) },
                UiText.Koto.Sarake.sukunimi to { +suoritus.sukunimi },
                UiText.Koto.Sarake.etunimet to { +suoritus.etunimet },
                UiText.Koto.Sarake.kutsumanimi to { +suoritus.kutsumanimi },
                UiText.Koto.Sarake.sahkoposti to { +suoritus.email },
            )
        }
    }

    fun FlowContent.tutkintotiedot(
        suoritus: KielitestiSuoritus,
        orgs: Organisaatiot,
    ) {
        h3 { +UiText.Koto.tutkinnonTiedot }
        card(compact = true) {
            infoTable(
                UiText.Koto.kurssi to { +"${suoritus.kurssi} (${suoritus.kurssiId})" },
                UiText.Koto.jarjestaja to {
                    suoritus.oppilaitosOid?.let { oid ->
                        orgs.nimet[oid]?.let { +"$it " }
                        copyable(oid.toString()) { +"($oid)" }
                    } ?: +"–"
                },
                UiText.Koto.Sarake.opettajanSahkopostiosoite to { +suoritus.opettajanEmail.orEmpty() },
                UiText.Koto.Sarake.suoritusaika to
                    { suoritus.suoritusaika?.let { finnishDateTime(it) } ?: +"-" },
                UiText.Koto.Sarake.testikieli to { +suoritus.testikieli?.toString().orDash() },
                UiText.Koto.tehtavapaketti to { +suoritus.tehtavapaketti.orEmpty() },
            )
        }
    }

    fun FlowContent.arviointi(suoritus: KielitestiSuoritus) {
        h3 { +UiText.Koto.arviointi }
        card(compact = true) {
            infoTable(
                UiText.Koto.Sarake.luetunYmmartaminen to
                    { +suoritus.luetunYmmartaminen?.toString().orDash() },
                UiText.Koto.Sarake.kuullunYmmartaminen to
                    { +suoritus.kuullunYmmartaminen?.toString().orDash() },
                UiText.Koto.Sarake.puhe to { +suoritus.puhe?.toString().orDash() },
                UiText.Koto.Sarake.kirjoittaminen to { +suoritus.kirjoittaminen?.toString().orDash() },
            )
        }
    }

    fun FlowContent.integraatiot(suoritus: KielitestiSuoritus) {
        h3 { +UiText.Koto.integraatiot }
        card(compact = true) {
            infoTable(
                UiText.Koto.viimeksiMuokattu to { finnishDateTime(suoritus.lastModified) },
            )
        }
    }
}
