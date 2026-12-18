package fi.oph.kitu.yki.suoritukset

import fi.oph.kitu.html.Comparison
import fi.oph.kitu.html.ModalCommand
import fi.oph.kitu.html.ariaInvalid
import fi.oph.kitu.html.buttonGroup
import fi.oph.kitu.html.comparisonTable
import fi.oph.kitu.html.errorMessage
import fi.oph.kitu.html.formPost
import fi.oph.kitu.html.hiddenValue
import fi.oph.kitu.html.modal
import fi.oph.kitu.html.modalCommandButton
import fi.oph.kitu.html.testId
import fi.oph.kitu.html.warningMessage
import fi.oph.kitu.i18n.LocalizedString
import fi.oph.kitu.i18n.Translations
import fi.oph.kitu.i18n.UiText
import fi.oph.kitu.i18n.unaryPlus
import fi.oph.kitu.webmvc.Links
import kotlinx.html.ButtonType
import kotlinx.html.FlowContent
import kotlinx.html.FormMethod
import kotlinx.html.InputType
import kotlinx.html.a
import kotlinx.html.button
import kotlinx.html.footer
import kotlinx.html.form
import kotlinx.html.input
import kotlinx.html.label
import kotlinx.html.p

sealed interface OppijanumeronVaihtoTila {
    data class Syotto(
        val arvo: String,
        val virhe: LocalizedString?,
    ) : OppijanumeronVaihtoTila

    data class Vahvistus(
        val esikatselu: OppijanumeronVaihdonEsikatselu,
    ) : OppijanumeronVaihtoTila
}

object YkiOppijanumeronVaihtoDialogit {
    const val SYOTTO_MODAL = "oppijanumeronVaihto"
    const val VAHVISTUS_MODAL = "oppijanumeronVaihdonVahvistus"
    const val OPPIJANUMERO = "oppijanumero"
    const val VAHVISTETTU_OPPIJANUMERO = "vahvistettuOppijanumero"

    fun FlowContent.oppijanumeronVaihto(
        suoritus: YkiSuoritusEntity,
        viimeisin: Boolean,
        tila: OppijanumeronVaihtoTila?,
        t: Translations,
    ) {
        if (!viimeisin) {
            (tila as? OppijanumeronVaihtoTila.Syotto)?.virhe?.let { errorMessage(it) }
            return
        }
        val id = suoritus.id!!

        modalCommandButton(SYOTTO_MODAL, ModalCommand.OPEN, classes = "secondary") {
            testId("vaihdaOppijanumero")
            +UiText.Yki.OppijanumeronVaihto.painike
        }
        syottoDialogi(id, tila as? OppijanumeronVaihtoTila.Syotto)
        (tila as? OppijanumeronVaihtoTila.Vahvistus)?.let { vahvistusDialogi(id, it.esikatselu, t) }
    }

    private fun FlowContent.syottoDialogi(
        id: Int,
        syotto: OppijanumeronVaihtoTila.Syotto?,
    ) {
        modal(
            SYOTTO_MODAL,
            UiText.Yki.OppijanumeronVaihto.otsikko
                .toString(),
            avoin = syotto != null,
        ) {
            p { +UiText.Yki.OppijanumeronVaihto.ohje }
            form(action = Links.Yki.oppijanumeronVaihto(id), method = FormMethod.get) {
                label {
                    +UiText.Yki.OppijanumeronVaihto.uusiOppijanumero
                    input(type = InputType.text, name = OPPIJANUMERO) {
                        testId("uusiOppijanumero")
                        ariaInvalid(syotto?.virhe != null)
                        required = true
                        value = syotto?.arvo.orEmpty()
                    }
                }
                syotto?.virhe?.let { errorMessage(it) }
                footer {
                    buttonGroup {
                        button(type = ButtonType.submit) {
                            testId("haeOppijanumeronTiedot")
                            +UiText.Yki.OppijanumeronVaihto.haeTiedot
                        }
                        modalCommandButton(SYOTTO_MODAL, ModalCommand.CLOSE, classes = "secondary") {
                            +UiText.Yki.OppijanumeronVaihto.peruuta
                        }
                    }
                }
            }
        }
    }

    private fun FlowContent.vahvistusDialogi(
        id: Int,
        esikatselu: OppijanumeronVaihdonEsikatselu,
        t: Translations,
    ) {
        val suoritus = esikatselu.suoritus
        modal(
            VAHVISTUS_MODAL,
            UiText.Yki.OppijanumeronVaihto.vahvistusOtsikko
                .toString(),
            avoin = true,
        ) {
            comparisonTable(
                UiText.Yki.OppijanumeronVaihto.nykyisetTiedot,
                UiText.Yki.OppijanumeronVaihto.uudetTiedot,
                Comparison.ofCopyable(
                    UiText.Yki.Sarake.oppijanumero,
                    suoritus.suorittajanOID?.toString(),
                    esikatselu.uusiOid.toString(),
                ),
                Comparison.of(UiText.Yki.Sarake.sukunimi, suoritus.sukunimi, esikatselu.sukunimi),
                Comparison.of(UiText.Yki.Sarake.etunimet, suoritus.etunimet, esikatselu.etunimet),
                Comparison.ofCopyable(
                    UiText.Yki.Sarake.henkilotunnus,
                    suoritus.hetu,
                    esikatselu.henkilo.hetu,
                    ignoreDiff = true,
                ),
                Comparison.of(
                    UiText.Yki.Sarake.sukupuoli,
                    suoritus.sukupuoli.text.toString(),
                    esikatselu.sukupuoli.text.toString(),
                ),
                Comparison.of(
                    UiText.Yki.Sarake.kansalaisuus,
                    t.getByKoodiviite("maatjavaltiot1", suoritus.kansalaisuus),
                    t.getByKoodiviite("maatjavaltiot1", esikatselu.kansalaisuus),
                ),
            )
            if (esikatselu.syotettyOid != esikatselu.uusiOid) {
                warningMessage(
                    UiText.Yki.OppijanumeronVaihto.masterEri.interpolate(
                        "syotetty" to esikatselu.syotettyOid,
                        "oid" to esikatselu.uusiOid,
                    ),
                )
            }
            if (esikatselu.henkilo.passivoitu == true) {
                warningMessage(UiText.Yki.OppijanumeronVaihto.passivoitu)
            }
            if (esikatselu.henkilo.duplicate == true) {
                warningMessage(UiText.Yki.OppijanumeronVaihto.duplikaatti)
            }
            p { +UiText.Yki.OppijanumeronVaihto.nimetKorvataan }
            esikatselu.mitatoitavaOpiskeluoikeus?.let {
                warningMessage(
                    UiText.Yki.OppijanumeronVaihto.koskiMitatointi
                        .interpolate("oid" to it),
                )
            }
            p { +UiText.Yki.OppijanumeronVaihto.koskiUusiSiirto }

            formPost(Links.Yki.oppijanumeronVaihto(id)) {
                hiddenValue(OPPIJANUMERO, esikatselu.syotettyOid.toString())
                hiddenValue(VAHVISTETTU_OPPIJANUMERO, esikatselu.uusiOid.toString())
                footer {
                    buttonGroup {
                        button(type = ButtonType.submit) {
                            testId("vahvistaOppijanumeronVaihto")
                            +UiText.Yki.OppijanumeronVaihto.vahvista
                        }
                        a(href = Links.Yki.suoritus(id), classes = "secondary") {
                            attributes["role"] = "button"
                            testId("peruutaOppijanumeronVaihto")
                            +UiText.Yki.OppijanumeronVaihto.peruuta
                        }
                    }
                }
            }
        }
    }
}
