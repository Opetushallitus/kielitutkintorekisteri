package fi.oph.kitu.yki.arvioijat

/**
 * Kumpi jarjestelma tuotti tallennettavan muutoksen. Ratkaisee, jaako rivi Solki-lahetysjonoon
 * ja kirjoitetaanko kitun omat kentat (passivointihetki, puhelinnumero).
 */
enum class Tallennuslahde {
    /** Virkailijan syotto kitussa: kitu on master, ja muutos on lahetettava Solkiin. */
    KITU,

    /** Solkin sisaantuleva push: data on jo Solkissa, eika sita lahetata takaisin. */
    SOLKI,
}
