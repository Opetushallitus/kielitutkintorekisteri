package fi.oph.kitu.yki.arvioijat

/**
 * Muutoslokin vanhoille riveille Solkista tallennettu tila. Kitu kirjoittaa aina NULLin ja tila
 * lasketaan kauden paivista, ks. [Rekisterointitila]; vanhoilla riveilla vaikuttaa vain [PASSIVOITU].
 */
enum class YkiArvioijaTila {
    AKTIIVINEN,
    PASSIVOITU,
}
