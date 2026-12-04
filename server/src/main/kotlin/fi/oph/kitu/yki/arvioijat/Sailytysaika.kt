package fi.oph.kitu.yki.arvioijat

/**
 * Arvioijarekisterimerkinnan sailytysaika. Laskenta alkaa hetkesta, jona merkinta muuttui
 * passiiviseksi: hallintopaatoksella passivoidulla se on [YkiArvioijaEntity.passivoitu], kauden
 * umpeutumiseen paattyneella kauden viimeinen voimassaolopaiva. Jos kumpaakaan ei ole tiedossa,
 * merkinta ei vanhene lainkaan.
 */
object Sailytysaika {
    const val VUOSIA = 5L

    /** Alkuhetki SQL:na: passivointihetki tai, jos sita ei ole, viimeisen kauden paattymispaiva. */
    const val ALKUHETKI_SQL = """
        COALESCE(
            yki_arvioija.passivoitu::date,
            (
                SELECT max(paattymispaiva)
                FROM yki_arvioija_arviointikausi
                WHERE yki_arvioija_arviointikausi.arvioija_id = yki_arvioija.id
            )
        )
    """
}
