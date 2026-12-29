package fi.oph.kitu

import org.springframework.jdbc.core.JdbcTemplate

fun JdbcTemplate.tyhjennaYkiSuoritukset() {
    execute("TRUNCATE TABLE yki_suoritus_lisatieto")
    execute("TRUNCATE TABLE yki_suoritus_oppijanumeron_korjaus")
    execute("TRUNCATE TABLE yki_suoritus_poistettu_oppijanumero")
    execute("TRUNCATE TABLE yki_oppijanumeron_poistopyynto")
    execute("TRUNCATE TABLE yki_suoritus CASCADE")
}

fun JdbcTemplate.tyhjennaArvioijahakemukset() {
    update("DELETE FROM yki_arvioijahakemus")
    update("DELETE FROM yki_arvioijahakemus_virhe")
    update("DELETE FROM yki_arvioijahakemus_tarkistettava")
    update("DELETE FROM yki_arvioijahakemus_koulutettava")
}
