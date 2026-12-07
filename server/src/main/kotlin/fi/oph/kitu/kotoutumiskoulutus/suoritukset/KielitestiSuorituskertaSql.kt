package fi.oph.kitu.kotoutumiskoulutus.suoritukset

object KielitestiSuorituskertaSql {
    val SUORITUSKERRAT =
        """
        WITH henkilon_suoritukset AS (
            -- Ehto 1: Suoritukset kuuluvat samalle oppijalle, kun niillä on sama oppijanumero.
            --         Oppijanumerorekisterissä linkitetyt oppijanumerot ovat sama oppija.
            --         Organisaatio ei ole tunnistuksessa mukana, koska uusinnan voi järjestää
            --         toinen oppilaitos.
            SELECT s.id,
                   s.kurssi_id,
                   s.suoritusaika,
                   s.completed,
                   COALESCE(l.master_oid, s.oppijanumero) AS henkilo
            FROM koto_suoritus s
            LEFT JOIN koto_oppijanumero_linkitys l ON l.oppijanumero = s.oppijanumero
            WHERE s.oppijanumero IS NOT NULL
        ),
        suorituskerrat AS (
            -- Ehto 2: Uusintasuorituksella on eri kurssitunniste kuin ensisuorituksella, joten
            --         saman kurssin valmiit suoritukset ovat yksi suorituskerta. Sen päivä on
            --         niistä varhaisin.
            -- Ehto 3: Oppijan suorituskerroista päivältään ensimmäinen on ensisuoritus (1) ja
            --         loput uusintoja järjestyksessä (2 = 1. uusinta, 3 = 2. uusinta, ...).
            SELECT henkilo,
                   kurssi_id,
                   ROW_NUMBER() OVER (PARTITION BY henkilo ORDER BY MIN(suoritusaika), kurssi_id) AS suorituskerta,
                   COUNT(*) OVER (PARTITION BY henkilo) AS kertoja
            FROM henkilon_suoritukset
            WHERE completed
            GROUP BY henkilo, kurssi_id
        ),
        valmiit_kerrat AS (
            SELECT DISTINCT henkilo, kertoja FROM suorituskerrat
        )
        -- Ehto 4: Keskeneräinen suoritus kuuluu kurssinsa suorituskertaan, jos kurssilla on jo
        --         valmis suoritus. Muuten se on oppijan seuraava uusinta, jos oppijalla on valmis
        --         suoritus toisella kurssilla. Muuten sillä ei ole suorituskertaa.
        SELECT s.id,
               s.henkilo,
               COALESCE(k.suorituskerta, v.kertoja + 1)::int AS suorituskerta
        FROM henkilon_suoritukset s
        LEFT JOIN suorituskerrat k ON k.henkilo = s.henkilo AND k.kurssi_id = s.kurssi_id
        LEFT JOIN valmiit_kerrat v ON v.henkilo = s.henkilo AND NOT s.completed
        WHERE COALESCE(k.suorituskerta, v.kertoja + 1) IS NOT NULL
        """.trimIndent()
}
