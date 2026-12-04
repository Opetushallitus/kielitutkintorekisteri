-- Arviointikaudet (yki_arvioija_arviointikausi + yki_arvioija_arviointikausi_oikeus) ovat tasta
-- eteenpain arviointioikeuksien ainoa lahde. Listan, CSV:n ja lomakkeiden kielikohtainen rivi
-- johdetaan niista lukuhetkella (Arviointioikeusnakyma), eika yki_arviointioikeus-tauluun enaa
-- kirjoiteta eika sita lueta.
--
-- Tama migraatio vie kausitauluihin sen tiedon, joka on tahan asti ollut vain
-- yki_arviointioikeus-taulussa: Solkin lahettamat arvioijat ja paivat, vanhentuneet kielet
-- (SWE10, ENG11, ENG12), rivit joilta alkupaiva puuttuu ja Solkin kirjaama PASSIVOITU-tila.
--
-- Taulu yki_arviointioikeus jatetaan paikalleen: rinnakkain ajossa oleva vanha sovellusversio
-- lukee sita deployn ajan, ja siita voi deployn jalkeen tarkistaa, etta johdettu rivi vastaa
-- vanhaa. Taulu poistetaan seuraavassa migraatiossa.
--
-- Migraation voi ajaa uudelleen: toinen ajo ei muuta mitaan. yki_arvioija.muokattu-sarakkeeseen
-- ei kosketa, joten yksikaan rivi ei palaa Solki-lahetysjonoon.

-- Arvioijan ensimmainen rekisterointipaiva on tahan asti luettu Solkin lahettamilta riveilta.
UPDATE yki_arvioija
SET arvioijan_ensimmainen_rekisterointipaiva =
        LEAST(yki_arvioija.arvioijan_ensimmainen_rekisterointipaiva, vanhin.paiva)
FROM (SELECT arvioija_id, min(ensimmainen_rekisterointipaiva) AS paiva
      FROM yki_arviointioikeus
      GROUP BY arvioija_id) vanhin
WHERE yki_arvioija.id = vanhin.arvioija_id
  AND yki_arvioija.arvioijan_ensimmainen_rekisterointipaiva IS DISTINCT FROM
      LEAST(yki_arvioija.arvioijan_ensimmainen_rekisterointipaiva, vanhin.paiva);

DROP TABLE IF EXISTS v146_tavoite;

-- Jokainen yki_arviointioikeus-rivi luokitellaan vertaamalla sita kausista johdettuun riviin.
--
-- Ehto 1. Alkupaiva: rivin kauden alkupaiva tai, jos se puuttuu, ensimmainen rekisterointipaiva.
-- Ehto 2. Katkaistava: tila on PASSIVOITU, mutta paattymispaiva puuttuu tai on tanaan tai
--         myohemmin. Kausitauluissa tilaa ei tallenneta, joten kausi paatetaan eiliseen. Jos
--         kielella on jo samana paivana alkanut ja ennen tata paivaa paattynyt kausi, kaytetaan
--         sen paattymispaivaa.
-- Ehto 3. LISAA: kieli ei ole yhdessakaan arvioijan kaudessa.
-- Ehto 4. SAMA: johdettu rivi vastaa rivia (tasot, alkupaiva ja paattymispaiva). Katkaistavalla
--         riittaa, etta johdettu kausi on jo paattynyt.
-- Ehto 5. KORVAA: rivi eroaa johdetusta ja silla on tallennettu tila. Tilan kirjoittaa vain
--         Solkin lahetys, joten rivi on Solkin tietoa ja voittaa kausitaulujen tiedon.
-- Ehto 6. MASTER_VOITTAA: rivi eroaa johdetusta eika silla ole tallennettua tilaa. Rivi on
--         Kielitutkintorekisterin kausista kirjoittama ja vanhentunut, joten kausitaulut voittavat.
CREATE TEMP TABLE v146_tavoite AS
WITH paiva AS (SELECT (now() AT TIME ZONE 'Europe/Helsinki')::date AS tanaan),
     johdettu AS (SELECT DISTINCT ON (kausi.arvioija_id, oikeus.kieli)
                         kausi.arvioija_id,
                         oikeus.kieli,
                         ARRAY(SELECT taso FROM unnest(oikeus.tasot) taso ORDER BY taso) AS tasot,
                         kausi.alkupaiva,
                         kausi.paattymispaiva
                  FROM yki_arvioija_arviointikausi kausi
                           JOIN yki_arvioija_arviointikausi_oikeus oikeus ON oikeus.kausi_id = kausi.id
                           CROSS JOIN paiva
                  ORDER BY kausi.arvioija_id,
                           oikeus.kieli,
                           (kausi.paattymispaiva < kausi.alkupaiva) IS TRUE,
                           CASE
                               WHEN kausi.alkupaiva > paiva.tanaan THEN 1
                               WHEN kausi.paattymispaiva < paiva.tanaan THEN 2
                               ELSE 0
                               END,
                           CASE WHEN kausi.alkupaiva > paiva.tanaan THEN kausi.alkupaiva END,
                           CASE
                               WHEN kausi.alkupaiva > paiva.tanaan THEN NULL
                               WHEN kausi.paattymispaiva < paiva.tanaan THEN kausi.paattymispaiva
                               ELSE kausi.alkupaiva
                               END DESC,
                           CASE WHEN kausi.alkupaiva > paiva.tanaan THEN kausi.id ELSE -kausi.id END),
     rivi AS (SELECT oikeus.arvioija_id,
                     oikeus.kieli,
                     ARRAY(SELECT taso FROM unnest(oikeus.tasot) taso ORDER BY taso)     AS tasot,
                     oikeus.tila,
                     oikeus.asha_numero,
                     COALESCE(oikeus.kauden_alkupaiva, oikeus.ensimmainen_rekisterointipaiva) AS alkupaiva,
                     oikeus.kauden_paattymispaiva                                         AS alkuperainen_paattymispaiva,
                     COALESCE(oikeus.tila = 'PASSIVOITU', false)
                         AND (oikeus.kauden_paattymispaiva IS NULL
                             OR oikeus.kauden_paattymispaiva >= paiva.tanaan)             AS katkaistava,
                     paiva.tanaan
              FROM yki_arviointioikeus oikeus
                       CROSS JOIN paiva),
     kohde AS (SELECT rivi.*,
                      CASE
                          WHEN rivi.katkaistava THEN COALESCE(
                                  (SELECT max(kausi.paattymispaiva)
                                   FROM yki_arvioija_arviointikausi kausi
                                            JOIN yki_arvioija_arviointikausi_oikeus oikeus
                                                 ON oikeus.kausi_id = kausi.id
                                   WHERE kausi.arvioija_id = rivi.arvioija_id
                                     AND oikeus.kieli = rivi.kieli
                                     AND kausi.alkupaiva = rivi.alkupaiva
                                     AND kausi.paattymispaiva < rivi.tanaan),
                                  rivi.tanaan - 1)
                          ELSE rivi.alkuperainen_paattymispaiva
                          END AS paattymispaiva
               FROM rivi)
SELECT kohde.arvioija_id,
       kohde.kieli,
       kohde.tasot,
       kohde.asha_numero,
       kohde.alkupaiva,
       kohde.paattymispaiva,
       kohde.alkuperainen_paattymispaiva,
       kohde.katkaistava,
       CASE
           WHEN johdettu.kieli IS NULL THEN 'LISAA'
           WHEN johdettu.tasot = kohde.tasot
               AND johdettu.alkupaiva = kohde.alkupaiva
               AND CASE
                       WHEN kohde.katkaistava THEN johdettu.paattymispaiva < kohde.tanaan
                       ELSE johdettu.paattymispaiva IS NOT DISTINCT FROM kohde.paattymispaiva
                   END THEN 'SAMA'
           WHEN kohde.tila IS NOT NULL THEN 'KORVAA'
           ELSE 'MASTER_VOITTAA'
           END AS toimenpide
FROM kohde
         LEFT JOIN johdettu
                   ON johdettu.arvioija_id = kohde.arvioija_id AND johdettu.kieli = kohde.kieli;

-- KORVAA: kieli poistetaan arvioijan muilta kausilta, jotka ovat paallekkain rivin alkuperaisen
-- jakson kanssa. Jakson ulkopuoliset kaudet jaavat historiaksi.
DELETE
FROM yki_arvioija_arviointikausi_oikeus oikeus
    USING yki_arvioija_arviointikausi kausi, v146_tavoite tavoite
WHERE oikeus.kausi_id = kausi.id
  AND tavoite.toimenpide = 'KORVAA'
  AND kausi.arvioija_id = tavoite.arvioija_id
  AND oikeus.kieli = tavoite.kieli
  AND (kausi.alkupaiva, kausi.paattymispaiva) IS DISTINCT FROM (tavoite.alkupaiva, tavoite.paattymispaiva)
  AND kausi.alkupaiva <= COALESCE(tavoite.alkuperainen_paattymispaiva, 'infinity'::date)
  AND COALESCE(kausi.paattymispaiva, 'infinity'::date) >= tavoite.alkupaiva;

-- Rivin kausi luodaan, ellei samoilla paivilla ole jo kautta. Katkaistu kausi merkitaan
-- passivoiduksi, jotta alkupaivan muokkaus ei laske sille uutta paattymispaivaa.
INSERT INTO yki_arvioija_arviointikausi (arvioija_id, alkupaiva, paattymispaiva, asha_numero, passivoitu)
SELECT DISTINCT ON (tavoite.arvioija_id, tavoite.alkupaiva, tavoite.paattymispaiva)
       tavoite.arvioija_id,
       tavoite.alkupaiva,
       tavoite.paattymispaiva,
       tavoite.asha_numero,
       CASE WHEN tavoite.katkaistava THEN now() END
FROM v146_tavoite tavoite
WHERE tavoite.toimenpide IN ('LISAA', 'KORVAA')
ORDER BY tavoite.arvioija_id, tavoite.alkupaiva, tavoite.paattymispaiva, tavoite.asha_numero NULLS LAST, tavoite.kieli
ON CONFLICT ON CONSTRAINT yki_arvioija_arviointikausi_unique DO NOTHING;

UPDATE yki_arvioija_arviointikausi kausi
SET asha_numero = viite.asha_numero
FROM (SELECT DISTINCT ON (tavoite.arvioija_id, tavoite.alkupaiva, tavoite.paattymispaiva)
             tavoite.arvioija_id,
             tavoite.alkupaiva,
             tavoite.paattymispaiva,
             tavoite.asha_numero
      FROM v146_tavoite tavoite
      WHERE tavoite.toimenpide IN ('LISAA', 'KORVAA')
        AND tavoite.asha_numero IS NOT NULL
      ORDER BY tavoite.arvioija_id, tavoite.alkupaiva, tavoite.paattymispaiva, tavoite.kieli) viite
WHERE kausi.arvioija_id = viite.arvioija_id
  AND kausi.alkupaiva = viite.alkupaiva
  AND kausi.paattymispaiva IS NOT DISTINCT FROM viite.paattymispaiva
  AND kausi.asha_numero IS NULL;

INSERT INTO yki_arvioija_arviointikausi_oikeus (kausi_id, kieli, tasot)
SELECT kausi.id, tavoite.kieli, tavoite.tasot
FROM v146_tavoite tavoite
         JOIN yki_arvioija_arviointikausi kausi
              ON kausi.arvioija_id = tavoite.arvioija_id
                  AND kausi.alkupaiva = tavoite.alkupaiva
                  AND kausi.paattymispaiva IS NOT DISTINCT FROM tavoite.paattymispaiva
WHERE tavoite.toimenpide IN ('LISAA', 'KORVAA')
ON CONFLICT ON CONSTRAINT yki_arvioija_arviointikausi_oikeus_unique DO UPDATE SET tasot = EXCLUDED.tasot;

-- Kausi, jolta viimeinenkin kieli siirtyi toiselle kaudelle, poistetaan.
DELETE
FROM yki_arvioija_arviointikausi kausi
WHERE kausi.arvioija_id IN (SELECT arvioija_id FROM v146_tavoite WHERE toimenpide = 'KORVAA')
  AND NOT EXISTS (SELECT 1 FROM yki_arvioija_arviointikausi_oikeus oikeus WHERE oikeus.kausi_id = kausi.id);

DROP TABLE IF EXISTS v146_tavoite;

-- Projektion paivitys ja kausien synkronointi projektiosta poistuvat, ja db-schedulerin
-- tehtavanimi on pysyva tunniste.
DELETE
FROM scheduled_tasks
WHERE task_name IN ('Paivita YKI-arvioijien arviointioikeusprojektio',
                    'Synkronoi YKI-arvioijien kaudet arviointioikeuksista');

COMMENT ON TABLE yki_arviointioikeus IS
    'KAYTOSTA POISTETTU (V146). Arviointioikeudet luetaan kausista (yki_arvioija_arviointikausi + yki_arvioija_arviointikausi_oikeus). Taulu poistetaan seuraavassa migraatiossa.';
