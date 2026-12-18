ALTER TABLE yki_suoritus_oppijanumeron_korjaus
    ADD COLUMN sukupuoli    yki_sukupuoli,
    ADD COLUMN kansalaisuus text;

UPDATE yki_suoritus_oppijanumeron_korjaus korjaus
SET sukupuoli    = viimeisin.sukupuoli,
    kansalaisuus = viimeisin.kansalaisuus
FROM (SELECT DISTINCT ON (solki_id) solki_id, sukupuoli, kansalaisuus
      FROM yki_suoritus
      ORDER BY solki_id, last_modified DESC, id DESC) viimeisin
WHERE viimeisin.solki_id = korjaus.solki_id;

ALTER TABLE yki_suoritus_oppijanumeron_korjaus
    ALTER COLUMN sukupuoli SET NOT NULL,
    ALTER COLUMN kansalaisuus SET NOT NULL;

COMMENT ON COLUMN yki_suoritus_oppijanumeron_korjaus.kansalaisuus IS 'Oppijanumerorekisterin kansalaisuus maatjavaltiot1-koodina.';
