CREATE TABLE yki_oppijanumeron_poistopyynto
(
    oppijanumero henkilo_oid PRIMARY KEY,
    lisatty      timestamp with time zone NOT NULL DEFAULT now(),
    kasitelty    timestamp with time zone,
    virhe        text
);

COMMENT ON TABLE yki_oppijanumeron_poistopyynto IS 'Jono oppijanumeroista, jotka poistetaan kaikilta YKI-suorituksilta. Täytetään skriptillä scripts/yki_oppijanumeroiden_poisto.py ja käsitellään käsin käynnistettävällä eräajolla.';
COMMENT ON COLUMN yki_oppijanumeron_poistopyynto.kasitelty IS 'Aika jolloin oppijanumero oli poistettu jokaiselta suoritukselta; NULL = käsittelemättä tai epäonnistunut.';
COMMENT ON COLUMN yki_oppijanumeron_poistopyynto.virhe IS 'Viimeisimmän ajon epäonnistuneet suoritukset (Solki-tunniste ja syy).';

CREATE TABLE yki_suoritus_poistettu_oppijanumero
(
    solki_id     integer                  NOT NULL,
    oppijanumero henkilo_oid              NOT NULL,
    poistettu    timestamp with time zone NOT NULL,
    PRIMARY KEY (solki_id, oppijanumero)
);

COMMENT ON TABLE yki_suoritus_poistettu_oppijanumero IS 'YKI-suoritukselta epäluotettavana poistettu oppijanumero. Jos Solki lähettää suorituksen uudelleen samalla oppijanumerolla, se tallennetaan ilman oppijanumeroa.';
