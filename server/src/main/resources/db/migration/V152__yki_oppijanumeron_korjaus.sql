ALTER TABLE yki_suoritus
    ADD COLUMN koski_mitatoity timestamp with time zone;

COMMENT ON COLUMN yki_suoritus.koski_mitatoity IS 'Aika jolloin suorituksen KOSKI-opiskeluoikeus on mitätöity KOSKI-järjestelmässä oppijanumeron vaihdon yhteydessä.';

CREATE TABLE yki_suoritus_oppijanumeron_korjaus
(
    solki_id         integer PRIMARY KEY,
    alkuperainen_oid henkilo_oid,
    korjattu_oid     henkilo_oid              NOT NULL,
    sukunimi         text                     NOT NULL,
    etunimet         text                     NOT NULL,
    hetu             text,
    korjattu         timestamp with time zone NOT NULL,
    korjaaja_oid     henkilo_oid              NOT NULL
);

COMMENT ON TABLE yki_suoritus_oppijanumeron_korjaus IS 'Virkailijan tekemä YKI-suorituksen oppijanumeron vaihto. Solkin lähetykseen, jossa on alkuperäinen oppijanumero, sovelletaan korjattu oppijanumero, nimet ja henkilötunnus ennen tallennusta.';
COMMENT ON COLUMN yki_suoritus_oppijanumeron_korjaus.alkuperainen_oid IS 'Solkin lähettämä oppijanumero ennen ensimmäistä vaihtoa; NULL, jos suorituksella ei ollut oppijanumeroa.';
