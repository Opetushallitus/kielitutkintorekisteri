ALTER TABLE yki_suoritus
    ADD COLUMN koski_mitatoity timestamp with time zone;

COMMENT ON COLUMN yki_suoritus.koski_mitatoity IS 'Aika jolloin suorituksen KOSKI-opiskeluoikeus on mitätöity KOSKI-järjestelmässä. Mitätöityä versiota ei lähetetä uudelleen.';
