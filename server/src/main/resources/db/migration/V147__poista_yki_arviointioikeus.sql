-- Arviointioikeudet luetaan kausista (yki_arvioija_arviointikausi + yki_arvioija_arviointikausi_oikeus)
-- V146:sta alkaen, eika yki_arviointioikeus-tauluun ole sen jalkeen kirjoitettu eika sita ole luettu.
-- Taulu jatettiin V146:ssa paikalleen, jotta rinnakkain ajossa ollut vanha sovellusversio toimi
-- deployn ajan ja migraation tuloksen saattoi tarkistaa vanhaa taulua vasten.
--
-- Tyyppi yki_arvioija_tila jaa, koska muutosloki (yki_arvioija_kausi.tila) kayttaa sita.
DROP TABLE IF EXISTS yki_arviointioikeus;

-- Vanha sovellusversio on voinut luoda poistettujen eraajojen rivit uudelleen V146:n deployn aikana.
DELETE
FROM scheduled_tasks
WHERE task_name IN ('Paivita YKI-arvioijien arviointioikeusprojektio',
                    'Synkronoi YKI-arvioijien kaudet arviointioikeuksista');
