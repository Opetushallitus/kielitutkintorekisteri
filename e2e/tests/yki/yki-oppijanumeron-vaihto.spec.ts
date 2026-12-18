import { beforeEach, describe, expect, test } from "../../fixtures/baseFixture"

const UUSI_OPPIJANUMERO = "1.2.246.562.24.74064782358"

describe("YKI suorituksen oppijanumeron vaihto", () => {
  beforeEach(async ({ db, oauth, ykiSuoritus, basePage }) => {
    await db.withEmptyDatabase()
    await ykiSuoritus.insert(oauth, "ranja")

    await basePage.login()
  })

  test("vaihtaa oppijanumeron oppijanumerorekisterin tiedoilla", async ({
    page,
    ykiSuorituksetPage,
    ykiSuorituksenTiedotPage,
  }) => {
    await ykiSuorituksetPage.open()
    await ykiSuorituksetPage.setSearchTerm("Ranja")
    await ykiSuorituksetPage.filterSuoritukset()
    await ykiSuorituksetPage.openSuoritusDetails()
    const alkuperainenUrl = page.url()

    await page.getByTestId("vaihdaOppijanumero").click()
    await page.getByTestId("uusiOppijanumero").fill(UUSI_OPPIJANUMERO)
    await page.getByTestId("haeOppijanumeronTiedot").click()

    const vahvistus = page.getByTestId("oppijanumeronVaihdonVahvistus")
    await expect(vahvistus).toBeVisible()
    await expect(vahvistus).toContainText("Vesala-Testi")
    await expect(vahvistus).toContainText(UUSI_OPPIJANUMERO)

    await page.getByTestId("vahvistaOppijanumeronVaihto").click()

    await expect(page).not.toHaveURL(alkuperainenUrl)
    await expect(vahvistus).toHaveCount(0)
    await expect(ykiSuorituksenTiedotPage.getValue("Oppijanumero")).toHaveText(
      UUSI_OPPIJANUMERO,
    )
    await expect(page.getByRole("heading", { level: 1 })).toContainText(
      "Vesala-Testi",
    )

    await page.goto(alkuperainenUrl)
    await expect(
      page.getByText("Tämä on suorituksen vanhempi versio"),
    ).toBeVisible()
    await expect(page.getByTestId("vaihdaOppijanumero")).toHaveCount(0)
  })

  test("näyttää virheen tuntemattomasta oppijanumerosta", async ({
    page,
    ykiSuorituksetPage,
  }) => {
    await ykiSuorituksetPage.open()
    await ykiSuorituksetPage.setSearchTerm("Ranja")
    await ykiSuorituksetPage.filterSuoritukset()
    await ykiSuorituksetPage.openSuoritusDetails()

    await page.getByTestId("vaihdaOppijanumero").click()
    await page
      .getByTestId("uusiOppijanumero")
      .fill("1.2.246.562.24.99999999990")
    await page.getByTestId("haeOppijanumeronTiedot").click()

    const syotto = page.getByTestId("oppijanumeronVaihto")
    await expect(syotto).toBeVisible()
    await expect(syotto).toContainText(
      "Oppijanumeroa ei löydy oppijanumerorekisteristä.",
    )
    await expect(page.getByTestId("oppijanumeronVaihdonVahvistus")).toHaveCount(
      0,
    )
  })
})
