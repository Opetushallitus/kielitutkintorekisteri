import { beforeEach, describe, expect, test } from "../fixtures/baseFixture"

describe("Etusivun kojelautanäkymä", () => {
  beforeEach(async ({ db, basePage }) => {
    await db.withEmptyDatabase()
    await basePage.login()
  })

  test("näyttää viisi sektion korttia", async ({ indexPage, page }) => {
    await indexPage.open()

    const dashboard = page.getByTestId("dashboard")
    await expect(dashboard.getByTestId("yki-suoritukset-links")).toBeVisible()
    await expect(dashboard.getByTestId("yki-arvioijat-links")).toBeVisible()
    await expect(dashboard.getByTestId("vkt-links")).toBeVisible()
    await expect(dashboard.getByTestId("koto-kielitesti-links")).toBeVisible()
    await expect(dashboard.getByTestId("admin-links")).toBeVisible()

    await expect(
      dashboard.getByRole("heading", {
        name: "Yleinen kielitutkinto: suoritukset",
      }),
    ).toBeVisible()
    await expect(
      dashboard.getByRole("heading", {
        name: "Yleinen kielitutkinto: arvioijat",
      }),
    ).toBeVisible()
    await expect(
      dashboard.getByRole("heading", {
        name: "Valtionhallinnon kielitutkinto",
      }),
    ).toBeVisible()
    await expect(
      dashboard.getByRole("heading", {
        name: "Kotoutumiskoulutuksen kielitaidon päättötesti",
      }),
    ).toBeVisible()
    await expect(
      dashboard.getByRole("heading", { name: "Ylläpito" }),
    ).toBeVisible()
  })

  test("sivun otsikko on Kielitutkintorekisteri", async ({
    indexPage,
    page,
  }) => {
    await indexPage.open()

    await expect(page).toHaveTitle("Kielitutkintorekisteri")
  })

  test("Ohje-painike avaa yleisen käyttöohjeen uuteen välilehteen", async ({
    indexPage,
    page,
  }) => {
    await indexPage.open()

    const ohje = page.getByTestId("ohje-linkki")
    await expect(ohje).toHaveText("Ohje")
    await expect(ohje).toHaveAttribute("target", "_blank")
    await expect(ohje).toHaveAttribute(
      "href",
      "https://wiki.eduuni.fi/spaces/ophPPK/pages/628994016/Kielitutkintorekisterin+k%C3%A4ytt%C3%B6ohjeet",
    )
  })

  test("Ohje-painike osoittaa sivukohtaiseen ohjeeseen", async ({
    indexPage,
    ykiSuorituksetPage,
    page,
  }) => {
    await indexPage.open()
    await indexPage.getYkiSuorituksetLink().click()
    await ykiSuorituksetPage.expectContentToBeVisible()

    await expect(page.getByTestId("ohje-linkki")).toHaveAttribute(
      "href",
      "https://wiki.eduuni.fi/spaces/ophPPK/pages/659163740/YKI+-+suoritusrekisteri+ohjeet",
    )
  })

  test("YKI-kortin Suoritukset-linkki vie YKI:n suoritussivulle", async ({
    indexPage,
    ykiSuorituksetPage,
  }) => {
    await indexPage.open()
    await indexPage.getYkiSuorituksetLink().click()

    await ykiSuorituksetPage.expectContentToBeVisible()
  })

  test("tyhjästä kannasta latest-received näytetään viivana", async ({
    indexPage,
    page,
  }) => {
    await indexPage.open()

    const latest = page.getByTestId("latest-received").first()
    await expect(latest).toHaveText("—")
  })

  test("Ylläpito-kortista voi tyhjentää käännösvälimuistin", async ({
    indexPage,
    page,
  }) => {
    await indexPage.open()
    await indexPage.getTyhjennaKaannosvalimuistiButton().click()

    await expect(page.getByTestId("viewMessage")).toContainText(
      "Käännösvälimuisti tyhjennettiin",
    )
  })

  test("YKI-, VKT- ja koto-korttien sisältö ladataan fragmenttina ja korvaa paikkamerkit", async ({
    indexPage,
    page,
  }) => {
    const fragmentRequests = [
      page.waitForResponse(
        (r) => r.url().endsWith("/dashboard/yki-suoritukset") && r.ok(),
      ),
      page.waitForResponse(
        (r) => r.url().endsWith("/dashboard/yki-arvioijat") && r.ok(),
      ),
      page.waitForResponse((r) => r.url().endsWith("/dashboard/vkt") && r.ok()),
      page.waitForResponse(
        (r) => r.url().endsWith("/dashboard/koto") && r.ok(),
      ),
    ]

    await indexPage.open()
    await Promise.all(fragmentRequests)

    await expect(
      page.locator('[data-card-content="yki-suoritukset"]'),
    ).toHaveCount(0)
    await expect(
      page.locator('[data-card-content="yki-arvioijat"]'),
    ).toHaveCount(0)
    await expect(page.locator('[data-card-content="vkt"]')).toHaveCount(0)
    await expect(page.locator('[data-card-content="koto"]')).toHaveCount(0)
    await expect(
      page
        .getByTestId("yki-suoritukset-links")
        .getByRole("link", { name: "Tarkistusarvioinnit" }),
    ).toBeVisible()
    await expect(
      page
        .getByTestId("yki-arvioijat-links")
        .getByRole("link")
        .filter({ has: page.getByText("Arvioijat", { exact: true }) }),
    ).toBeVisible()
  })
})
