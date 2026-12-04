#!/usr/bin/env bash
#
# Tarkistaa asennettujen npm-pakettien rekisteriallekirjoitukset ja
# alkuperätodistukset (`npm audit signatures`) annetussa hakemistossa.
#
# Komento tekee yhden pyynnön pakettia kohden, ja npm-rekisteri vastaa
# ajoittain rungolla, joka ei ole JSONia (FETCH_ERROR), joten tarkistus
# yritetään uudelleen. Oikea allekirjoitusvirhe toistuu joka yrityksellä.
#
# Käyttö: scripts/verify-npm-signatures.sh <hakemisto>

set -euo pipefail

source "$( dirname "${BASH_SOURCE[0]}" )/common-functions.sh"

if [ $# -ne 1 ]; then
  echo "Käyttö: $0 <hakemisto>" >&2
  exit 2
fi

cd "$REPO_ROOT/$1"

ATTEMPTS="${NPM_SIGNATURES_ATTEMPTS:-3}"
DELAY_SECONDS="${NPM_SIGNATURES_DELAY_SECONDS:-20}"

for attempt in $(seq 1 "$ATTEMPTS"); do
  if npm audit signatures; then
    exit 0
  fi
  if [ "$attempt" -lt "$ATTEMPTS" ]; then
    echo "::warning::npm audit signatures epäonnistui (yritys $attempt/$ATTEMPTS), uusi yritys $DELAY_SECONDS s kuluttua."
    sleep "$DELAY_SECONDS"
  fi
done

echo "::error::npm audit signatures epäonnistui $ATTEMPTS yrityksellä."
exit 1
