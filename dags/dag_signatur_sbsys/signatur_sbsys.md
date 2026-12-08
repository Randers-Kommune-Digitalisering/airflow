# Signatur SBSYS Airflow DAG
[**Formål**](#formål) | [**Beskrivelse**](#beskrivelse) | [**Afhængigheder**](#afh%C3%A6ngigheder) | [**Schedule**](#schedule)

## Formål

DAG'en `signatur_sbsys` behandler dokumenter modtaget via Signaturs API og
journaliserer dem på den tilhørende personalesag i SBSYS.

## Beskrivelse

- Henter uploads med status `RECEIVED` fra `signatur_fileupload` i
  `sbsys_ekstern`-databasen og behandler dem, indtil køen er tom.
- Slår ansættelsen og dens afdeling op i SD. Ved behov bruges Personaleweb til
  at finde eller oprette personalesagen. Afdelinger hentes enkeltvis ud fra
  identifikator; niveau 3-opslag henter organisationen for den relevante
  institution og derefter relevante afdelinger.
- Journaliserer PDF'en i SBSYS og gemmer resultatstatus i uploadens databasepost.
- Behandler resten af køen efter en uventet fejl på et upload, gemmer uploadet
  som `FAILED_TRY_AGAIN` og fejler DAG-kørslen, når køen er tom, hvis mindst
  ét upload gav en exception. Almindelige fejlstatusser fejler ikke DAG-kørslen.
- Sætter uploads, der har været `PROCESSING` i over 30 minutter, tilbage til
  `RECEIVED`, så de kan behandles igen efter et afbrudt forsøg. Hvis en aktiv
  behandling varer over 30 minutter, kan en anden kørsel behandle samme upload
  igen; journalisering skal derfor kontrolleres ved genforsøg.

**Dataflow:** Signatur sender CPR, ansættelse, institutionskode og PDF til
`sbsys-ekstern` API, som opretter upload-posten i Signaturs database
→ DAG'en læser upload-posten → SD/Personaleweb (opslag af ansættelse og
personalesag) → SBSYS (journalisering af PDF) → status i Signaturs database.

CPR, filnavne og dokumentindhold sendes ikke til XCom eller task-logs.
Testmiljøer må kun bruge syntetiske data.

## Afhængigheder

### Airflow Connections

Alle følgende connections findes allerede:

**Signaturs database:**
- **`sbsys_ekstern`**

**Conn Type:** Postgres

Bruges til at læse og opdatere uploads i `signatur_fileupload`.

*Required felter*:
- Connection id, Host, Schema (databasenavn), Login, Password og Port

**SBSYS Produktion:**
- **`sbsys_api_prod`**

Bruges til opslag af personalesager og journalisering af PDF'er.

*Required felter*:
- Connection id, Host (HTTPS SBSYS API-base-URL), Login (Client ID) og
  Password (Client Secret)
- Extra-felterne `token_url`, `username` og `password` til SBSYS-login

**SD Personaleweb:**
- **`sd_personaleweb`**

**Conn Type:** Generic

Bruges til opslag i SD API og login i Personaleweb-robotten.

*Required felter*:
- Connection id, Host (HTTPS SD API-base-URL), Login og Password
- Samme Login og Password bruges til SD API og Personaleweb; der kræves
  ingen særskilte robot-felter i Extra

## Schedule

- **Tidspunkt:** Dagligt kl. 18:00 (`Europe/Copenhagen`).
- **Catchup:** Deaktiveret; højst ét aktivt DAG-run.
- **Ved oprettelse:** DAG'en starter som paused og skal aktiveres efter
  overdragelsen.

DAG'en kan også trigges via Airflows DAG trigger API, når Signaturs API har
gemt et upload. Der er endnu ikke automatisk trigger i Signaturs endpoint;
dagens kørsel kl. 18:00 behandler uploads, som ikke er blevet trigget tidligere.
