# Signatur SBSYS Airflow DAG
[**Formål**](#formål) | [**Beskrivelse**](#beskrivelse) | [**Afhængigheder**](#afh%C3%A6ngigheder) | [**Schedule**](#schedule)

## Formål

DAG'en `signatur_sbsys` behandler dokumenter modtaget via Signaturs API og
journaliserer dem på den tilhørende personalesag i SBSYS.

## Beskrivelse

- Henter uploads med status `RECEIVED` fra `signatur_fileupload` i
  `sbsys_ekstern`-databasen og behandler dem, indtil køen er tom.
- Slår ansættelsen, dens afdeling og organisation op i SD og matcher hver
  SBSYS-sag én gang mod afdelingen og niveau 3-gruppen. Kun hvis ingen sag matcher, bruges
  Personaleweb til at finde eller oprette personalesagen. Ved fund kontrolleres
  SBSYS efter 5 sekunder og, hvis ingen sag matcher, én sidste gang efter
  yderligere 30 sekunder. De samme organisationsoplysninger genbruges.
- Journaliserer kun PDF'en i SBSYS, hvis sagen har præcis ét delforløb.
  Ved flere delforløb markeres uploadet som `FAILED` til manuel afklaring.
  Resultatstatus gemmes i uploadens databasepost.
- Behandler resten af køen efter en uventet fejl på et upload, gemmer uploadet
  som `FAILED` og fejler DAG-kørslen, når køen er tom, hvis mindst ét upload
  gav en exception. `FAILED_TRY_AGAIN` bliver ikke automatisk behandlet igen
  af denne DAG.
- Markerer uploads, der har været `PROCESSING` i over 30 minutter, som
  `FAILED` og fejler DAG-kørslen. Kontroller først i SBSYS, om dokumentet
  allerede blev journaliseret, før et sådant upload sættes tilbage til
  `RECEIVED` manuelt. Automatisk genbehandling kan ellers give dubletter.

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

**SD API:**
- **`sd_silkeborgdata`**

**Conn Type:** HTTP

Bruges til opslag af ansættelse, afdeling og organisation i SD API.

*Required felter*:
- Connection id, Host (HTTPS SD API-base-URL), Login og Password

**SD Personaleweb:**
- **`sd_personaleweb`**

**Conn Type:** Generic

Bruges kun til login i Personaleweb-robotten.

*Required felter*:
- Connection id, Host (Personaleweb-URL), Login og Password

## Schedule

- **Tidspunkt:** Dagligt kl. 18:00 (`Europe/Copenhagen`).
- **Catchup:** Deaktiveret; højst ét aktivt DAG-run.
- **Ved oprettelse:** DAG'en starter som paused og skal aktiveres efter
  overdragelsen.

DAG'en kan også trigges manuelt eller via Airflows DAG trigger API, når Signaturs
API har gemt et upload. Den daglige kørsel behandler resterende uploads med
status `RECEIVED`.
