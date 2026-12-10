# Delta Nexus behandling
[**Formål**](#formål) | [**Dataflow**](#dataflow) | [**Beskrivelse**](#beskrivelse) | [**Afhængigheder**](#afhængigheder) | [**Schedule**](#schedule)

Se også [delta_nexus_polling](/dags/delta_nexus_polling/grid) ([dokumentation](delta_nexus_polling.md)), som finder ændringerne og udløser denne DAG.

## Formål

Opdatere organisationstilknytninger, identitetsfelter, primære organisation, standardleverandør og stillingsbetegnelse i Nexus for brugere udvalgt af [delta_nexus_polling](/dags/delta_nexus_polling/grid) og rapportere ændringerne.

## Dataflow

Registrerings-ID'er, bruger-UUID'er og gyldighedsdato fra polling-DAG'en → person- og organisationsoplysninger fra Delta → opdatering af Nexus → dansk ændringsrapport via email.

Personoplysninger hentes først i denne DAG; kun ID'er og gyldighedsdato modtages fra polling-DAG'en.

## Beskrivelse

**`delta_nexus_processing`** henter de valgte brugeres personoplysninger, aktive engagementer, administrative enheder og jobfunktion fra Delta på gyldighedsdatoen. Den valgte primære administrative enhed indgår altid i listen over brugerens administrative enheder, også når den ikke ellers ville være med på grund af underenheder. Nexus-klienten synkroniserer STS-organisationer og finder brugeren via ADGUID; STS-import eller tilknytning af en eksisterende professionel kan udføre API-kald med sideeffekter, og en ny professionel kan oprettes. Delta-organisationer, der ikke findes blandt aktive Nexus-organisationer, logges ved navn og beskrives i rapporten; de springes over uden at fejle brugerens behandling. Øvrige organisationstilknytninger opdateres i Nexus efter Delta-enhedernes UUID'er, mens rapportens navne for tilføjede organisationer hentes fra Nexus. Efter en opdatering genlæses brugerens Nexus-organisationer, før den primære organisation vælges og konfigurationen opdateres. Ændringer i identitetsfelter, stillingsbetegnelse og standardleverandør gemmes ligeledes i Nexus og beskrives i rapporten.

Behandlings-DAG'en sender en HTML-rapport på dansk med ét hovedpunkt pr. person og et underpunkt for hver foreslået ændring. Uændrede personer får punktet "Ingen ændringer". Fejl fra Nexus-opdateringen og behandling, der springes over, fremhæves med rød, fed tekst på både bruger og fejlpunkt; vellykkede ændringer for samme bruger vises normalt. Hvis ADGUID, UserName eller UserPrincipalName mangler eller er null i Delta, logges de manglende feltnavne som fejl i Airflow, Nexus-opdateringen springes over for personen, og fejlen vises i rapporten; dette fejler ikke kørslen. Hvis Nexus afviser oprettelse som dublet, gentages søgning og import én gang; ved endnu en dublet logges fejlen, og personen springes over uden at fejle kørslen. Rapporten sendes kun, når alle personer er behandlet uden øvrige fejl; fejlede forsøg sender ingen email, heller ikke ved genforsøg. Airflow-variablen `DELTA_NEXUS_SHOW_FAILED_ONLY` viser kun personer med fejl eller sprunget-over behandling, når den er `true`; når den er `false`, vises alle personer og ændringer. Rapporten kan indeholde navne, brugernavne og UPN'er. Modtagerne angives i Airflow-variablen `DELTA_NEXUS_REPORT_EMAILS` (se [Afhængigheder](#afhængigheder)) og skal være godkendte og adgangsbegrænsede. Anvend kommunens gældende processer for risikovurdering, sikker transport og opbevaring af emails, Airflow-logs og kørselsmetadata.

## Afhængigheder

:key: | **Airflow Connections**

**Delta API:**
- **`delta_prod`**
- **Conn Type:** HTTP
- **Påkrævede felter:** Host, Login, Password og Extra med `token_url`.

**Nexus API:**
- **`nexus_prod`**
- **Conn Type:** HTTP
- **Påkrævede felter:** Host, Login, Password og Extra med `token_url`.

Airflows email-backend skal være konfigureret til at sende behandlingsrapporten. API-legitimationsoplysninger opbevares i Airflow Connections, ikke i DAG-koden.

### Airflow Variables
**Rapportmodtagere**
- **Key:** `DELTA_NEXUS_REPORT_EMAILS`
- **Format (JSON):** `["modtager@example.org"]`
- **Beskrivelse:** Liste af mailadresser til ændringsrapporten. Listen føjes desuden til de almindelige fejlmailmodtagere ved opgavefejl. Mangler variablen, eller er listen tom, indlæses DAG'en stadig, men der sendes ingen rapport. Variablen læses ved indlæsning af DAG'en, så ændringer træder i kraft ved næste indlæsning.

**Vis kun fejl i rapporten**
- **Key:** `DELTA_NEXUS_SHOW_FAILED_ONLY`
- **Format:** `true` eller `false` (standard `false`)
- **Beskrivelse:** Når den er `true`, viser rapporten kun personer med fejl eller sprunget-over behandling; når den er `false`, vises alle personer og ændringer. Læses ved hver kørsel.

## Schedule

- **`delta_nexus_processing`:** Ingen selvstændig tidsplan; udløses kun af [delta_nexus_polling](/dags/delta_nexus_polling/grid).
- Startdato 9. november 2026 kl. 00:00 i `Europe/Copenhagen`, `catchup=False` og højst én aktiv kørsel. Ét retry med 30 minutters mellemrum. DAG'en er sat til at være pauseret ved oprettelse.
