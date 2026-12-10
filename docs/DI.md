# DI · AEA4 Auditoria i AEA5 Construcció del centre de control

## Material proporcionat

`naus.fxml` i `NausController` estan acabats. `control.fxml` és un BorderPane buit amb el controlador associat. `ControlController` només rep el motor i els snapshots. `estil.css` conté un estil mínim. No s’inclou una resolució del panell.

Executa `mvn javafx:run`: veuràs una finestra buida i la finestra dels coets funcional. Pots iniciar les 20 missions inicials des de la finestra dels coets. Utilitza MotorDemo mentre desenvolupes DI, sense esperar la implementació concurrent de PSP.

## AEA5 · Desenvolupament pas a pas

1. **Parteix del disseny de l’AEA4.** Implementa els requisits i el mock-up auditat; justifica els canvis i relaciona requisits, controls i proves.
2. **Construeix `control.fxml` amb Scene Builder.** Conserva `fx:controller="cat.iesebre.missio.ControlController"`. Crea els components i assigna els teus `fx:id` i `onAction`.
3. **Mostra l’estat.** Implementa `mostra(Snapshot)` amb una taula de missions (ID, estat, plataforma/origen i progrés de fase), detall de la seleccionada, recursos, cua i resum. Diferencia combustible disponible, reservat, consumit i reposat; equips lliures i totals.
4. **Crea els formularis.** Alta de missions (quantitat, combustible, equips, preparació mínima/màxima i durada de llançament), alta de plataformes, augment d’equips i reposició de combustible. Valida valors i intervals. Genera IDs únics; sorteja una durada de preparació per missió en crear-la i conserva-la al model.
5. **Connecta les ordres.** Utilitza `Motor.inicia`, `afegeixMissions`, `afegeixPlataforma`, `afegeixEquips`, `reompleCombustible`, `cancella`, `cancellaLot` i `reinicia`. Gestiona les excepcions amb missatges comprensibles. El motor continua sent l’autoritat sobre recursos i estats.
6. **Controla la interacció.** Conserva la selecció durant els refrescos; habilita accions segons l’estat. Distingeix cancel·lar una missió d’aturar el lot. Explica les conseqüències de l’aturada i del reinici; no permetis cancel·lar un coet ja encès.
7. **Aplica estils i accessibilitat.** Completa `estil.css`, associa etiquetes i camps, defineix un ordre de focus coherent i comunica els estats amb text, sense dependre només del color.
8. **Valida amb usuaris.** Prova els recorreguts, els errors, l’estat buit i moltes missions. Registra dificultats amb una persona d’un altre grup i aplica almenys dues millores. Afegeix proves dels controls que hagis implementat.

## Connexió proporcionada

`SimuladorApp` invoca `connecta(Motor)` una vegada i `mostra(Snapshot)` al fil JavaFX. Mantén aquestes signatures. No afegeixis un altre receptor amb `motor.observa`: l’aplicació ja distribueix cada snapshot a les dues finestres. No facis esperes, IPC ni reserves de recursos al controlador.

## Dues activitats diferenciades

### AEA4 · Usabilitat aplicada I (6 h, RA4)

Auditeu NausEspaials (no el panell buit): sis problemes, quatre heurístiques, evidència, autoria i gravetat; priorització i prova exploratòria amb usuaris.

Definiu almenys vuit requisits verificables del centre (sis funcionals i dos d’usabilitat), amb ID, prioritat, criteri d’acceptació i component. Cobriu consulta de missions i recursos, altes de missions/plataformes/equips, reposició, inici, cancel·lació, aturada i reinici.

El mock-up de baixa fidelitat és obligatori; no cal programar-lo. Mostreu la vista principal i tres estats: normal, error i confirmació. Vinculeu els requisits i almenys tres patrons al disseny. Un altre grup l’audita amb quatre observacions sobre tres heurístiques i simula dos recorreguts: alta amb correcció d’error i reposició. Apliqueu dues revisions documentades.

Lliureu AEA4_DI_GrupXX_Usabilitat.pdf (6-8 pàgines, annexos visuals opcionals). Ponderacions: auditoria de NausEspaials i prova 25%, requisits 20%, mock-up i patrons 20%, auditoria del mock-up i revisions 25%, aportació individual 10%. Distribució de les 6 h: exploració 30 min, auditoria 60, requisits i patrons 60, prova 45, mock-up i revisió 120, informe 45.

### AEA5 · Validació de formularis i feedback d’error (RA4)

La construcció descrita als passos anteriors correspon a aquesta AEA. Desenvolupeu control.fxml, ControlController.java i estil.css, amb MotorDemo. Valideu camps obligatoris, enters, rangs, intervals i restriccions del motor; expliqueu els errors i permeteu corregir-los sense perdre les dades. Diferencieu error de format, rebuig de negoci i espera de recursos. Confirmeu les accions acceptades a partir de l’estat del motor.

Prepareu almenys 12 casos de prova vàlids, invàlids i límit. Feu una prova del panell amb un altre grup i apliqueu dues millores. Lliureu projecte Maven en ZIP, informe de 4-6 pàgines i README. Ponderacions: construcció i connexió 25%, validacions 25%, feedback 25%, proves i millores 15%, aportació individual 10%. La durada queda segons la planificació del mòdul.

PSP continua encarregant-se de MotorConcurrent, PlataformaConsumer i els fils dels coets. DI no ha d’esperar que aquesta implementació estigui acabada.
