# Missió concurrent · Base JavaFX per a PSP i DI

Java 17 + JavaFX 17.0.18 · Institut de l’Ebre · DAM2

## Inici ràpid

1. Instal·la un **JDK 17** complet i **Maven 3.9+**. Comprova `java -version` i `mvn -version`.
2. Descomprimeix aquest paquet en una carpeta nova i entra a `NausEspaials` (on hi ha `pom.xml`).
3. Executa:

```sh
mvn clean test
mvn javafx:run
```

Maven descarrega JavaFX i les biblioteques natives de la plataforma. La primera execució necessita Internet. Les ordres són les mateixes a Windows, macOS i Linux; el JDK i JavaFX han de tenir l’arquitectura adequada per a l’ordinador.

S’obren **dues finestres de la mateixa sessió**: centre de control i visualització dels coets. Tancar-ne una tanca totes dues. No s’inclouen els antics JAR Swing: `java -jar NausEspaials.jar` ja no és l’ordre d’aquesta versió. `mvn package` compila i empaqueta, però el JAR resultant no és un executable autònom amb JavaFX incorporat; utilitza `mvn javafx:run`.

A IntelliJ, Eclipse o NetBeans importa `pom.xml` com a projecte Maven, selecciona JDK 17 i executa l’objectiu `javafx:run`. No cal instal·lar manualment un SDK JavaFX si uses Maven.

## Què es proporciona i què queda pendent?

- **`naus.fxml` és l’única interfície acabada**: mostra plataformes i coets, recursos, selecció de missió, inici, cancel·lació i aturada.
- **`control.fxml` és un contenidor buit**, editable amb Scene Builder. `ControlController` només conserva la connexió amb el motor i l’últim snapshot; l’alumnat ha de construir tot el panell.
- En arrencar s’obren la finestra dels coets funcional i la finestra buida del futur centre de control. No és un error de càrrega.
- La demo inclou 2 plataformes, 3 equips, 100 unitats de combustible i 20 missions inicials. Es pot iniciar des de la finestra dels coets.
- El motor conserva les operacions d’alta de plataformes, missions i equips, reposició i reinici. Els controls corresponents els ha de crear l’alumnat a DI.
- Preparació aleatòria fixada al model i combustible amb balanç inicial + reposat = disponible + reservat + consumit.
- Una sola missió activa en el motor demo. Les bastides PSP no resolen processos ni fils de coet.

Límits visuals: 12 plataformes, 100 equips, 2.000 missions/sessió. Reposició d’1 a 100.000 unitats per acció i màxim acumulat d’1.000.000. Cal ampliar els equips abans d’admetre missions que en demanin més que el total actual. Una falta de combustible posa la missió en espera fins que es reposa o es cancel·la.

## Estructura

| Fitxer | Responsabilitat |
|---|---|
| `Model.java` | Records immutables i estats, sense dependències gràfiques |
| `Motor.java` | Contracte comú entre motor i interfícies |
| `MotorDemo.java` | Referència seqüencial amb rellotge avançable per proves |
| `MotorConcurrent.java` | Bastida pendent d’implementar a PSP |
| `PlataformaConsumer.java` | Punt d’entrada pendent del procés fill de PSP |
| `SimuladorApp.java` | Obre dues finestres i distribueix snapshots al fil JavaFX |
| `FabricaMotor.java` | Selecciona demo o implementació concurrent |
| `ControlController.java` | Bastida pendent: formularis, ordres i presentació del panell |
| `NausController.java` | Controls i dibuix dels coets |
| `control.fxml`, `naus.fxml` | Panell buit i vista dels coets acabada, editables amb Scene Builder |
| `estil.css` | Estils de les dues finestres |

Les fonts són a `src/main/java/cat/iesebre/missio/` i els recursos a `src/main/resources/cat/iesebre/missio/`.

## PSP

Consulta [docs/PSP.md](docs/PSP.md). Implementa el motor, processos consumidors, IPC i fils dels coets. El procés principal gestiona recursos i cues amb mutex; cada plataforma és un procés fill i cada coet un fil dins del fill. Fork/join amb start/join diferit.

```sh
mvn javafx:run -Djavafx.args="--motor=concurrent"
```

Aquest mode falla explícitament mentre la bastida no està implementada. No és el solucionari.

## DI

Consulta [docs/DI.md](docs/DI.md). Treballa amb el motor demo, desenvolupa control.fxml, CSS i el controlador sense tocar les regles de negoci. A l’AEA4 s’audita NausEspaials, es defineixen els requisits del centre i s’elabora i audita un mock-up; a l’AEA5 es construeix el panell, amb validació de formularis i feedback d’error. MotorDemo permet treballar sense esperar PSP.

## Contracte i fils

`Motor.observa` registra un receptor i publica l’estat inicial. Els snapshots són coherents i immutables; el motor els publica en ordre i fora del mutex. `SimuladorApp` conserva l’últim snapshot en un AtomicReference i el presenta a les dues vistes des del fil JavaFX. No executa controls gràfics des dels fils del motor.

El refresc pot agrupar actualitzacions: el registre és de **canvis observats**, no un registre exhaustiu d’esdeveniments IPC. PSP ha de disposar del seu registre de protocol per a depuració i proves.

Les ordres del motor i `close()` han de retornar ràpidament. No feu sleep, join, waitFor ni lectures IPC al fil JavaFX. El rellotge gràfic només avança `MotorDemo`; no impulsa `MotorConcurrent`.

La API conserva camps i operacions del contracte anterior però passa de `MissioUI.Motor` a `Motor` i de `MissioUI.Missio` a `Model.Missio` (també Snapshot, Estat i VistaMissio). No barregeu les classes Swing amb aquest projecte.

## Proves

`mvn test` executa les proves del motor seqüencial sense pantalla. `mvn -Pgui-tests test` afegeix la càrrega FXML, controls i sincronització de vistes; requereix un entorn gràfic. Vegeu [docs/VALIDACIO.md](docs/VALIDACIO.md) per les comprovacions efectuades i les limitacions.

Documentació JavaFX: https://openjfx.io/openjfx-docs/

## Captures de la base

![Naus espacials](docs/captures/naus.png)
