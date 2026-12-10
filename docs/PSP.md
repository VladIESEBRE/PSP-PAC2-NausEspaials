# PSP · Guia de treball sobre la base JavaFX

## Arquitectura requerida

| Element | Implementació | Responsabilitat |
|---|---|---|
| Centre de control i `MotorConcurrent` | Procés principal | Gestionar missions, combustible, equips, límit global de coets i les dues finestres |
| Cada plataforma | Procés fill amb `ProcessBuilder` | Preparar missions, crear els fils dels seus coets i fer-ne `join()` |
| Cada coet/missió llançada | Fil dins del procés fill de la plataforma | Executar el llançament i enviar progrés i finalització al centre per IPC |

## Què programa l'alumnat?

Implementa `MotorConcurrent implements Motor`, `PlataformaConsumer` i el
`Runnable` dels coets. La GUI i `l’adaptador de publicació de SimuladorApp` ja estan fets. `MotorDemo` segueix
sent seqüencial i no resol la pràctica. No es proporciona MotorConcurrent resolt.

1. El centre manté cua, combustible i equips. Crea un procés persistent per plataforma.
2. Reserva conjunta i atòmicament combustible i equips i envia `PREPARA` amb els temps
   ja mostrejats. Cada fill prepara una missió alhora i informa per IPC.
3. El fill crea un `Thread` per coet i fa **fork** amb `start()`. El fil espera una
   porta local; `FIL_A_PUNT` confirma que s'ha pogut arrencar. Només avança amb `ENCEN`.
4. El pare decideix cancel·lació contra autorització d'encesa, respectant un límit
   global (p. ex. 2 coets). Registra consum i estat abans d'enviar `ENCEN` amb token únic.
   Aquesta autorització és el punt de no retorn. Si falla l'enviament després de
   registrar-la, no es retorna combustible: cal resoldre la incertesa i aturar el fill.
5. El fill valida l'autorització, activa el fil i pot preparar la següent missió
   mentre el coet vola. Cada fil publica progrés 0–100 i finalització per IPC.
6. El fill fa **join** dels seus fils en drenar una ronda, aturar o tancar. No fa
   `join()` immediatament després de cada `start()`. El receptor d'ordres segueix actiu;
   un coordinador del fill espera amb timeout i envia `JOIN_COMPLET` quan tots han acabat.
7. El pare rep `JOIN_COMPLET`; no pot fer `join()` d'un Thread d'un altre procés.
   En tancar espera els processos amb `waitFor`, fora de el fil JavaFX.

Es treballa el patró fork/join amb `Thread.start()` i `Thread.join()`, sense exigir
`ForkJoinPool`. Cada coet té un fil propi dins del fill. Un semàfor independent per
fill no limita el total global: els permisos o el recompte autoritatiu són al pare.

## Protocol i errors que ha de resoldre l'alumnat

- Ordres: `PREPARA`, `ENCEN`, `CANCELLA`, `DRENA`, `ATURA_LOT`, `TANCA`.
- Respostes: `DISPONIBLE`, `DEMANA_MISSIO`, `PROGRES_PREPARACIO`, `PREPARADA`, `FIL_A_PUNT`,
  `PROGRES_COET`, `FINAL`, `CANCEL_LADA`, `JOIN_COMPLET`, `ERROR`.
- Cada missatge inclou sessió, plataforma i missió; l'autorització té token únic.
  Valida origen i transicions, i ignora duplicats o missatges obsolets.
- Serialitza línies completes i fes flush: tots els fils d'un fill comparteixen stdout.
  Usa stderr per diagnòstics i drena'l al pare. No bloquegis el fil JavaFX ni el lock amb IPC.
- Si falla `start()`, retorna la reserva. Si mor un fill, resol totes les seves
  missions: retorna reserves prèvies a l'autorització i conserva el consum posterior.
- No reutilitzis recursos ni capacitat fins a confirmar l'aturada o mort del treball.
  Tanca la ronda abans del join; les altes següents s'assignen a una ronda posterior.
- `TANCA` provoca cancel·lació prèvia, join i sortida del fill. Escala amb timeout,
  interrupció cooperativa i, si el fill no respon, destroy/destroyForcibly verificats.

## Condició de carrera amb combustible

Dos fils gestors del pare intenten reservar 80 amb un saldo de 100. Reprodueix la
cursa amb una barrera en una prova aïllada i corregeix-la protegint comprovació i
reserva conjunta de combustible/equips. La segona petició espera; reposar 60 i tenir
prou equips permet continuar. Protegeix també reposició, cancel·lació i consum.
Un `synchronized` o una variable `static` al fill no protegeix la memòria del pare.
Si el centre serialitza totes les ordres, justifica-ho i conserva l'experiment aïllat.

## Productors i consumidors (a implementar)

El centre actua com a productor en generar missions inicials o rebre missions del
formulari `+ Missions` o del generador de proves. Les missions són les dades produïdes
i formen una **cua limitada de missions pendents** al procés principal. Cada
`PlataformaConsumer` les demana per IPC. No cal mantenir una llista de productors.

1. Cada productor entrega un lot a `afegeixMissions`. El centre valida IDs, demandes
   i capacitat, i admet tot el lot o el rebutja sense bloquejar la GUI.
2. Cada procés de plataforma és un consumidor. En estar disponible envia `DEMANA_MISSIO`
   amb sessió, plataforma i identificador de petició; només una petició pendent per plataforma.
3. El centre retira una missió de la cua i l'assigna exactament una vegada a aquell
   consumidor. Si la cua és buida, manté la petició pendent; no hi ha sondeig actiu.
4. Si falten recursos, manté la missió assignada en ESPERANT_RECURSOS sense reserves
   parcials. En obtenir-los reserva conjuntament i envia `PREPARA`. La missió assignada
   ja no compta com a pendent a la cua.
5. El fill prepara i crea el fil del coet. Després de rebre `ENCEN`, queda disponible
   per demanar una altra missió mentre els seus coets continuen executant-se.
6. Una cua temporalment buida no és final de sessió. El centre tanca explícitament
   l'admissió d'una ronda i envia `DRENA` quan ja no queden missions d'aquella ronda
   pendents ni preparacions. El fill fa join i confirma `JOIN_COMPLET`.

La cua Java només existeix al pare: els consumidors accedeixen al servei per IPC,
no comparteixen directament un BlockingQueue entre JVM. Un productor és un rol;
no s'exigeix crear un fil nou per cada clic ni per cada missió.

## Disseny amb mutex (a implementar a MotorConcurrent)

- Un `ReentrantLock` al pare protegeix: cua FIFO limitada de missions, cua FIFO de
  peticions consumidores, mapa d'assignacions, recursos i flags de sessió.
- Una petició pendent com a màxim per plataforma; les cues no són compartides entre JVM.
- `Condition canviEstat`: el coordinador espera treball, consumidors o recursos.
- `Condition noPlena`: un productor de proves pot esperar espai amb timeout. La GUI
  rebutja el lot complet si no hi cap; mai espera a el fil JavaFX.
- Sota el mutex es valida i admet tot el lot, o s'extreu una missió i una petició i
  es registra l'assignació única. Una missió assignada que espera recursos no torna
  a comptar a la cua. Totes les reserves i canvis de recursos usen el mateix mutex.
- Cada espera usa `while` i comprova aturada, sessió i interrupcions. `await` allibera
  el mutex mentre espera. En aturar, fes `signalAll` de les dues condicions.
- IPC, pauses, `join`, `waitFor` i JavaFX es fan fora del mutex. Serialitza les ordres
  de cada fill per preservar l'ordre entre preparació i cancel·lació; limita qualsevol
  buffer de sortida i resol els errors d'enviament sense duplicar assignacions.
- Prova cua buida/plena, múltiples productors/consumidors, peticions duplicades,
  reposició, admissió atòmica i tancament amb esperes. No es proporciona aquesta solució.

## Punt de partida seqüencial

El paquet proporciona la vista dels coets, un panell buit per a DI i `MotorDemo` seqüencial. No inclou cap exemple
resolt de ProcessBuilder, fils de coet, fork/join ni MotorConcurrent. L'alumnat ha
d'implementar-los. A `MotorDemo`, `afegeixMissions` representa l'entrada productora,
`seleccionaPendent` selecciona i `pas` executa una missió cada vegada, i `estat` construeix la instantània.
Conserva aquesta referència i separa aquests rols en implementar el motor nou.

## Contracte v2 (substitueix l'API anterior)

- `observa(Consumer<Snapshot>)`: registra el receptor i publica immediatament l'estat
  inicial. Publicacions coherents, immutables i serialitzades, fora del lock de recursos.
- `inicia()`: inicia les missions pendents; un segon inici és innocu. No genera un lot nou.
- `afegeixPlataforma()`: amplia la base; publica el recompte i activa el procés consumidor necessari.
- `afegeixMissions(List<Missio>)`: valida tot el lot i l'admet atòmicament o el rebutja.
  Cap espera a el fil JavaFX: per a una cua limitada, rebutja explícitament si no hi ha capacitat.
- `afegeixEquips(int)`: incrementa el total i els lliures atòmicament i desperta esperes.
- `reompleCombustible(int)`: incrementa disponible i reposat atòmicament i desperta esperes.
- `cancella(id)`, `cancellaLot()`, `reinicia()`, `close()` i `nom()`.
- `Missio` ara inclou `llancamentMs`, a més de `preparacioMs`.
- `Snapshot` inclou `sessio`, `plataformes`, `enMarxa`, `aturant`, `equipsTotals` i `reposat`.
- `VistaMissio.plataforma` és 0-based. En PREPARANT indica ocupació; en EN_LLANCAMENT
  o LLANCADA conserva la plataforma d'origen però no l'ocupa. -1 significa no assignada.
- `% fase` es reinicia a zero en passar de preparació a llançament.
- Incrementa `sessio` en reiniciar. `enMarxa=false` només quan no queda treball en curs
  i és segur reiniciar. No publiquis estats d'una sessió antiga després del reinici.
- En tancar: bloqueja altes, cancel·la pendents/preparació i espera els llançaments ja
  acceptats mitjançant join dins de cada fill; després espera els processos fora de el fil JavaFX.


## Activar el motor de l’alumnat

Implementeu `MotorConcurrent` i `PlataformaConsumer` al paquet `cat.iesebre.missio`. Executeu `mvn javafx:run -Djavafx.args="--motor=concurrent"`. La bastida llança explícitament una excepció fins que implementeu el contracte: no delega silenciosament a la demo.

## Classpath del procés fill

La classe principal del fill ara és `cat.iesebre.missio.PlataformaConsumer`. Ha de rebre el classpath que conté les classes compilades del projecte. Verifiqueu el llançament amb Maven i des de l’IDE: no assumiu que l’antic nom sense paquet continua sent vàlid. El fill no necessita JavaFX ni ha de llançar Application.

## Tancament

`close()` inicia la neteja i retorna ràpidament al fil JavaFX. Un coordinador no daemon del motor espera els fills amb timeout i resol errors. Els fils de coet es recullen amb join dins de cada JVM filla. El procés principal només acaba quan la neteja ha finalitzat.
