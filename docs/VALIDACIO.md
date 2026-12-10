# Validació de la base JavaFX

Comprovat amb OpenJDK 17.0.20, JavaFX 17.0.18 i Maven 3.9.9 en Linux.

## Resultats

- Compilació de totes les classes de producció i prova.
- 6 proves JUnit del motor seqüencial: una sola missió activa, fases, balanç de combustible, espera i reposició, cancel·lació abans de l’encesa, aturada respectant un vol iniciat, altes atòmiques, reinici, generació reproduïble i tancament idempotent.
- 1 prova JavaFX carrega el panell buit i la vista dels coets amb CSS. Comprova que el panell no té controls, que rep snapshots sense errors i que els controls de naus permeten iniciar i cancel·lar una missió amb actualització dels recursos.
- La captura `captures/naus.png` prové de l’execució de la prova. No s’inclou cap captura ni resolució del centre de control.

Total: **7 proves, 0 errors i 0 fallades**.

## Com reproduir

```sh
mvn test
# Proves gràfiques en un escriptori:
mvn -Pgui-tests test
# Alternativa sense pantalla (Monocle només com a dependència de prova):
mvn -Pheadless-tests test
```

La validació gràfica efectuada usa Monocle Headless i renderització per programari. No equival a una prova manual amb teclat/ratolí ni a una verificació de tots els sistemes operatius. Comproveu el projecte als equips de l’aula. La captura mostra una missió inicial en preparació. Els formularis i les proves del centre de control queden pendents per a DI.

Les proves no resolen ni validen `MotorConcurrent`: aquesta classe i `PlataformaConsumer` són bastides de l’alumnat. Afegiu proves de concurrència, IPC, fallades dels fills, cues i tancament quan les implementeu.
