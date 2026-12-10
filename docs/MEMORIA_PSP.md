# Missió concurrent · Memoria técnica de PSP

Parte de PSP (0490, PAC2). Motor `MotorConcurrent` (padre), procesos `PlataformaConsumer` (hijos), hilos de
cohete, referencia secuencial, pruebas T1–T8 y medidas. El panel de DI (`control.fxml`) es de la otra asignatura:
las altas se acreditan con pruebas del contrato (T5).

## 1. Cómo ejecutar

Probado con **JDK 21.0.13.1** y **Maven 3.8.7** en Linux (el `pom.xml` compila para Java 17).

| Qué | Orden (desde la carpeta de `pom.xml`) |
|---|---|
| Pruebas (T1–T8 y las de la base) | `mvn test` (≈ 1,5 min, 58 pruebas) |
| Experimento inseguro de la carrera (T2) | `mvn test -Pcarrera-insegura` |
| Demo secuencial (GUI) | `mvn javafx:run` o `mvn javafx:run -Djavafx.args="--motor=demo"` |
| Motor concurrente (GUI) | `mvn javafx:run -Djavafx.args="--motor=concurrent"` |
| Referencia secuencial de consola | `mvn -q compile` y `java -cp target/classes cat.iesebre.missio.ReferenciaSecuencial [misiones] [escala]` |
| Banco de medidas | `java -Dmissio.silencio=true -cp target/classes cat.iesebre.missio.BancoMedidas [misiones] [escala]` |

- **Selección del motor:** `FabricaMotor` lee `--motor=demo|concurrent` (no se ha modificado).
- **Classpath de los hijos:** `ConexionPlataforma.classpathDelHijo()` usa la carpeta o JAR de donde se cargó
  `PlataformaConsumer` (`target/classes` con Maven, la salida del IDE con el IDE). El hijo se lanza con
  `ProcessBuilder` y una lista de argumentos: `<java.home>/bin/java -Dmissio.silencio=… -cp <classpath>
  cat.iesebre.missio.PlataformaConsumer <plataforma> <sesion>`. Sin shell y sin depender del directorio actual.
- **Protocolo:** `docs/PROTOCOL.md`.
- **Configuración** (constantes de `MotorConcurrent`): 12 plataformas máx., cola de 200, 2.000 misiones por
  sesión, `LIMITE_COHETES = 2`, 10 s de timeout para `DISPONIBLE` y para el cierre de cada hijo.
  `-Dmissio.silencio=true` quita el registro de diagnóstico (banco y T8).

## 2. Arquitectura

```
JVM padre (MotorConcurrent)                         JVM hijo × N (PlataformaConsumer)
 ├─ hilo JavaFX → órdenes del contrato (nunca esperan)   ├─ main: lee órdenes de stdin
 ├─ Coordinador-centro: asigna, reserva, autoriza         ├─ Preparador-<id>: preparación (PROGRES/PREPARADA)
 ├─ Publicador-snapshots: snapshots fuera del mutex       ├─ Cohete-<id>: un Thread por cohete (Runnable Cohete)
 ├─ Arranque-Pn: lanza el hijo y espera DISPONIBLE        └─ Coordinador-join: join de los cohetes de la ronda
 ├─ Escritor-Pn / Lector-Pn / Stderr-Pn: tuberías
 ├─ Cierre-centro (no daemon): TANCA, waitFor, destroy
 └─ Destruye-Pn: confirma la muerte de un hijo
```

- **Un solo mutex** (`ReentrantLock`) protege todo el estado del padre: cola FIFO acotada, peticiones
  `DEMANA_MISSIO`, asignaciones, recursos (`Recursos` no tiene lock propio), permisos de encendido, rondas.
  Condiciones: `cambioEstado` (canviEstat) y `noLlena` (noPlena), siempre con `while` + `await`.
- **Productor:** el centro (misiones iniciales, `afegeixMissions`, generador de pruebas). **Consumidores:** las
  plataformas, que piden trabajo por IPC. Una `BlockingQueue` no se comparte entre JVM.
- **Fork/join:** cada hijo arranca un hilo por cohete (fork) que espera en una puerta (`CountDownLatch`) hasta
  `ENCEN`. Al acabar la ronda (`DRENA`), el hijo hace `join` de todos y responde `JOIN_COMPLET n`.
- Las escrituras a los hijos son un `offer` en una cola acotada (no bloquean, se pueden hacer con el mutex
  cogido); el hilo `Escritor-Pn` escribe una línea completa y hace `flush`.
- Los snapshots se construyen con el mutex y se entregan **fuera** de él (buzón de capacidad 1).

## 3. PID y nombres de hilo (ejecución real con la GUI)

```
[padre 93907] P1 DISPONIBLE, pid 94531
[padre 93907] P2 DISPONIBLE, pid 94532
[padre 93907] hilo Cohete-M-01 listo en el pid 94531 (P1)
[padre 93907] hilo Cohete-M-02 listo en el pid 94532 (P2)
```

Los cohetes de una plataforma comparten PID; los de plataformas distintas, no. T8 lo comprueba para 30.000
cohetes (`registroHilos`: nombre `Cohete-<id>` distinto y PID igual al de su plataforma).

## 4. Simultaneidad

- **Dos preparaciones a la vez en procesos distintos (T3):** el padre pide un punto de control por IPC
  (`RETEN`/`RETENIDO`/`LIBERA`); las dos misiones se quedan paradas al 50 % a la vez, con PID distintos. El
  `CountDownLatch` vive en el hijo; el padre no comparte objetos con los hijos.
- **Preparación mientras vuela un cohete (T4):** un cohete retenido en vuelo y la misma plataforma prepara la
  siguiente. `JOIN_COMPLET` solo llega cuando terminan todos los hilos.
- **GUI:** `docs/captures/concurrente_02_vuelo_y_preparacion.png` (M-01 y M-02 vuelan mientras M-03 y M-04 se
  preparan).

## 5. Condición de carrera del combustible (Fase 3.1, T2)

- **Insegura** (`CarreraInseguraTest`, aislada con `@Tag("insegura")`): saldo 100, dos hilos piden 80. Una
  `CyclicBarrier` entre la lectura y la escritura hace que los dos lean 100: los dos aceptan, 160 reservados,
  disponible 20 (actualización perdida) e I1 rota. Sin `sleep`.
- **Corregida** (`CarreraProtegidaTest`): los dos hilos salen de la barrera **antes** del lock. Comprobar y
  reservar están en la misma sección crítica, con `while` + `await`. Solo uno reserva (20/80); al reponer 60 el
  otro se despierta, vuelve a comprobar y reserva (0/160).
- **En el motor:** todas las órdenes pasan por el mismo mutex y el único que reserva es el coordinador.
  `MotorConcurrentAsignacionTest.sinRecursosEsperaYLaReposicionDesbloquea` repite el 100/80/80 con procesos.
  El `synchronized` de cada hijo solo protege el estado del hijo, nunca el depósito global.

## 6. Invariantes

| | Dónde se comprueba |
|---|---|
| I1 balance y equipos | `compruebaI1` en casi todas las pruebas; T8 en **cada** snapshot |
| I2 una preparación por plataforma, un proceso por plataforma | T8 (cada snapshot), `PlataformasTest`, T5 |
| I3 un único resultado terminal | T7 (inyección), T6, T8 (un `ENCEN` y un `FINAL` por misión; un terminal no cambia) |
| I4 consumo = encendidas | T1, T6, T7 (caída en vuelo conserva el consumo), T8 |
| I5 reposo sin reservas; sin hijos ni hilos tras `close` | `ParadaTest` (procesos e hilos del padre), T8 |
| I6 cola, límite de cohetes, hilo por cohete, join por ronda | `EncendidoTest`, `RondasTest`, T8 |

## 7. Pruebas T1–T8

| Prueba | Clase(s) |
|---|---|
| T1 secuencial vs mixta | `ComparacionSecuencialTest` |
| T2 carrera 100/80/80 | `CarreraInseguraTest` (aislada), `CarreraProtegidaTest` |
| T3 dos preparaciones, PID distintos | `MotorConcurrentAsignacionTest.dosPreparacionesSimultaneasConPidsDistintos` |
| T4 punto de control en vuelo, fork/join | `MotorConcurrentForkJoinTest` |
| T5 altas antes y durante | `MotorConcurrentAltasTest`, `MotorConcurrentEstadoTest` (lotes, cola llena) |
| T6 cancelaciones y carrera cancelación/autorización | `MotorConcurrentCancelacionTest`, `MotorConcurrentCarreraCancelacionTest`, `ConexionPlataformaTest.encenDuplicadoNoCreaOtroCohete` |
| T7 caídas, duplicados, parada, reinicio, cierre | `MotorConcurrentCaidaTest`, `MotorConcurrentInyeccionTest`, `MotorConcurrentParadaTest` |
| T8 estrés 1.000 × 10 × 1/2/4 | `EstresTest` |

Todas las esperas tienen timeout (`@Timeout`, `await` con tiempo) y los procesos se cierran en `@AfterEach` o
con `try-with-resources`. Los puntos de control usan mensajes IPC, no tiempos.

Nota de T6: en la carrera forzada siempre gana la cancelación, porque autorizar necesita una ida y vuelta por
IPC (`LIBERA` → el cohete aterriza → `FINAL` → permiso libre) y cancelar se decide al momento con el mutex. Lo
que se comprueba es que el resultado sea único (devolución **o** consumo). El caso contrario (cancelar después
de `ENCEN`, rechazado) está en `cancelarUnCoheteEnVueloSeRechaza`.

## 8. Errores encontrados y corregidos

1. **`DRENA` después de `TANCA`:** tras `close()`, un `CANCEL_LADA` revisaba la ronda y mandaba `DRENA` a un
   hijo con la entrada cerrada; el padre lo daba por muerto y lo destruía con un cohete en vuelo. Arreglo:
   `revisaRonda` no hace nada después del cierre.
2. **Bloqueo tras `reinicia()`:** si el hijo enviaba `DEMANA_MISSIO` justo antes del cambio de sesión, el padre
   lo descartaba como obsoleto y el hijo esperaba para siempre. Lo encontró el banco de medidas. Arreglo:
   esa petición se acepta solo si la plataforma está lista, libre y sin otra petición.
3. **Duraciones menores de 10 ms:** el hijo y el cohete dormían `ms / 10` (división entera = 0), así que no
   esperaban. Daba aceleraciones imposibles en el banco. Arreglo: `TimeUnit.NANOSECONDS.sleep(ms * 100_000)`.
4. **Pruebas inestables:** esperas que perdían un snapshot ya consumido (ahora se revisa el último) y una
   comprobación vacía del `ENCEN` duplicado (ahora cuenta los `FINAL` hasta `JOIN_COMPLET`).

## 9. Medidas

Mismo lote de 1.000 misiones (semilla 4902026), mismos recursos (combustible suficiente, 8 equipos), mismo
registro (ninguno) y límite de cohetes fijo en 2. 2 calentamientos y 5 medidas con `System.nanoTime`; mediana.
Se mide desde la admisión hasta el final de todos los cohetes, con las plataformas ya arrancadas. Salida
completa en `docs/medidas-banco.txt`. Máquina: 16 CPU, JDK 21.

**Duraciones cortas** (escala 0,002: preparación 2–6 ms, vuelo 4 ms)

| Versión | Arranque plataformas | Mediana | Misiones/s | Aceleración |
|---|---|---|---|---|
| Secuencial | - | 8,64 s | 116 | 1,00× |
| Mixta · 1 plataforma | 51 ms | 5,22 s | 192 | 1,66× |
| Mixta · 2 plataformas | 39 ms | 2,65 s | 378 | 3,26× |
| Mixta · 4 plataformas | 56 ms | 2,36 s | 425 | 3,67× |

**Sin retardo** (1 ms por fase)

| Versión | Arranque plataformas | Mediana | Misiones/s | Aceleración |
|---|---|---|---|---|
| Secuencial | - | 2,21 s | 453 | 1,00× |
| Mixta · 1 plataforma | 46 ms | 1,72 s | 581 | 1,28× |
| Mixta · 2 plataformas | 44 ms | 0,89 s | 1129 | 2,49× |
| Mixta · 4 plataformas | 48 ms | 0,82 s | 1221 | 2,69× |

**Interpretación**

- **1 plataforma ya gana** porque el vuelo de un cohete se solapa con la preparación de la siguiente misión
  (fork). Las preparaciones siguen siendo de una en una (≈ 4,2 s de las 5,2 s).
- **2 plataformas** reparten la preparación entre dos procesos: casi el doble.
- **De 2 a 4 casi no mejora: límite de lanzamientos.** Con 2 cohetes en vuelo como máximo, los 1.000 vuelos de
  ≈ 3,6 ms necesitan al menos 1,8 s, más el IPC. Más plataformas solo preparan antes y esperan el permiso.
- **Límite de equipos:** con los 3 equipos de la base y misiones de 1–2 equipos, solo caben 1–3 preparaciones a
  la vez; con 4 plataformas sobrarían plataformas. Por eso el banco usa 8 equipos.
- **Coste de IPC:** cada misión son unas 25 líneas por las tuberías (`PREPARA`, 10 `PROGRES_PREPARACIO`,
  `PREPARADA`, `FIL_A_PUNT`, `ENCEN`, 11 `PROGRES_COET`, `FINAL`…), cada una analizada y aplicada con el mutex, y
  cada cambio genera un snapshot de las 1.000 misiones. En la variante sin retardo esto domina: 1 plataforma
  casi no gana (1,28×).
- **Creación de hilos:** un `Thread` por cohete (1.000 por ejecución) cuesta poco comparado con el IPC.
- **Arranque de las plataformas:** 40–60 ms (nuevas JVM en paralelo), aparte de las medidas.

## 10. Capturas

`docs/captures/`: `naus.png` (base, demo) y `concurrente_01…07` (motor concurrente: inicio, vuelo y
preparación a la vez, cancelación de una pendiente, diálogo y resultado de *Atura lot*, final de ronda).
El panel de DI está vacío (otra asignatura); las altas se prueban en T5.

## 11. Pendiente del alumno

- Revisión de un compañero.
- Reflexión individual.
- Declaración de autoría y uso de IA.
