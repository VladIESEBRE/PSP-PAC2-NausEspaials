# Protocolo IPC entre el centro (padre) y las plataformas (hijos)

## Canal

- Cada plataforma es un proceso hijo `cat.iesebre.missio.PlataformaConsumer` lanzado con `ProcessBuilder`.
- Argumentos del hijo: `<plataforma> <sesion>` (plataforma 0-based: P1 = 0).
- **Padre → hijo:** el `stdin` del hijo (órdenes).
- **Hijo → padre:** el `stdout` del hijo (respuestas). Solo mensajes del protocolo.
- **`stderr`:** solo diagnósticos y logs. El padre lo drena en un hilo aparte para que no se llene el buffer.
- Texto **UTF-8**, **un mensaje = una línea completa** terminada en `\n`, con `flush()` después de cada mensaje.
  En el hijo, varios hilos de cohete escriben en el mismo `stdout`: la escritura de una línea se hace en un método `synchronized`.

## Formato de línea

```
TIPO;sesion;plataforma;mision[;extra1;extra2...]
```

| Campo | Contenido |
|---|---|
| `TIPO` | Nombre del mensaje (tabla siguiente) |
| `sesion` | Número de sesión (`long`) |
| `plataforma` | Índice 0-based de la plataforma |
| `mision` | ID de la misión, o `-` si el mensaje no es de ninguna misión |
| `extra...` | Campos propios de cada tipo, número fijo por tipo |

Los IDs de misión solo pueden contener `A-Z a-z 0-9 _ . -` (sin `;` ni espacios). Los textos libres (causa de `ERROR`) se limpian sustituyendo `;` y saltos de línea.

## Órdenes (padre → hijo)

| Mensaje | Extras | Significado |
|---|---|---|
| `PREPARA;s;p;M-01;prepMs;llancMs` | `preparacioMs`, `llancamentMs` | Prepara esta misión. Los tiempos ya están sorteados en el padre. Los recursos ya están reservados. |
| `ENCEN;s;p;M-01;token` | `token` único | Autorización de encendido. **Punto de no retorno**: el padre ya ha registrado el consumo. |
| `CANCELLA;s;p;M-01` | — | Cancela la misión (en preparación o con el hilo esperando `ENCEN`). |
| `DRENA;s;p;-;ronda` | número de ronda | Fin de ronda: no habrá más trabajo de esta ronda. El hijo hace `join()` de sus hilos. |
| `ATURA_LOT;s;p;-` | — | Parada del lote: cancela lo no encendido y hace `join()` de los cohetes en vuelo. |
| `TANCA;s;p;-` | — | Cierre: como `ATURA_LOT` y, tras `JOIN_COMPLET`, el proceso termina. |

## Respuestas (hijo → padre)

| Mensaje | Extras | Significado |
|---|---|---|
| `DISPONIBLE;s;p;-;pid` | PID del hijo | El hijo ha arrancado y está listo. El padre lo espera con timeout. |
| `DEMANA_MISSIO;s;p;-;peticio` | ID de petición | Estoy libre, dame una misión. Máximo **una** petición pendiente por plataforma. |
| `PROGRES_PREPARACIO;s;p;M-01;pct` | 0–100 | Progreso de la preparación. |
| `PREPARADA;s;p;M-01` | — | Preparación terminada. |
| `FIL_A_PUNT;s;p;M-01;nombreHilo;pid` | nombre del hilo, PID | El hilo `Cohete-M-01` ha hecho `start()` y espera en su puerta (`CountDownLatch`). |
| `PROGRES_COET;s;p;M-01;pct` | 0–100 | Progreso del vuelo. |
| `FINAL;s;p;M-01;nombreHilo` | nombre del hilo | El cohete ha terminado el vuelo. |
| `CANCEL_LADA;s;p;M-01` | — | Confirmación de que la misión se ha cancelado y su hilo (si existía) ha terminado. |
| `JOIN_COMPLET;s;p;-;fils` | nº de hilos recogidos | Todos los hilos de cohete de la ronda han terminado (`join()` hecho). |
| `ERROR;s;p;M-01;causa` | texto | Error. Misión `-` si es un error general del hijo. |

## Secuencia normal de una misión

```
 PADRE (MotorConcurrent)                         HIJO P1 (PlataformaConsumer)
                                     ◄── DISPONIBLE;1;0;-;4321
                                     ◄── DEMANA_MISSIO;1;0;-;1
 cola: saca M-01, reserva fuel+equipos
 PREPARA;1;0;M-01;2300;1800 ──►
                                     ◄── PROGRES_PREPARACIO;1;0;M-01;50
                                     ◄── PREPARADA;1;0;M-01
                                         new Thread("Cohete-M-01").start()  ← FORK
                                     ◄── FIL_A_PUNT;1;0;M-01;Cohete-M-01;4321
 ¿hay permiso global de cohete?
 sí → consumit += reservat; estado EN_LLANCAMENT
 ENCEN;1;0;M-01;7 ──►
                                         latch.countDown() → el cohete vuela
                                     ◄── DEMANA_MISSIO;1;0;-;2     ← P1 ya puede preparar otra
                                     ◄── PROGRES_COET;1;0;M-01;40
                                     ◄── FINAL;1;0;M-01;Cohete-M-01
 libera el permiso global
 ... (fin de ronda)
 DRENA;1;0;-;1 ──►
                                         join() de todos los hilos          ← JOIN
                                     ◄── JOIN_COMPLET;1;0;-;3
```

## Estados de la misión en el padre (transiciones válidas)

| Estado actual | Evento | Nuevo estado | Recursos |
|---|---|---|---|
| `PENDENT` | se asigna a una petición y hay recursos | `PREPARANT` (envía `PREPARA`) | reserva fuel + equipos |
| `PENDENT` | se asigna pero faltan recursos | `ESPERANT_RECURSOS` | nada (sin reservas parciales) |
| `ESPERANT_RECURSOS` | reposición / más equipos | `PREPARANT` (envía `PREPARA`) | reserva fuel + equipos |
| `PREPARANT` | `PROGRES_PREPARACIO`, `PREPARADA`, `FIL_A_PUNT` | `PREPARANT` | — |
| `PREPARANT` + hilo a punto | el padre autoriza (envía `ENCEN`) | `EN_LLANCAMENT` | reservado → consumido; equipos y plataforma libres |
| `EN_LLANCAMENT` | `PROGRES_COET` | `EN_LLANCAMENT` | — |
| `EN_LLANCAMENT` | `FINAL` | `LLANCADA` | libera el permiso global |
| `PENDENT` / `ESPERANT_RECURSOS` | `cancella(id)` | `CANCEL_LADA` | nada que devolver |
| `PREPARANT` | `cancella(id)` → `CANCELLA` → `CANCEL_LADA` del hijo | `CANCEL_LADA` | devuelve la reserva **al recibir la confirmación** |
| `PREPARANT` | `ERROR` o muerte del hijo | `FALLIDA` | devuelve la reserva |
| `EN_LLANCAMENT` | `ERROR` o muerte del hijo | `FALLIDA` | **conserva** el consumo |

`LLANCADA`, `CANCEL_LADA` y `FALLIDA` son terminales: cualquier mensaje posterior sobre esa misión se registra y se descarta.

## Validaciones en el padre (antes de aplicar una respuesta)

1. La línea se puede parsear (tipo conocido, número de campos correcto, números válidos). Si no → log y descartar.
2. `plataforma` coincide con el proceso que la ha enviado (cada proceso tiene su propio lector) y el tipo es una
   respuesta, no una orden. Se comprueba en el lector y otra vez en `recibe()`.
3. `sesion` es la actual. Mensajes de una sesión anterior → obsoletos, se descartan.
   Única excepción: un `DEMANA_MISSIO` de la sesión **anterior** se acepta si la plataforma está lista, libre
   (sin misión) y sin otra petición pendiente. Pasa cuando el hijo pide trabajo justo antes de un `reinicia()`:
   si se descartara, el hijo se quedaría esperando respuesta para siempre (solo hay una petición por consumidor).
   No libera recursos ni crea cohetes; el hijo adopta la sesión nueva con el `PREPARA` que reciba.
4. La misión está asignada a esa plataforma y la transición es válida (tabla anterior). Si no → duplicado/obsoleto, se descarta **sin** tocar recursos.
5. `DEMANA_MISSIO` con un ID de petición ya visto, o si esa plataforma ya tiene una petición pendiente → duplicado, se descarta.

## Validaciones en el hijo

- `ENCEN` con un token ya usado, o de una misión que no tiene el hilo esperando → se ignora (no crea un segundo cohete).
- `CANCELLA` de una misión que ya no está en preparación ni esperando → se ignora.
- El hijo adopta como sesión actual la de la última orden recibida.

## Mensajes solo de pruebas: puntos de control

Sirven para las pruebas T3 y T4: el **padre** coordina por IPC un punto de control **dentro del hijo**
(un `CountDownLatch` del padre no se comparte con otro proceso). No se usan en la ejecución normal.

| Mensaje | Sentido | Extra | Significado |
|---|---|---|---|
| `RETEN;s;p;M-01;fase` | padre → hijo | `PREP` o `VUELO` | Cuando esa misión llegue al 50% de esa fase, su hilo se parará. Se envía justo antes de `PREPARA` (PREP) o de `ENCEN` (VUELO). |
| `RETENIDO;s;p;M-01;fase` | hijo → padre | fase | El hilo (preparador o cohete) está parado en el punto de control. |
| `LIBERA;s;p;M-01;fase` | padre → hijo | fase | Abre el punto de control: el hilo continúa. |

`ATURA_LOT` y `TANCA` liberan todos los puntos de control: un hilo retenido nunca bloquea el cierre.

## Rondas, parada, reinicio y cierre

- **Fin natural de ronda:** cuando ninguna misión está `PENDENT`, `ESPERANT_RECURSOS` ni `PREPARANT`, el padre
  cierra la ronda y envía `DRENA;s;p;-;ronda` a cada hijo. Cada hijo hace `join` de sus hilos de cohete y responde
  `JOIN_COMPLET;s;p;-;n`. Con todos los `JOIN_COMPLET`, la ronda termina: si hubo altas durante el drenaje empieza
  la siguiente; si no, reposo.
- **Parada (`cancellaLot`):** `aturant = true`, se rechazan altas y autorizaciones, se cancela lo no encendido y se
  envía `ATURA_LOT`. El hijo cancela su preparación y el cohete de la puerta (`CANCEL_LADA`) y hace `join` de los
  cohetes ya autorizados antes de `JOIN_COMPLET`.
- **Reinicio (`reinicia`, solo en reposo):** el padre sube la sesión y reutiliza los hijos sanos. Un hijo descarta
  las órdenes de una sesión **anterior** a la suya y, con la primera orden de una sesión **nueva**, pasa a esa sesión.
  El padre descarta las respuestas de sesiones anteriores. Las plataformas con el proceso muerto se sustituyen.
- **Cierre (`close`):** retorna enseguida. El hilo no daemon `Cierre-centro` envía `TANCA`, espera cada proceso
  (`waitFor` con timeout) y, si no termina, `destroy` y `destroyForcibly`. Con `TANCA` el hijo cancela lo no
  encendido, hace `join` de los cohetes autorizados, responde `JOIN_COMPLET` y termina.

## Modo silencioso (banco de medidas y estrés)

Con `-Dmissio.silencio=true` el padre no escribe su registro de diagnóstico y lanza los hijos con la misma
propiedad (`java -Dmissio.silencio=true -cp ... PlataformaConsumer p s`). No cambia el protocolo: solo evita miles
de líneas en `stderr` durante T8 y las mediciones. Los errores graves se siguen escribiendo.
