package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static cat.iesebre.missio.UtilSnapshots.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * T5 (Fase 6): altas de plataformas y misiones ANTES y DURANTE la ejecución. Cada alta correcta de
 * plataforma crea exactamente un proceso nuevo, los lotes son atómicos, la cola llena rechaza y
 * ninguna orden bloquea (la GUI sigue respondiendo).
 */
@Timeout(90)
class MotorConcurrentAltasTest {

  /** Una orden de la GUI tiene que volver enseguida: no espera procesos, IPC ni recursos. */
  private static final long MAX_ORDEN_MS = 200;

  /** PIDs de los procesos hijo PlataformaConsumer vivos de esta JVM. */
  private static Set<Long> hijosVivos() {
    return ProcessHandle.current()
        .children()
        .filter(ProcessHandle::isAlive)
        .filter(h -> h.info().commandLine().orElse("").contains("PlataformaConsumer"))
        .map(ProcessHandle::pid)
        .collect(Collectors.toSet());
  }

  /** Ejecuta la orden y comprueba que no bloquea. */
  private static void rapida(String que, Runnable orden) {
    long t0 = System.nanoTime();
    orden.run();
    long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
    assertTrue(ms < MAX_ORDEN_MS, que + " ha tardado " + ms + " ms");
  }

  @Test
  void altasAntesYDuranteLaEjecucion() throws Exception {
    UtilSnapshots util = new UtilSnapshots();
    try (MotorConcurrent motor = new MotorConcurrent()) {
      motor.reinicia();
      motor.observa(util);

      // --- ANTES de iniciar: la plataforma se anota, pero aún no hay proceso. ---
      rapida("afegeixPlataforma antes", motor::afegeixPlataforma);
      assertTrue(motor.pidsListas().isEmpty(), "sin procesos antes de inicia");

      // X-1 se queda parada en su preparación: así la ejecución sigue en marcha.
      motor.reten("X-1", Protocolo.FASE_PREP);
      motor.afegeixMissions(lote("X", 4, 5, 200, 200));
      motor.inicia();
      assertTrue(motor.esperaPlataformasListas(3, 15_000), "P1, P2 y P3");
      List<Long> tres = motor.pidsListas();
      assertEquals(3, new HashSet<>(tres).size(), "3 procesos con PID distinto");
      assertNotNull(motor.esperaEvento("RETENIDO X-1 PREP", 15_000));

      // --- DURANTE la ejecución: ninguna orden bloquea. ---
      Set<Long> antes = hijosVivos();
      rapida("afegeixPlataforma durante", motor::afegeixPlataforma);
      rapida("afegeixMissions durante", () -> motor.afegeixMissions(lote("Y", 3, 5, 100, 100)));
      rapida("afegeixEquips durante", () -> motor.afegeixEquips(2));
      rapida("reompleCombustible durante", () -> motor.reompleCombustible(50));

      // Exactamente UN proceso nuevo y las plataformas antiguas no cambian.
      assertTrue(motor.esperaPlataformasListas(4, 15_000), "P4 lista");
      List<Long> cuatro = motor.pidsListas();
      assertEquals(tres, cuatro.subList(0, 3), "los procesos antiguos siguen siendo los mismos");
      Set<Long> nuevos = new HashSet<>(hijosVivos());
      nuevos.removeAll(antes);
      assertEquals(Set.of(cuatro.get(3)), nuevos, "un solo proceso nuevo: el de P4");

      // Lote con un ID repetido: se rechaza ENTERO y rápido.
      int cola = motor.estado().cua();
      List<Missio> malo = new ArrayList<>(lote("Z", 3, 5, 100, 100));
      malo.add(new Missio("X-2", 5, 1, 100, 100));
      rapida("lote duplicado", () ->
          assertThrows(IllegalArgumentException.class, () -> motor.afegeixMissions(malo)));
      // Lote que no cabe en la cola: también todo o nada, sin esperar hueco.
      List<Missio> enorme = lote("W", MotorConcurrent.CAPACIDAD_COLA + 1, 1, 100, 100);
      rapida("cola llena", () ->
          assertThrows(IllegalStateException.class, () -> motor.afegeixMissions(enorme)));
      Snapshot s = motor.estado();
      assertEquals(cola, s.cua(), "la cola no cambia");
      assertTrue(s.missions().stream().noneMatch(v -> v.id().startsWith("Z-")), "ninguna Z");
      assertTrue(s.missions().stream().noneMatch(v -> v.id().startsWith("W-")), "ninguna W");
      assertEquals(5, s.equipsTotals(), "3 + 2 equipos");
      assertEquals(50, s.reposat());
      compruebaI1(s);

      // Se libera X-1: terminan las X y las Y (añadidas durante la ejecución).
      motor.libera("X-1", Protocolo.FASE_PREP);
      s = util.espera("7 lanzadas y reposo",
          x -> cuenta(x, Estat.LLANCADA) == 7 && !x.enMarxa(), 40);
      assertEquals(35, s.consumit(), "7 × 5");
      assertEquals(0, s.reservat());
      compruebaI1(s);
    }
  }

  @Test
  void laPlataformaTreceSeRechaza() {
    // Sin procesos: solo se comprueba el límite del contador (2 iniciales + 10 = 12).
    try (MotorConcurrent motor = new MotorConcurrent(false)) {
      for (int i = 0; i < 10; i++) motor.afegeixPlataforma();
      assertEquals(12, motor.estado().plataformes());
      assertThrows(IllegalArgumentException.class, motor::afegeixPlataforma);
      assertEquals(12, motor.estado().plataformes(), "el rechazo no añade nada");
    }
  }
}
