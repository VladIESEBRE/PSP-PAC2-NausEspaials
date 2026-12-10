package cat.iesebre.missio;

import static org.junit.jupiter.api.Assertions.*;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Un proceso hijo por plataforma (Fase 3, puntos 1–3). */
@Timeout(30)
class MotorConcurrentPlataformasTest {

  private final MotorConcurrent motor = new MotorConcurrent();

  @AfterEach
  void cierra() {
    motor.close();
  }

  @Test
  void cadaPlataformaEsUnProcesoConPidPropio() throws Exception {
    motor.inicia();
    assertTrue(motor.esperaPlataformasListas(2, 10_000), "P1 y P2 tienen que enviar DISPONIBLE");

    List<Long> pids = motor.pidsListas();
    assertEquals(2, pids.size());
    assertEquals(2, new HashSet<>(pids).size(), "PID distintos por plataforma");
    assertFalse(pids.contains(ProcessHandle.current().pid()), "no es el proceso padre");

    // Repetir inicia no duplica procesos.
    motor.inicia();
    assertEquals(pids, motor.pidsListas());

    // afegeixPlataforma crea exactamente UN proceso nuevo.
    motor.afegeixPlataforma();
    assertTrue(motor.esperaPlataformasListas(3, 10_000));
    List<Long> ahora = motor.pidsListas();
    assertEquals(3, ahora.size());
    assertEquals(pids, ahora.subList(0, 2), "las antiguas no cambian");
    assertFalse(pids.contains(ahora.get(2)));
  }

  @Test
  void closeNoDejaProcesosHuerfanos() throws Exception {
    motor.inicia();
    assertTrue(motor.esperaPlataformasListas(2, 10_000));
    List<Long> pids = motor.pidsListas();

    motor.close();

    for (long pid : pids) {
      Optional<ProcessHandle> h = ProcessHandle.of(pid);
      if (h.isPresent()) h.get().onExit().get(10, TimeUnit.SECONDS);
      assertFalse(ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false), "pid " + pid);
    }
  }
}
