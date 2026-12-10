package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static cat.iesebre.missio.UtilSnapshots.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Fase 5: parada del lote, reinicio con hijos vivos y cierre sin procesos huérfanos. */
@Timeout(60)
class MotorConcurrentParadaTest {

  private final MotorConcurrent motor = new MotorConcurrent();
  private final UtilSnapshots util = new UtilSnapshots();

  @BeforeEach
  void prepara() {
    motor.reinicia(); // sesión vacía: solo nuestras misiones
    motor.observa(util);
  }

  @AfterEach
  void cierra() throws Exception {
    motor.close();
    motor.esperaCierre(20_000);
  }

  private static boolean vivo(long pid) {
    return ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false);
  }

  @Test
  void pararElLoteDejaTerminarLosCohetesEnVuelo() throws Exception {
    motor.afegeixMissions(lote("X", 6, 10, 100, 2_000));
    motor.inicia();
    util.espera("2 en vuelo", x -> cuenta(x, Estat.EN_LLANCAMENT) == 2, 20);

    motor.cancellaLot();

    // Durante la parada: aturant = true y las altas se rechazan.
    Snapshot s = motor.estado();
    assertTrue(s.aturant(), "aturant mientras drena");
    assertThrows(
        IllegalStateException.class,
        () -> motor.afegeixMissions(List.of(new Missio("Z", 1, 1, 100, 100))));

    // Los 2 autorizados terminan (LLANCADA); el resto, cancelado. Después, reposo.
    s = util.espera("reposo tras la parada", x -> !x.enMarxa(), 20);
    assertFalse(s.aturant());
    assertEquals(2, cuenta(s, Estat.LLANCADA), "los cohetes autorizados acaban su vuelo");
    assertEquals(4, cuenta(s, Estat.CANCEL_LADA));
    assertEquals(20, s.consumit(), "solo consumen los 2 encendidos");
    assertEquals(0, s.reservat(), "las reservas de las preparaciones se han devuelto");
    assertEquals(s.equipsTotals(), s.equipsLliures());
    compruebaI1(s);
    assertTrue(motor.eventos().contains("ATURA_LOT R1"));
  }

  @Test
  void reiniciaReutilizaLosHijosSanosYSustituyeLosMuertos() throws Exception {
    motor.afegeixMissions(lote("A", 2, 10, 100, 100));
    motor.inicia();
    util.espera("sesión 1 en reposo", x -> !x.enMarxa() && cuenta(x, Estat.LLANCADA) == 2, 20);
    long pidP1 = motor.pidPlataforma(0);
    long pidP2 = motor.pidPlataforma(1);

    // Muere P2 en reposo.
    ProcessHandle.of(pidP2).orElseThrow().destroyForcibly();
    ProcessHandle.of(pidP2).ifPresent(h -> h.onExit().join());
    assertNotNull(motor.esperaEvento("CAIDA P2", 10_000), "el padre resuelve la muerte de P2");

    motor.reinicia();
    assertTrue(motor.esperaPlataformasListas(2, 10_000), "P2 sustituida");
    assertEquals(pidP1, motor.pidPlataforma(0), "P1 se reutiliza (mismo proceso)");
    assertNotEquals(pidP2, motor.pidPlataforma(1), "P2 es un proceso nuevo");

    // Sesión 2 con los mismos IDs: los hijos trabajan ya en la sesión nueva.
    motor.afegeixMissions(lote("A", 4, 10, 100, 100));
    motor.inicia();
    Snapshot s =
        util.espera(
            "sesión nueva completa", x -> x.sessio() == 3 && cuenta(x, Estat.LLANCADA) == 4, 20);
    assertEquals(40, s.consumit());
    compruebaI1(s);
  }

  @Test
  void closeConUnCoheteEnVueloNoDejaHuerfanos() throws Exception {
    motor.afegeixMissions(
        List.of(new Missio("A", 10, 1, 100, 2_000), new Missio("B", 10, 1, 5_000, 100)));
    motor.inicia();
    util.espera(
        "A en vuelo y B preparando",
        x -> vista(x, "A").estat() == Estat.EN_LLANCAMENT && vista(x, "B").estat() == Estat.PREPARANT);
    List<Long> pids = motor.pidsListas();

    long t0 = System.nanoTime();
    motor.close();
    assertTrue(System.nanoTime() - t0 < TimeUnit.MILLISECONDS.toNanos(500), "close no bloquea");

    assertTrue(motor.esperaCierre(20_000), "la limpieza del cierre termina");
    for (long pid : pids) assertFalse(vivo(pid), "pid " + pid + " sigue vivo");

    // Último snapshot: A (autorizada) terminó su vuelo; B se canceló y devolvió su reserva.
    Snapshot s = util.espera("snapshot final", x -> "Motor cerrado".equals(x.resum()), 5);
    assertEquals(Estat.LLANCADA, vista(s, "A").estat(), "el hijo hace join del cohete autorizado");
    assertEquals(Estat.CANCEL_LADA, vista(s, "B").estat());
    assertEquals(10, s.consumit(), "el consumo de A se conserva");
    assertEquals(0, s.reservat());
    assertFalse(s.enMarxa());
    compruebaI1(s);
    Optional<Long> vivoAlguno = pids.stream().filter(MotorConcurrentParadaTest::vivo).findAny();
    assertTrue(vivoAlguno.isEmpty());

    // I5: tampoco quedan hilos de trabajo propios del padre (con timeout, sin sleep).
    for (Thread t : hilosDelMotor()) t.join(15_000);
    assertEquals(List.of(), hilosDelMotor().stream().map(Thread::getName).toList(), "hilos huérfanos");
  }

  /** Hilos vivos de esta JVM que crea el motor concurrente (por su nombre). */
  private static List<Thread> hilosDelMotor() {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(Thread::isAlive)
        .filter(t -> t.getName().matches(
            "Coordinador-centro|Cierre-centro|Publicador-snapshots"
                + "|(Arranque|Destruye|Escritor|Lector|Stderr)-P\\d+"))
        .toList();
  }
}
