package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static cat.iesebre.missio.UtilSnapshots.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Coordinador: asignación, reserva conjunta y PREPARA a hijos reales (Fase 3 y 3.1). */
@Timeout(30)
class MotorConcurrentAsignacionTest {

  private final MotorConcurrent motor = new MotorConcurrent();
  private final UtilSnapshots util = new UtilSnapshots();

  @BeforeEach
  void prepara() {
    motor.reinicia(); // sesión vacía: solo nuestras misiones
    motor.observa(util);
  }

  @AfterEach
  void cierra() {
    motor.close();
  }

  /**
   * T3: dos preparaciones simultáneas en procesos con PID distintos. El punto de control lo
   * coordina el PADRE por IPC (RETEN/RETENIDO/LIBERA): las dos misiones se quedan paradas a
   * mitad de la preparación AL MISMO TIEMPO, cada una en su proceso.
   */
  @Test
  void dosPreparacionesSimultaneasConPidsDistintos() throws Exception {
    motor.reten("A", Protocolo.FASE_PREP);
    motor.reten("B", Protocolo.FASE_PREP);
    motor.afegeixMissions(
        List.of(new Missio("A", 10, 1, 200, 100), new Missio("B", 10, 1, 200, 100)));
    motor.inicia();

    String a = motor.esperaEvento("RETENIDO A PREP", 15_000);
    String b = motor.esperaEvento("RETENIDO B PREP", 15_000);
    assertNotNull(a, "A no ha llegado al punto de control");
    assertNotNull(b, "B no ha llegado al punto de control");

    // Las dos están paradas a la vez → se están preparando simultáneamente.
    Snapshot s = motor.estado();
    assertEquals(Estat.PREPARANT, vista(s, "A").estat());
    assertEquals(Estat.PREPARANT, vista(s, "B").estat());
    int pa = vista(s, "A").plataforma();
    int pb = vista(s, "B").plataforma();
    assertNotEquals(pa, pb, "cada misión en una plataforma");
    assertNotEquals(motor.pidPlataforma(pa), motor.pidPlataforma(pb), "PID distintos");

    // Reserva conjunta: 2 × 10 de combustible y 2 equipos.
    assertEquals(20, s.reservat());
    assertEquals(s.equipsTotals() - 2, s.equipsLliures());
    compruebaI1(s);

    motor.libera("A", Protocolo.FASE_PREP);
    motor.libera("B", Protocolo.FASE_PREP);
    s = util.espera("A y B lanzadas", x -> cuenta(x, Estat.LLANCADA) == 2, 20);
    compruebaI1(s);
  }

  @Test
  void sinRecursosEsperaYLaReposicionDesbloquea() throws Exception {
    // Saldo 100 y dos peticiones de 80 (Fase 3.1): solo una puede reservar.
    motor.afegeixMissions(
        List.of(new Missio("A", 80, 1, 3_000, 100), new Missio("B", 80, 1, 3_000, 100)));
    motor.inicia();

    Snapshot s =
        util.espera(
            "A preparando y B esperando recursos",
            x ->
                vista(x, "A").estat() == Estat.PREPARANT
                    && vista(x, "B").estat() == Estat.ESPERANT_RECURSOS);
    assertNotEquals(-1, vista(s, "B").plataforma(), "B está asignada (fuera de la cola)");
    assertEquals(1, s.cua(), "el snapshot cuenta PENDENT + ESPERANT_RECURSOS");
    assertEquals(20, s.disponible());
    assertEquals(80, s.reservat(), "sin reservas parciales para B");
    compruebaI1(s);

    // Reponer 60 → hay 80 → B reserva y pasa a PREPARANT.
    motor.reompleCombustible(60);
    s = util.espera("B preparando", x -> vista(x, "B").estat() == Estat.PREPARANT);
    assertEquals(0, s.disponible());
    assertEquals(160, s.reservat());
    compruebaI1(s);
  }

  @Test
  void cancelarEsperandoRecursosNoTocaReservas() throws Exception {
    motor.afegeixMissions(
        List.of(new Missio("A", 80, 1, 3_000, 100), new Missio("B", 80, 1, 3_000, 100)));
    motor.inicia();
    util.espera("B esperando", x -> vista(x, "B").estat() == Estat.ESPERANT_RECURSOS);

    motor.cancella("B");
    Snapshot s = motor.estado();
    assertEquals(Estat.CANCEL_LADA, vista(s, "B").estat());
    assertEquals(80, s.reservat(), "solo la reserva de A");
    compruebaI1(s);

    // La plataforma de B queda libre: una misión nueva se prepara allí sin esperar a A.
    motor.afegeixMissions(List.of(new Missio("C", 10, 1, 3_000, 100)));
    s = util.espera("C preparando", x -> vista(x, "C").estat() == Estat.PREPARANT);
    assertEquals(90, s.reservat());
  }
}
