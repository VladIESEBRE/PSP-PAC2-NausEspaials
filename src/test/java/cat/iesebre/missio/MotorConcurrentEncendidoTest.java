package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static cat.iesebre.missio.UtilSnapshots.*;
import static org.junit.jupiter.api.Assertions.*;

import cat.iesebre.missio.MotorConcurrent.HiloCohete;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** FIL_A_PUNT, límite global de cohetes, ENCEN y FINAL (Fase 4). */
@Timeout(40)
class MotorConcurrentEncendidoTest {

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

  @Test
  void cicloCompletoYConsumo() throws Exception {
    motor.afegeixMissions(lote("X", 6, 10, 100, 200));
    motor.inicia();

    Snapshot s = util.espera("todas lanzadas", x -> cuenta(x, Estat.LLANCADA) == 6, 20);
    assertEquals(60, s.consumit(), "I4: consumido = suma de los encendidos");
    assertEquals(0, s.reservat());
    assertEquals(40, s.disponible());
    assertEquals(s.equipsTotals(), s.equipsLliures(), "equipos devueltos");
    compruebaI1(s);
    util.espera("reposo tras el JOIN_COMPLET de la ronda", x -> !x.enMarxa());

    // Cada cohete: un hilo propio "Cohete-<id>" con el PID de su plataforma.
    List<HiloCohete> hilos = motor.registroHilos();
    assertEquals(6, hilos.size());
    for (HiloCohete h : hilos) {
      assertEquals("Cohete-" + h.mision(), h.nombre());
      assertEquals(motor.pidPlataforma(h.plataforma()), h.pid(), "PID del hijo " + h);
    }
    assertTrue(motor.maxCohetesAutorizados() <= MotorConcurrent.LIMITE_COHETES);
  }

  @Test
  void limiteGlobalDeCohetes() throws Exception {
    motor.afegeixPlataforma(); // 3 plataformas, pero máximo 2 cohetes autorizados
    motor.afegeixMissions(lote("X", 6, 10, 100, 1_500));
    motor.inicia();

    // Dos cohetes en vuelo y un tercero esperando permiso en la puerta (PREPARANT al 100%).
    Snapshot s =
        util.espera(
            "2 en vuelo y 1 esperando permiso",
            x ->
                cuenta(x, Estat.EN_LLANCAMENT) == 2
                    && x.missions().stream()
                        .anyMatch(v -> v.estat() == Estat.PREPARANT && v.progres() == 100),
            20);
    compruebaI1(s);

    util.espera("todas lanzadas", x -> cuenta(x, Estat.LLANCADA) == 6, 20);
    assertEquals(MotorConcurrent.LIMITE_COHETES, motor.maxCohetesAutorizados(), "I6: nunca más de 2");
  }

  @Test
  void preparaMientrasVuelaElCoheteAnterior() throws Exception {
    motor.afegeixMissions(lote("X", 4, 10, 300, 2_000));
    motor.inicia();

    // Una plataforma prepara una misión mientras el cohete que salió de ella todavía vuela.
    util.espera(
        "preparación y vuelo en la misma plataforma",
        x ->
            x.missions().stream()
                .anyMatch(
                    vuelo ->
                        vuelo.estat() == Estat.EN_LLANCAMENT
                            && x.missions().stream()
                                .anyMatch(
                                    prep ->
                                        prep.estat() == Estat.PREPARANT
                                            && prep.plataforma() == vuelo.plataforma())),
        20);

    util.espera("todas lanzadas", x -> cuenta(x, Estat.LLANCADA) == 4, 20);

    // Dos hilos de cohete distintos dentro del mismo PID (la misma plataforma).
    long pidP1 = motor.pidPlataforma(0);
    assertTrue(
        motor.registroHilos().stream()
                .filter(h -> h.pid() == pidP1)
                .map(HiloCohete::nombre)
                .distinct()
                .count()
            >= 2);
  }
}
