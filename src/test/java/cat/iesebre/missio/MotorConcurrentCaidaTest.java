package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static cat.iesebre.missio.UtilSnapshots.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Muerte de un proceso hijo (Fase 3, punto 8; parte de T7): reservas devueltas solo antes del
 * encendido y consumo conservado después.
 */
@Timeout(60)
class MotorConcurrentCaidaTest {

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

  /** Mata (SIGKILL) el proceso de la plataforma i y espera a que muera. */
  private void mataPlataforma(int i) throws Exception {
    ProcessHandle h = ProcessHandle.of(motor.pidPlataforma(i)).orElseThrow();
    h.destroyForcibly();
    h.onExit().get(10, TimeUnit.SECONDS);
  }

  @Test
  void muereDurantePreparacionYDevuelveLaReserva() throws Exception {
    motor.afegeixMissions(
        List.of(new Missio("A", 30, 1, 4_000, 100), new Missio("B", 20, 1, 4_000, 100)));
    motor.inicia();
    Snapshot s =
        util.espera(
            "A y B preparando",
            x -> vista(x, "A").progres() > 0 && vista(x, "B").progres() > 0
                && vista(x, "A").estat() == Estat.PREPARANT
                && vista(x, "B").estat() == Estat.PREPARANT);
    assertEquals(50, s.reservat());

    mataPlataforma(vista(s, "A").plataforma());

    s = util.espera("A fallida", x -> vista(x, "A").estat() == Estat.FALLIDA);
    assertEquals(20, s.reservat(), "la reserva de A se ha devuelto; queda solo la de B");
    assertEquals(0, s.consumit(), "antes del encendido no se consume nada");
    compruebaI1(s);

    // B (en la otra plataforma) sigue su curso y termina.
    s = util.espera("B lanzada", x -> vista(x, "B").estat() == Estat.LLANCADA, 20);
    assertEquals(20, s.consumit());
    assertEquals(0, s.reservat());
    compruebaI1(s);
    util.espera("todo resuelto → reposo", x -> !x.enMarxa());
  }

  @Test
  void muereConCoheteEnVueloYOtroEnLaPuerta() throws Exception {
    // Preparación corta y vuelo largo: cada plataforma acaba con 1 cohete volando y 1 esperando
    // permiso (el límite global es 2).
    motor.afegeixMissions(lote("X", 4, 10, 100, 3_000));
    motor.inicia();

    Snapshot s =
        util.espera(
            "una plataforma con un cohete en vuelo y otro en la puerta",
            x ->
                x.missions().stream()
                    .anyMatch(
                        vuelo ->
                            vuelo.estat() == Estat.EN_LLANCAMENT
                                && x.missions().stream()
                                    .anyMatch(
                                        puerta ->
                                            puerta.estat() == Estat.PREPARANT
                                                && puerta.progres() == 100
                                                && puerta.plataforma() == vuelo.plataforma())),
            20);
    VistaMissio vuelo =
        s.missions().stream().filter(v -> v.estat() == Estat.EN_LLANCAMENT).findFirst().orElseThrow();
    int k = vuelo.plataforma();
    String enPuerta =
        s.missions().stream()
            .filter(v -> v.estat() == Estat.PREPARANT && v.plataforma() == k)
            .findFirst()
            .orElseThrow()
            .id();

    mataPlataforma(k);

    s =
        util.espera(
            "las dos de la plataforma muerta fallidas",
            x ->
                vista(x, vuelo.id()).estat() == Estat.FALLIDA
                    && vista(x, enPuerta).estat() == Estat.FALLIDA);
    compruebaI1(s);

    // Al terminar: 2 fallidas + 2 lanzadas. Consumido = 3 encendidos (el de vuelo fallido
    // conserva su consumo); la de la puerta devolvió su reserva.
    s =
        util.espera(
            "todo terminado",
            x -> cuenta(x, Estat.LLANCADA) + cuenta(x, Estat.FALLIDA) == 4 && !x.enMarxa(),
            30);
    assertEquals(2, cuenta(s, Estat.FALLIDA));
    assertEquals(2, cuenta(s, Estat.LLANCADA));
    assertEquals(30, s.consumit(), "I4: consumo de los 3 encendidos, incluido el fallido");
    assertEquals(0, s.reservat());
    assertEquals(s.equipsTotals(), s.equipsLliures());
    compruebaI1(s);
    assertTrue(motor.maxCohetesAutorizados() <= MotorConcurrent.LIMITE_COHETES);
  }
}
