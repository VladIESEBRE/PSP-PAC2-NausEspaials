package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static cat.iesebre.missio.UtilSnapshots.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Cancelación de misiones que ya están en un hijo (Fase 4, punto 3; parte de T6). La reserva
 * solo se devuelve cuando el hijo confirma con CANCEL_LADA.
 */
@Timeout(60)
class MotorConcurrentCancelacionTest {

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
  void cancelarDurantePreparacion() throws Exception {
    motor.afegeixMissions(List.of(new Missio("A", 30, 1, 5_000, 100)));
    motor.inicia();
    util.espera(
        "A preparando",
        x -> vista(x, "A").estat() == Estat.PREPARANT && vista(x, "A").progres() > 0);

    motor.cancella("A");
    motor.cancella("A"); // repetido: no devuelve dos veces

    Snapshot s = util.espera("A cancelada", x -> vista(x, "A").estat() == Estat.CANCEL_LADA);
    assertEquals(0, s.reservat(), "reserva devuelta tras CANCEL_LADA");
    assertEquals(0, s.consumit(), "no se ha encendido: no consume");
    assertEquals(100, s.disponible());
    compruebaI1(s);
    util.espera("reposo", x -> !x.enMarxa());
  }

  @Test
  void cancelarConElCoheteEnLaPuerta() throws Exception {
    // 3 plataformas y límite 2: dos cohetes vuelan y el tercero espera permiso en la puerta.
    motor.afegeixPlataforma();
    motor.afegeixMissions(lote("X", 3, 10, 100, 4_000));
    motor.inicia();
    Snapshot s =
        util.espera(
            "2 en vuelo y 1 en la puerta",
            x ->
                cuenta(x, Estat.EN_LLANCAMENT) == 2
                    && x.missions().stream()
                        .anyMatch(v -> v.estat() == Estat.PREPARANT && v.progres() == 100),
            20);
    String enPuerta =
        s.missions().stream().filter(v -> v.estat() == Estat.PREPARANT).findFirst().orElseThrow().id();

    motor.cancella(enPuerta);

    s = util.espera("cancelada", x -> vista(x, enPuerta).estat() == Estat.CANCEL_LADA);
    assertEquals(20, s.consumit(), "solo los 2 encendidos");
    assertEquals(0, s.reservat(), "la reserva del cohete de la puerta se ha devuelto");
    compruebaI1(s);

    s = util.espera("los otros 2 lanzados", x -> cuenta(x, Estat.LLANCADA) == 2, 20);
    assertEquals(20, s.consumit());
    assertEquals(Estat.CANCEL_LADA, vista(s, enPuerta).estat(), "nunca se llegó a encender");
    compruebaI1(s);
  }

  @Test
  void cancelarUnCoheteEnVueloSeRechaza() throws Exception {
    motor.afegeixMissions(List.of(new Missio("A", 30, 1, 100, 3_000)));
    motor.inicia();
    util.espera("A en vuelo", x -> vista(x, "A").estat() == Estat.EN_LLANCAMENT);

    motor.cancella("A"); // demasiado tarde: ya está autorizada

    Snapshot s = util.espera("A lanzada", x -> vista(x, "A").estat() == Estat.LLANCADA, 20);
    assertEquals(30, s.consumit());
    compruebaI1(s);
  }
}
