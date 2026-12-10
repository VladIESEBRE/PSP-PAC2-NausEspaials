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
 * Rondas fork/join (Fase 4, punto 6 y comprobación): DRENA al acabar la ronda, JOIN_COMPLET de
 * cada hijo solo después de que acaben todos sus cohetes, y altas durante el drenaje para la
 * ronda siguiente.
 */
@Timeout(60)
class MotorConcurrentRondasTest {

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
  void joinCompletSoloDespuesDeTodosLosCohetes() throws Exception {
    motor.afegeixMissions(lote("X", 6, 10, 100, 400));
    motor.inicia();
    util.espera("todas lanzadas", x -> cuenta(x, Estat.LLANCADA) == 6, 20);
    util.espera("reposo", x -> !x.enMarxa(), 20);

    List<String> ev = motor.eventos();
    int drena = ev.indexOf("DRENA R1");
    assertTrue(drena > 0, "se ha enviado DRENA: " + ev);
    assertEquals("FIN_RONDA R1", ev.get(ev.size() - 1), "la ronda termina al final");

    // DRENA solo cuando ya está todo asignado.
    for (int i = 0; i < ev.size(); i++)
      if (ev.get(i).startsWith("ASIGNA")) assertTrue(i < drena, "ASIGNA después de DRENA: " + ev);

    // Cada JOIN de una plataforma va después de TODOS los FINAL de esa plataforma,
    // y entre todos recogen todos los hilos de cohete.
    int hilosRecogidos = 0;
    for (int i = 0; i < ev.size(); i++) {
      if (!ev.get(i).startsWith("JOIN ")) continue;
      String[] partes = ev.get(i).split(" "); // JOIN P1 3
      hilosRecogidos += Integer.parseInt(partes[2]);
      for (int j = i + 1; j < ev.size(); j++)
        assertFalse(
            ev.get(j).startsWith("FINAL") && ev.get(j).endsWith(" " + partes[1]),
            "FINAL después del JOIN de " + partes[1] + ": " + ev);
    }
    assertEquals(motor.registroHilos().size(), hilosRecogidos, "join de todos los hilos");
  }

  @Test
  void altasDuranteElDrenajeVanALaRondaSiguiente() throws Exception {
    motor.afegeixMissions(List.of(new Missio("A", 10, 1, 100, 3_000)));
    motor.inicia();

    // A vuela y ya no queda nada por preparar: la ronda 1 se cierra (DRENA).
    util.espera("ronda 1 drenando", x -> x.resum().contains("drenando"));

    motor.afegeixMissions(List.of(new Missio("B", 10, 1, 100, 100)));
    assertEquals(Estat.PENDENT, vista(motor.estado(), "B").estat(), "B espera la ronda 2");

    Snapshot s =
        util.espera(
            "A y B lanzadas y reposo",
            x -> cuenta(x, Estat.LLANCADA) == 2 && !x.enMarxa(),
            20);
    compruebaI1(s);

    List<String> ev = motor.eventos();
    int finRonda1 = ev.indexOf("FIN_RONDA R1");
    int asignaB = -1;
    for (int i = 0; i < ev.size(); i++) if (ev.get(i).startsWith("ASIGNA B ")) asignaB = i;
    assertTrue(finRonda1 >= 0 && asignaB > finRonda1, "B se asigna tras cerrar la ronda 1: " + ev);
    assertTrue(ev.get(asignaB).endsWith("R2"), "B pertenece a la ronda 2: " + ev);
    assertTrue(ev.contains("FIN_RONDA R2"));
  }
}
