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

/**
 * T4 (fork/join): se retiene un cohete en vuelo con un punto de control DENTRO del hijo, que el
 * padre coordina por IPC (RETEN/RETENIDO/LIBERA).
 */
@Timeout(60)
class MotorConcurrentForkJoinTest {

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
  void laPlataformaPreparaOtraMientrasSuCoheteEstaRetenido() throws Exception {
    motor.reten("X-1", Protocolo.FASE_VUELO);
    motor.afegeixMissions(lote("X", 4, 10, 200, 300));
    motor.inicia();

    // 1. Coet-X-1 parado a mitad de vuelo dentro del hijo de la plataforma k.
    String ev = motor.esperaEvento("RETENIDO X-1 VUELO", 15_000);
    assertNotNull(ev, "X-1 no ha llegado al punto de control");
    int k = Integer.parseInt(ev.substring(ev.lastIndexOf(" P") + 2)) - 1; // "... P1" → 0

    // 2. Mientras X-1 sigue retenido, la MISMA plataforma prepara y lanza otra misión.
    Snapshot s =
        util.espera(
            "otra misión de la misma plataforma lanzada con X-1 todavía en vuelo",
            x ->
                vista(x, "X-1").estat() == Estat.EN_LLANCAMENT
                    && x.missions().stream()
                        .anyMatch(
                            v ->
                                !v.id().equals("X-1")
                                    && v.plataforma() == k
                                    && v.estat() == Estat.LLANCADA),
            20);
    compruebaI1(s);

    // 3. Hilos de cohete distintos dentro del mismo PID (el del hijo de k).
    long pid = motor.pidPlataforma(k);
    List<HiloCohete> deK = motor.registroHilos().stream().filter(h -> h.plataforma() == k).toList();
    assertTrue(deK.stream().map(HiloCohete::nombre).distinct().count() >= 2, "varios hilos: " + deK);
    assertTrue(deK.stream().allMatch(h -> h.pid() == pid), "todos con el PID de su hijo: " + deK);
    assertTrue(motor.maxCohetesAutorizados() <= MotorConcurrent.LIMITE_COHETES, "límite global");

    // 4. Acaban las otras 3: la ronda drena, pero k NO puede responder JOIN_COMPLET aún.
    util.espera("las otras 3 lanzadas", x -> cuenta(x, Estat.LLANCADA) == 3, 20);
    assertNotNull(motor.esperaEvento("DRENA R1", 10_000), "se ha enviado DRENA");
    String plataforma = "P" + (k + 1);
    assertTrue(
        motor.eventos().stream().noneMatch(e -> e.startsWith("JOIN " + plataforma)),
        "JOIN_COMPLET con un hilo todavía vivo: " + motor.eventos());

    // 5. Se libera X-1: termina, y solo entonces llega el JOIN_COMPLET de k.
    motor.libera("X-1", Protocolo.FASE_VUELO);
    s = util.espera("reposo", x -> !x.enMarxa() && cuenta(x, Estat.LLANCADA) == 4, 20);
    compruebaI1(s);
    List<String> eventos = motor.eventos();
    int finalX1 = eventos.indexOf("FINAL X-1 " + plataforma);
    int joinK = -1;
    for (int i = 0; i < eventos.size(); i++) if (eventos.get(i).startsWith("JOIN " + plataforma)) joinK = i;
    assertTrue(finalX1 >= 0 && joinK > finalX1, "JOIN después del FINAL de X-1: " + eventos);
  }
}
