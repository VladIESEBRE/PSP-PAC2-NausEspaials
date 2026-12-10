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
 * T7 (Fase 6): se inyectan mensajes DUPLICADOS y OBSOLETOS en el padre (Fase 2, punto 6). Pasan
 * por el mismo recibe() que los mensajes reales y se tienen que descartar: no pueden liberar
 * recursos, cambiar estados ni crear un segundo cohete.
 */
@Timeout(60)
class MotorConcurrentInyeccionTest {

  private final MotorConcurrent motor = new MotorConcurrent();
  private final UtilSnapshots util = new UtilSnapshots();

  @BeforeEach
  void prepara() {
    motor.reinicia();
    motor.observa(util);
  }

  @AfterEach
  void cierra() {
    motor.close();
  }

  /** Nº de eventos que empiezan por el prefijo. */
  private long eventos(String prefijo) {
    return motor.eventos().stream().filter(e -> e.startsWith(prefijo)).count();
  }

  @Test
  void duplicadosYObsoletosDeUnaMisionTerminada() throws Exception {
    motor.afegeixMissions(List.of(new Missio("A", 10, 1, 100, 100)));
    motor.inicia();
    Snapshot antes = util.espera("A lanzada y reposo",
        x -> vista(x, "A").estat() == Estat.LLANCADA && !x.enMarxa(), 20);
    long s = antes.sessio();
    int pa = vista(antes, "A").plataforma();
    long pid = motor.pidPlataforma(pa);

    // Respuestas repetidas de una misión que ya ha terminado.
    motor.inyecta(pa, "FINAL;" + s + ";" + pa + ";A;Cohete-A");
    motor.inyecta(pa, "CANCEL_LADA;" + s + ";" + pa + ";A"); // no puede devolver la reserva
    motor.inyecta(pa, "PREPARADA;" + s + ";" + pa + ";A");
    motor.inyecta(pa, "FIL_A_PUNT;" + s + ";" + pa + ";A;Cohete-A;" + pid); // ni otro ENCEN
    motor.inyecta(pa, "ERROR;" + s + ";" + pa + ";A;falso");
    motor.inyecta(pa, "JOIN_COMPLET;" + s + ";" + pa + ";-;1"); // ronda ya cerrada
    motor.inyecta(pa, "DISPONIBLE;" + s + ";" + pa + ";-;999999"); // no cambia el PID
    // Mensajes de una sesión anterior y de otra plataforma (origen falso).
    motor.inyecta(pa, "FINAL;" + (s - 1) + ";" + pa + ";A;Cohete-A");
    motor.inyecta(pa, "CANCEL_LADA;" + (s + 1) + ";" + pa + ";A");
    motor.inyecta(pa, "FINAL;" + s + ";" + (1 - pa) + ";A;Cohete-A");

    Snapshot despues = motor.estado();
    assertEquals(Estat.LLANCADA, vista(despues, "A").estat(), "un único resultado terminal (I3)");
    assertEquals(antes.disponible(), despues.disponible(), "no se devuelve nada");
    assertEquals(antes.consumit(), despues.consumit(), "no se consume dos veces");
    assertEquals(0, despues.reservat());
    assertEquals(despues.equipsTotals(), despues.equipsLliures());
    assertFalse(despues.enMarxa(), "sigue en reposo");
    assertEquals(1, eventos("ENCEN A"), "un solo encendido");
    assertEquals(1, eventos("FINAL A"), "un solo final");
    assertEquals(pid, motor.pidPlataforma(pa), "el PID no cambia");
    compruebaI1(despues);
  }

  @Test
  void duplicadosDuranteLaPreparacionNoCreanOtroCohete() throws Exception {
    // B se queda parada a mitad de su preparación (punto de control por IPC).
    motor.reten("B", Protocolo.FASE_PREP);
    motor.afegeixMissions(List.of(new Missio("B", 10, 1, 200, 100)));
    motor.inicia();
    assertNotNull(motor.esperaEvento("RETENIDO B PREP", 15_000));
    Snapshot antes = motor.estado();
    long s = antes.sessio();
    int pb = vista(antes, "B").plataforma();
    int otra = 1 - pb;
    long pid = motor.pidPlataforma(pb);

    // Mensajes que no tocan: de otra plataforma, de otra sesión o fuera de orden.
    motor.inyecta(otra, "CANCEL_LADA;" + s + ";" + otra + ";B"); // B no está en esa plataforma
    motor.inyecta(pb, "CANCEL_LADA;" + (s - 1) + ";" + pb + ";B"); // sesión obsoleta
    motor.inyecta(pb, "FIL_A_PUNT;" + s + ";" + pb + ";B;Cohete-B;" + pid); // antes de PREPARADA
    motor.inyecta(pb, "FINAL;" + s + ";" + pb + ";B;Cohete-B"); // no está en vuelo
    motor.inyecta(pb, "PREPARA;" + s + ";" + pb + ";B;1;1"); // una orden no es una respuesta

    Snapshot durante = motor.estado();
    assertEquals(Estat.PREPARANT, vista(durante, "B").estat(), "sigue preparándose");
    assertEquals(10, durante.reservat(), "la reserva sigue intacta");
    assertEquals(0, eventos("ENCEN B"), "nadie ha encendido B");
    compruebaI1(durante);

    // Se libera el punto de control: B termina de forma normal, una sola vez.
    motor.libera("B", Protocolo.FASE_PREP);
    Snapshot fin = util.espera("B lanzada y reposo",
        x -> vista(x, "B").estat() == Estat.LLANCADA && !x.enMarxa(), 20);

    // Ahora sí estaba preparada: un FIL_A_PUNT repetido no crea un segundo encendido.
    motor.inyecta(pb, "PREPARADA;" + s + ";" + pb + ";B");
    motor.inyecta(pb, "FIL_A_PUNT;" + s + ";" + pb + ";B;Cohete-B;" + pid);
    Snapshot despues = motor.estado();
    assertEquals(1, eventos("ENCEN B"), "un solo ENCEN");
    assertEquals(1, eventos("FINAL B"), "un solo FINAL");
    assertEquals(fin.consumit(), despues.consumit());
    assertEquals(10, despues.consumit(), "consumo = combustible de B, una vez");
    compruebaI1(despues);
  }
}
