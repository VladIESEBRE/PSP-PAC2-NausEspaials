package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static cat.iesebre.missio.UtilSnapshots.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * T6 (Fase 6): se FUERZA la carrera cancelación / autorización.
 *
 * <p>Dos cohetes (A, B) vuelan retenidos en un punto de control: el límite global de 2 está
 * lleno. El cohete C termina su preparación y espera en la puerta (FIL_A_PUNT sin ENCEN). Dos
 * hilos salen a la vez de una barrera: uno cancela C y el otro libera A, lo que deja un permiso
 * libre y el coordinador intentará autorizar C.
 *
 * <p>Los dos resultados son válidos, pero solo UNO: o C se cancela y su reserva vuelve, o C se
 * enciende y su combustible se consume una sola vez. Nunca las dos cosas.
 */
@Timeout(120)
class MotorConcurrentCarreraCancelacionTest {

  private static final int REPETICIONES = 5;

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

  private long eventos(String prefijo) {
    return motor.eventos().stream().filter(e -> e.equals(prefijo) || e.startsWith(prefijo + " "))
        .count();
  }

  @Test
  void cancelarYAutorizarALaVezDaUnSoloResultado() throws Exception {
    // Cada repetición gasta hasta 30: se repone para que a C nunca le falte combustible.
    motor.reompleCombustible(30 * REPETICIONES);
    List<String> resultados = new ArrayList<>();
    int consumoEsperado = 0;

    for (int i = 1; i <= REPETICIONES; i++) {
      String a = "A" + i, b = "B" + i, c = "C" + i;
      motor.reten(a, Protocolo.FASE_VUELO);
      motor.reten(b, Protocolo.FASE_VUELO);
      motor.afegeixMissions(List.of(
          new Missio(a, 10, 1, 20, 20),
          new Missio(b, 10, 1, 20, 20),
          new Missio(c, 10, 1, 20, 20)));
      motor.inicia();

      // A y B en vuelo, retenidos: límite global lleno.
      assertNotNull(motor.esperaEvento("RETENIDO " + a + " VUELO", 15_000));
      assertNotNull(motor.esperaEvento("RETENIDO " + b + " VUELO", 15_000));
      // C preparada y con su hilo esperando en la puerta.
      util.espera(c + " en la puerta", x -> vista(x, c).estat() == Estat.PREPARANT
          && vista(x, c).causa().startsWith("Esperando permiso"), 15);
      Snapshot antes = motor.estado();
      assertEquals(10, antes.reservat(), "solo C tiene reserva");

      // La carrera: los dos hilos salen a la vez de la barrera (fuera de cualquier lock).
      CyclicBarrier salida = new CyclicBarrier(2);
      AtomicReference<Throwable> fallo = new AtomicReference<>();
      Thread cancela = new Thread(() -> carrera(salida, fallo, () -> motor.cancella(c)), "Cancela");
      Thread autoriza = new Thread(
          () -> carrera(salida, fallo, () -> motor.libera(a, Protocolo.FASE_VUELO)), "Autoriza");
      try {
        cancela.start();
        autoriza.start();
      } finally {
        cancela.join(10_000);
        autoriza.join(10_000);
      }
      assertNull(fallo.get(), "los hilos de la carrera no fallan");

      motor.libera(b, Protocolo.FASE_VUELO);
      Snapshot fin = util.espera("ronda " + i + " resuelta", x -> !x.enMarxa()
          && vista(x, a).estat() == Estat.LLANCADA
          && vista(x, b).estat() == Estat.LLANCADA
          && (vista(x, c).estat() == Estat.LLANCADA || vista(x, c).estat() == Estat.CANCEL_LADA),
          20);

      Estat resultado = vista(fin, c).estat();
      resultados.add(c + "=" + resultado);
      boolean encendida = resultado == Estat.LLANCADA;
      consumoEsperado += 20 + (encendida ? 10 : 0);

      // Retorno O consumo, una sola vez.
      assertEquals(encendida ? 1 : 0, eventos("ENCEN " + c), "nº de ENCEN de " + c);
      assertEquals(consumoEsperado, fin.consumit(), "consumo único");
      assertEquals(0, fin.reservat(), "sin reservas: la de C se ha devuelto o consumido");
      assertEquals(fin.equipsTotals(), fin.equipsLliures());
      assertTrue(motor.maxCohetesAutorizados() <= MotorConcurrent.LIMITE_COHETES, "I6");
      compruebaI1(fin);
    }
    System.out.println("T6 · resultados de la carrera: " + resultados);
  }

  /** Espera la salida común y ejecuta la acción; guarda cualquier fallo para la prueba. */
  private static void carrera(CyclicBarrier salida, AtomicReference<Throwable> fallo, Runnable r) {
    try {
      salida.await(5, TimeUnit.SECONDS);
      r.run();
    } catch (Throwable t) {
      fallo.compareAndSet(null, t);
    }
  }
}
