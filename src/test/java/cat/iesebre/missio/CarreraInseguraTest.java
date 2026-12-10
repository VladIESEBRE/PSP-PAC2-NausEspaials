package cat.iesebre.missio;

import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * T2, parte INSEGURA (Fase 3.1, puntos 1 y 3): demuestra la condición de carrera del combustible.
 *
 * <p>Saldo 100 y dos hilos que piden 80. Sin protección, los dos LEEN el mismo saldo (100), una
 * barrera los para entre la lectura y la modificación, y los dos aceptan: reservas por 160 con
 * solo 100 de combustible. La barrera hace la carrera determinista (sin sleep).
 *
 * <p>Está AISLADA: lleva la etiqueta "insegura" y mvn test no la ejecuta. Se lanza con:
 *
 * <pre>mvn test -Pcarrera-insegura</pre>
 *
 * Este depósito sin lock solo existe aquí; ni el motor ni la GUI lo usan.
 */
@Tag("insegura")
@Timeout(10)
class CarreraInseguraTest {

  /** Depósito SIN protección: comprobar y reservar no son atómicos. */
  static final class DepositoInseguro {
    int disponible = 100;
    int reservado = 0;

    boolean reserva(int cantidad, CyclicBarrier barrera) throws Exception {
      int leido = disponible; // 1. lectura
      barrera.await(5, TimeUnit.SECONDS); // los dos hilos han leído el mismo saldo
      if (leido < cantidad) return false; // 2. comprobación con un valor ya obsoleto
      disponible = leido - cantidad; // 3. modificación: se pierde una actualización
      reservado += cantidad;
      return true;
    }
  }

  @Test
  void sinProteccionLasDosReservasSeAceptan() throws Exception {
    DepositoInseguro deposito = new DepositoInseguro();
    CyclicBarrier barrera = new CyclicBarrier(2);
    AtomicInteger aceptadas = new AtomicInteger();

    Runnable pide80 =
        () -> {
          try {
            if (deposito.reserva(80, barrera)) aceptadas.incrementAndGet();
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        };
    Thread a = new Thread(pide80, "Reserva-A");
    Thread b = new Thread(pide80, "Reserva-B");
    try {
      a.start();
      b.start();
    } finally {
      a.join(5_000);
      b.join(5_000);
    }

    // Las dos reservas se han aceptado: 2 × 80 = 160 > 100. Reservas incompatibles.
    assertEquals(2, aceptadas.get(), "los dos hilos creen que hay combustible");
    assertTrue(aceptadas.get() * 80 > 100, "se ha reservado más combustible del que hay");
    // Además el saldo es falso: los dos escriben 100 - 80 = 20 (actualización perdida).
    assertEquals(20, deposito.disponible);
    // Invariante I1 rota: inicial (100) != disponible + reservado.
    assertNotEquals(100, deposito.disponible + deposito.reservado, "I1 rota");
    System.out.printf(
        "Carrera insegura: aceptadas=%d disponible=%d reservado=%d (inicial 100)%n",
        aceptadas.get(), deposito.disponible, deposito.reservado);
  }
}
