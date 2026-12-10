package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * T2, parte CORREGIDA (Fase 3.1, puntos 4 y 6): el mismo experimento de CarreraInseguraTest con
 * los Recursos reales protegidos por un ReentrantLock y una condición, el mismo patrón que usa
 * MotorConcurrent (mutex + cambioEstado + while).
 *
 * <p>Los dos hilos salen a la vez de una barrera ANTES del lock (nunca dentro). Solo uno reserva
 * 80: quedan 20 disponibles y 80 reservados. El otro espera en la condición. Al reponer 60, se
 * despierta, vuelve a comprobar con while y reserva.
 */
@Timeout(10)
class CarreraProtegidaTest {

  /** Recursos reales + lock + condición. Todo acceso a recursos pasa por el lock. */
  static final class DepositoProtegido {
    final Recursos recursos = new Recursos(3); // 100 de combustible, 3 equipos
    final ReentrantLock mutex = new ReentrantLock();
    final Condition cambio = mutex.newCondition();
    int reservas = 0, esperando = 0;

    /** Comprobar y reservar en la MISMA sección crítica; si no hay, espera con while. */
    void reservaEsperando(Missio m) throws InterruptedException {
      mutex.lock();
      try {
        while (!recursos.hayPara(m)) {
          esperando++;
          cambio.signalAll(); // avisa a la prueba de que hay alguien esperando
          if (!cambio.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("timeout");
          esperando--;
        }
        recursos.reserva(m);
        reservas++;
        cambio.signalAll();
      } finally {
        mutex.unlock();
      }
    }

    /** Reponer también va bajo el lock y despierta a quien espera. */
    void repone(int n) {
      mutex.lock();
      try {
        recursos.repone(n);
        cambio.signalAll();
      } finally {
        mutex.unlock();
      }
    }

    /** La prueba espera (sin sondeo) a que se cumpla el estado indicado. */
    void esperaEstado(int reservasEsperadas, int esperandoEsperados) throws InterruptedException {
      mutex.lock();
      try {
        while (reservas != reservasEsperadas || esperando != esperandoEsperados)
          if (!cambio.await(5, TimeUnit.SECONDS))
            fail("no se llega a reservas=" + reservasEsperadas + " esperando=" + esperandoEsperados);
      } finally {
        mutex.unlock();
      }
    }
  }

  @Test
  void conLockSoloUnoReservaYLaReposicionDesbloqueaAlOtro() throws Exception {
    DepositoProtegido deposito = new DepositoProtegido();
    CyclicBarrier salida = new CyclicBarrier(2); // fuera del lock
    Missio a = new Missio("A", 80, 1, 100, 100);
    Missio b = new Missio("B", 80, 1, 100, 100);

    Thread ha = new Thread(() -> corre(salida, deposito, a), "Reserva-A");
    Thread hb = new Thread(() -> corre(salida, deposito, b), "Reserva-B");
    try {
      ha.start();
      hb.start();

      // Solo uno ha reservado; el otro espera en la condición sin reservas parciales.
      deposito.esperaEstado(1, 1);
      deposito.mutex.lock();
      try {
        assertEquals(20, deposito.recursos.disponible());
        assertEquals(80, deposito.recursos.reservado());
        assertEquals(2, deposito.recursos.equiposLibres(), "equipos: solo una reserva");
        assertTrue(deposito.recursos.balanceCorrecto(), "I1");
      } finally {
        deposito.mutex.unlock();
      }

      // Reponer 60: hay 80 y equipos suficientes → la segunda reserva entra.
      deposito.repone(60);
      deposito.esperaEstado(2, 0);
    } finally {
      ha.join(5_000);
      hb.join(5_000);
    }
    assertFalse(ha.isAlive() || hb.isAlive(), "los dos hilos han terminado");
    assertEquals(0, deposito.recursos.disponible());
    assertEquals(160, deposito.recursos.reservado());
    assertEquals(60, deposito.recursos.repuesto());
    assertEquals(1, deposito.recursos.equiposLibres());
    assertTrue(deposito.recursos.balanceCorrecto(), "I1: 100 + 60 = 0 + 160 + 0");
  }

  private static void corre(CyclicBarrier salida, DepositoProtegido deposito, Missio m) {
    try {
      salida.await(5, TimeUnit.SECONDS); // los dos empiezan a la vez, antes del lock
      deposito.reservaEsperando(m);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
