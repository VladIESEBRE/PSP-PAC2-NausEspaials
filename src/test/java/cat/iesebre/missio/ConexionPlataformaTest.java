package cat.iesebre.missio;

import static cat.iesebre.missio.Protocolo.Tipo.*;
import static org.junit.jupiter.api.Assertions.*;

import cat.iesebre.missio.Protocolo.Mensaje;
import cat.iesebre.missio.Protocolo.Tipo;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** El padre lanza un hijo REAL y habla con él por los pipes. */
class ConexionPlataformaTest {

  /** Mensajes recibidos del hijo (los deja el hilo Lector, los saca el hilo de la prueba). */
  private final BlockingQueue<Mensaje> recibidos = new LinkedBlockingQueue<>();

  /** Saca mensajes hasta encontrar uno del tipo indicado (máx. 10 s). */
  private Mensaje espera(Tipo tipo) throws InterruptedException {
    long limite = System.currentTimeMillis() + 10_000;
    while (System.currentTimeMillis() < limite) {
      Mensaje m = recibidos.poll(100, TimeUnit.MILLISECONDS);
      if (m != null && m.tipo() == tipo) return m;
    }
    return fail("No ha llegado " + tipo);
  }

  @Test
  @Timeout(30)
  void cicloCompletoDeUnaMision() throws Exception {
    CountDownLatch muerto = new CountDownLatch(1);
    ConexionPlataforma c = ConexionPlataforma.arranca(0, 1, recibidos::add, muerto::countDown);

    // El hijo se anuncia con su PID real y pide trabajo.
    assertEquals(c.pid(), espera(DISPONIBLE).extraLargo(0));
    espera(DEMANA_MISSIO);

    // Misión completa: PREPARA → PREPARADA → FIL_A_PUNT → ENCEN → FINAL.
    assertTrue(c.envia(Protocolo.crea(PREPARA, 1, 0, "M-01", 100, 100)));
    espera(PREPARADA);
    assertEquals("Cohete-M-01", espera(FIL_A_PUNT).extra(0));
    assertTrue(c.envia(Protocolo.crea(ENCEN, 1, 0, "M-01", 1)));
    assertEquals("M-01", espera(FINAL).mision());

    // Cierre ordenado: TANCA → JOIN_COMPLET → el proceso termina con código 0.
    c.envia(Protocolo.crea(TANCA, 1, 0, Protocolo.SIN_MISION));
    c.cierraEntrada();
    espera(JOIN_COMPLET);
    assertTrue(c.espera(5_000), "el hijo debería terminar");
    assertEquals(0, c.codigoSalida());
    assertTrue(muerto.await(5, TimeUnit.SECONDS), "alMorir se tiene que llamar");
    assertFalse(c.envia(Protocolo.crea(TANCA, 1, 0, Protocolo.SIN_MISION)), "ya está cerrada");
  }

  @Test
  @Timeout(30)
  void encenDuplicadoNoCreaOtroCohete() throws Exception {
    CountDownLatch muerto = new CountDownLatch(1);
    ConexionPlataforma c = ConexionPlataforma.arranca(0, 1, recibidos::add, muerto::countDown);
    espera(DISPONIBLE);

    c.envia(Protocolo.crea(PREPARA, 1, 0, "M-01", 100, 300));
    espera(FIL_A_PUNT);
    c.envia(Protocolo.crea(ENCEN, 1, 0, "M-01", 7));
    c.envia(Protocolo.crea(ENCEN, 1, 0, "M-01", 7)); // mismo token
    c.envia(Protocolo.crea(ENCEN, 1, 0, "M-01", 8)); // otro token, misma misión

    // Cierre: el hijo hace join de los hilos de la ronda y dice cuántos ha recogido.
    // Se cuentan TODOS los FINAL que llegan hasta JOIN_COMPLET.
    int finales = 0;
    Mensaje m;
    boolean tancaEnviado = false;
    do {
      m = recibidos.poll(10, TimeUnit.SECONDS);
      assertNotNull(m, "no ha llegado JOIN_COMPLET");
      if (m.tipo() == FINAL) {
        finales++;
        if (!tancaEnviado) {
          c.envia(Protocolo.crea(TANCA, 1, 0, Protocolo.SIN_MISION));
          c.cierraEntrada();
          tancaEnviado = true;
        }
      }
    } while (m.tipo() != JOIN_COMPLET);
    assertEquals(1, finales, "un solo FINAL");
    assertEquals(1, m.extraEntero(0), "un solo hilo de cohete recogido con join");
    assertTrue(c.espera(5_000));
  }

  @Test
  @Timeout(30)
  void elPadreDetectaLaMuerteDelHijo() throws Exception {
    CountDownLatch muerto = new CountDownLatch(1);
    ConexionPlataforma c = ConexionPlataforma.arranca(0, 1, recibidos::add, muerto::countDown);
    espera(DISPONIBLE);

    assertTrue(c.destruye(), "destroy tiene que matar al hijo");
    assertFalse(c.vivo());
    assertTrue(muerto.await(5, TimeUnit.SECONDS), "el Lector tiene que avisar de la muerte");
  }
}
