package cat.iesebre.missio;

import static cat.iesebre.missio.Protocolo.Tipo.*;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * El Runnable de cada COHETE. Se ejecuta en un hilo propio ("Cohete-M-01") DENTRO del proceso
 * hijo de su plataforma, así que todos los cohetes de una plataforma comparten PID.
 *
 * <p>Ciclo de vida:
 *
 * <ol>
 *   <li>Arranca y avisa FIL_A_PUNT (con su nombre de hilo y el PID del hijo).
 *   <li>Espera en su PUERTA (CountDownLatch) a que el hijo la abra.
 *   <li>Con enciende() vuela (PROGRES_COET 0–100 y FINAL); con cancela() termina sin volar
 *       (CANCEL_LADA).
 * </ol>
 */
final class Cohete implements Runnable {

  /** Lo que el cohete necesita de su plataforma: enviar mensajes al padre y pedir trabajo. */
  interface Canal {
    void envia(Protocolo.Tipo tipo, String mision, Object... extras);

    void pideMision();

    /**
     * Punto de control de las pruebas: si el padre lo ha pedido (RETEN), avisa RETENIDO y espera
     * a LIBERA. Si no, retorna enseguida.
     */
    void puntoControl(String mision, String fase) throws InterruptedException;
  }

  private final String id;
  private final long lanzamientoMs;
  private final Canal canal;

  /** La puerta: empieza cerrada (1) y se abre con countDown() (0). Solo se abre una vez. */
  private final CountDownLatch puerta = new CountDownLatch(1);

  /** volatile: lo escribe el hilo main del hijo y lo lee el hilo del cohete. */
  private volatile boolean cancelado = false;

  Cohete(String id, long lanzamientoMs, Canal canal) {
    this.id = id;
    this.lanzamientoMs = lanzamientoMs;
    this.canal = canal;
  }

  /** ENCEN: abre la puerta. */
  void enciende() {
    puerta.countDown();
  }

  /** CANCELLA: marca cancelado y LUEGO abre la puerta (el orden importa). */
  void cancela() {
    cancelado = true;
    puerta.countDown();
  }

  @Override
  public void run() {
    String nombre = Thread.currentThread().getName();
    canal.envia(FIL_A_PUNT, id, nombre, ProcessHandle.current().pid());
    try {
      puerta.await(); // espera ENCEN o CANCELLA

      if (cancelado) {
        canal.envia(CANCEL_LADA, id);
        canal.pideMision(); // la plataforma vuelve a estar libre
        return;
      }

      // Vuelo: 10 tramos con progreso. Ya no se puede cancelar.
      for (int pct = 0; pct < 100; pct += 10) {
        if (pct == 50) canal.puntoControl(id, Protocolo.FASE_VUELO); // solo en pruebas
        canal.envia(PROGRES_COET, id, pct);
        TimeUnit.NANOSECONDS.sleep(lanzamientoMs * 100_000); // 1/10 del tiempo, también si < 10 ms
      }
      canal.envia(PROGRES_COET, id, 100);
      canal.envia(FINAL, id, nombre);
    } catch (InterruptedException e) {
      // Solo pasaría en un cierre forzado: nadie interrumpe un cohete normalmente.
      canal.envia(ERROR, id, "cohete interrumpido");
    }
  }
}
