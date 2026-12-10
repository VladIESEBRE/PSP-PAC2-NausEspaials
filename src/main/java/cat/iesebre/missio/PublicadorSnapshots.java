package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;

import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.function.Consumer;

/**
 * PUBLICACIÓN de snapshots FUERA del mutex, en orden y por un único hilo.
 *
 * <ul>
 *   <li>El motor llama a publica() con su mutex cogido: solo deja la foto en un buzón y retorna.
 *   <li>El hilo "Publicador-snapshots" la saca y llama al receptor SIN el mutex: un receptor
 *       lento no frena al motor.
 *   <li>Es el único hilo que llama al receptor → las llamadas van serializadas.
 * </ul>
 */
final class PublicadorSnapshots {

  /** Una publicación; ultima = tras close: el hilo publica esta y termina. */
  private record Publicacion(Snapshot snapshot, boolean ultima) {}

  /**
   * Buzón de capacidad 1: solo guarda la publicación MÁS RECIENTE. Si el receptor va lento, los
   * snapshots intermedios se descartan (se publican "cambios observados"). Así el buffer está
   * limitado y nunca se publica un estado más viejo después de uno más nuevo.
   */
  private final BlockingQueue<Publicacion> buzon = new ArrayBlockingQueue<>(1);

  /** volatile: lo cambia el hilo que llama a observa() y lo lee el hilo Publicador. */
  private volatile Consumer<Snapshot> receptor = s -> {};

  /** Arranca el hilo publicador (daemon). */
  void arranca() {
    Thread hilo = new Thread(this::bucle, "Publicador-snapshots");
    hilo.setDaemon(true);
    hilo.start();
  }

  void cambiaReceptor(Consumer<Snapshot> nuevo) {
    receptor = Objects.requireNonNull(nuevo, "receptor");
  }

  /**
   * Deja la foto en el buzón y retorna. Se llama con el mutex del motor: como todas las
   * publicaciones pasan por aquí en exclusión mutua, entran en el mismo orden en que ocurrieron
   * los cambios.
   */
  void publica(Snapshot snapshot, boolean ultima) {
    buzon.clear(); // descarta la anterior si aún no se había publicado
    buzon.offer(new Publicacion(snapshot, ultima)); // nunca falla: está vacío
  }

  /** Cuerpo del hilo Publicador. */
  private void bucle() {
    try {
      while (true) {
        Publicacion p = buzon.take(); // espera sin gastar CPU
        try {
          receptor.accept(p.snapshot()); // FUERA del mutex
        } catch (RuntimeException e) {
          System.err.println("[padre] el receptor ha fallado: " + e);
        }
        if (p.ultima()) return;
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
