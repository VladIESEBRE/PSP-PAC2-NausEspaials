package cat.iesebre.missio;

import cat.iesebre.missio.Protocolo.Mensaje;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * CONEXIÓN del padre con UN proceso hijo (una plataforma).
 *
 * <p>Lanza el proceso con ProcessBuilder y crea 3 hilos, uno por tubería:
 *
 * <ul>
 *   <li><b>Escritor</b>: saca órdenes de una cola limitada y las escribe en el stdin del hijo.
 *   <li><b>Lector</b>: lee el stdout del hijo línea a línea y entrega cada mensaje al receptor.
 *   <li><b>Stderr</b>: lee los logs del hijo y los copia al stderr del padre (drenar).
 * </ul>
 *
 * No sabe nada de misiones ni de recursos: eso lo decide MotorConcurrent.
 */
final class ConexionPlataforma {

  /** Máximo de órdenes esperando a ser escritas. Si se llena, el hijo no lee → está roto. */
  private static final int CAPACIDAD_ORDENES = 256;

  /** "Píldora venenosa": al sacarla de la cola, el escritor cierra el stdin y termina. */
  private static final String FIN = new String("<FIN>"); // se compara con ==, no con equals

  private final int plataforma;
  private final Process proceso;
  private final Consumer<Mensaje> receptor;
  private final Runnable alMorir;

  /** Órdenes pendientes de escribir. Cola LIMITADA: offer() nunca bloquea. */
  private final BlockingQueue<String> ordenes = new ArrayBlockingQueue<>(CAPACIDAD_ORDENES);

  /** true cuando ya no se aceptan más órdenes (stdin cerrado o hijo muerto). */
  private volatile boolean cerrada = false;

  private ConexionPlataforma(
      int plataforma, Process proceso, Consumer<Mensaje> receptor, Runnable alMorir) {
    this.plataforma = plataforma;
    this.proceso = proceso;
    this.receptor = receptor;
    this.alMorir = alMorir;
  }

  // =====================================================================================
  // ARRANQUE
  // =====================================================================================

  /**
   * Lanza el proceso hijo y sus 3 hilos.
   *
   * @param plataforma índice 0-based de la plataforma
   * @param sesion sesión actual del padre
   * @param receptor recibe cada mensaje válido del hijo (se llama desde el hilo Lector)
   * @param alMorir se llama UNA vez cuando el stdout del hijo se cierra (ha terminado o muerto)
   * @throws IOException si no se puede lanzar el proceso
   */
  static ConexionPlataforma arranca(
      int plataforma, long sesion, Consumer<Mensaje> receptor, Runnable alMorir)
      throws IOException {
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    ProcessBuilder pb =
        new ProcessBuilder(
            java,
            "-Dmissio.silencio=" + MotorConcurrent.silencio(), // el hijo hereda el modo
            "-cp",
            classpathDelHijo(),
            PlataformaConsumer.class.getName(),
            String.valueOf(plataforma),
            String.valueOf(sesion));
    Process proceso = pb.start(); // ← aquí nace el proceso hijo

    ConexionPlataforma c = new ConexionPlataforma(plataforma, proceso, receptor, alMorir);
    c.hiloDemonio(c::escribe, "Escritor-P" + (plataforma + 1)).start();
    c.hiloDemonio(c::lee, "Lector-P" + (plataforma + 1)).start();
    c.hiloDemonio(c::drenaStderr, "Stderr-P" + (plataforma + 1)).start();
    return c;
  }

  /**
   * Carpeta (o jar) donde están las clases compiladas del proyecto. Se calcula a partir de la
   * propia clase PlataformaConsumer: así funciona igual con Maven, con el IDE o con las pruebas.
   * toURI() es importante: la ruta tiene espacios ("Serveis i Processos") y la URL los codifica
   * como %20.
   */
  static String classpathDelHijo() {
    try {
      return Path.of(
              PlataformaConsumer.class.getProtectionDomain().getCodeSource().getLocation().toURI())
          .toString();
    } catch (URISyntaxException | NullPointerException e) {
      return System.getProperty("java.class.path"); // plan B
    }
  }

  /**
   * Hilos daemon: no impiden que la JVM termine. El cierre ordenado lo garantiza el motor
   * (espera los procesos con waitFor), no estos hilos.
   */
  private Thread hiloDemonio(Runnable trabajo, String nombre) {
    Thread t = new Thread(trabajo, nombre);
    t.setDaemon(true);
    return t;
  }

  // =====================================================================================
  // ENVIAR ÓRDENES (padre → hijo)
  // =====================================================================================

  /**
   * Deja la orden en la cola y RETORNA ENSEGUIDA (nunca bloquea: se puede llamar desde JavaFX o
   * con el mutex cogido). La escribe el hilo Escritor, en el mismo orden en que se encolan.
   *
   * @return false si no se ha podido encolar (conexión cerrada o cola llena)
   */
  boolean envia(Mensaje orden) {
    if (cerrada) return false;
    return ordenes.offer(orden.formatea());
  }

  /** Cuerpo del hilo Escritor. */
  private void escribe() {
    try (Writer salida =
        new BufferedWriter(new OutputStreamWriter(proceso.getOutputStream(), StandardCharsets.UTF_8))) {
      while (true) {
        String linea = ordenes.take(); // espera (sin gastar CPU) a que haya una orden
        if (linea == FIN) break;
        salida.write(linea);
        salida.write('\n');
        salida.flush(); // sin flush, la orden se quedaría en el buffer y el hijo no la vería
      }
    } catch (IOException e) {
      log("error escribiendo (¿ha muerto el hijo?): " + e.getMessage());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      cerrada = true;
    }
  }

  /**
   * Después de las órdenes ya encoladas, cierra el stdin del hijo (el hijo verá fin de fichero).
   * Se usa tras enviar TANCA.
   */
  void cierraEntrada() {
    if (cerrada) return;
    cerrada = true;
    ordenes.offer(FIN); // si la cola está llena no cabe: entonces se acabará con destruye()
  }

  // =====================================================================================
  // RECIBIR RESPUESTAS (hijo → padre)
  // =====================================================================================

  /** Cuerpo del hilo Lector: una línea = un mensaje. */
  private void lee() {
    try (BufferedReader entrada =
        new BufferedReader(new InputStreamReader(proceso.getInputStream(), StandardCharsets.UTF_8))) {
      String linea;
      while ((linea = entrada.readLine()) != null) { // null = el hijo ha cerrado stdout
        Mensaje m;
        try {
          m = Protocolo.analiza(linea);
        } catch (IllegalArgumentException e) {
          log("línea descartada (" + e.getMessage() + "): " + linea);
          continue;
        }
        // Validar origen: solo respuestas, y de ESTA plataforma.
        if (m.tipo().orden || m.plataforma() != plataforma) {
          log("descartado, origen inválido: " + m);
          continue;
        }
        receptor.accept(m);
      }
    } catch (IOException e) {
      log("error leyendo: " + e.getMessage());
    }
    // El hijo ya no puede hablar: no se aceptan más órdenes y se avisa al motor.
    cerrada = true;
    ordenes.offer(FIN); // despierta al Escritor si estaba esperando en take()
    alMorir.run();
  }

  /** Cuerpo del hilo Stderr: copia los logs del hijo. Si nadie los leyera, el hijo se bloquearía. */
  private void drenaStderr() {
    try (BufferedReader err =
        new BufferedReader(new InputStreamReader(proceso.getErrorStream(), StandardCharsets.UTF_8))) {
      String linea;
      while ((linea = err.readLine()) != null) System.err.println(linea);
    } catch (IOException e) {
      // el hijo ha terminado: no hay nada más que drenar
    }
  }

  // =====================================================================================
  // FINAL DEL PROCESO (NUNCA desde el hilo JavaFX: estos métodos esperan)
  // =====================================================================================

  /** Espera a que el proceso termine, como máximo ms. @return true si ha terminado. */
  boolean espera(long ms) throws InterruptedException {
    return proceso.waitFor(ms, TimeUnit.MILLISECONDS);
  }

  /**
   * Escalado final: destroy (petición educada, SIGTERM) y, si no basta, destroyForcibly
   * (SIGKILL). Verifica cada paso con waitFor. @return true si el proceso ha terminado.
   */
  boolean destruye() throws InterruptedException {
    if (!proceso.isAlive()) return true;
    proceso.destroy();
    if (proceso.waitFor(2, TimeUnit.SECONDS)) return true;
    log("no responde a destroy, destroyForcibly");
    proceso.destroyForcibly();
    return proceso.waitFor(2, TimeUnit.SECONDS);
  }

  boolean vivo() {
    return proceso.isAlive();
  }

  long pid() {
    return proceso.pid();
  }

  /** Código de salida (solo válido si ya ha terminado). */
  int codigoSalida() {
    return proceso.exitValue();
  }

  int plataforma() {
    return plataforma;
  }

  private void log(String texto) {
    if (MotorConcurrent.silencio()) return;
    System.err.println("[padre·P" + (plataforma + 1) + "] " + texto);
  }
}
