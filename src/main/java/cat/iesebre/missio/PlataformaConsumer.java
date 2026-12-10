package cat.iesebre.missio;

import static cat.iesebre.missio.Protocolo.Tipo.*;

import cat.iesebre.missio.Protocolo.Mensaje;
import cat.iesebre.missio.Protocolo.Tipo;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * PROCESO HIJO = una PLATAFORMA (el consumidor). Lo lanza el padre (MotorConcurrent) con
 * ProcessBuilder. Sin JavaFX: no abre ninguna ventana.
 *
 * <ul>
 *   <li>stdin → órdenes del padre (PREPARA, ENCEN, ...).
 *   <li>stdout → respuestas al padre. SOLO mensajes del protocolo.
 *   <li>stderr → logs y diagnósticos (el padre los drena aparte).
 * </ul>
 *
 * Uso: java cat.iesebre.missio.PlataformaConsumer &lt;plataforma&gt; &lt;sesion&gt;
 *
 * <p>Hilos del hijo: main (lee órdenes), un Preparador por misión, un hilo por cohete (Cohete) y
 * un Coordinador-join al final de cada ronda.
 */
public final class PlataformaConsumer implements Cohete.Canal {

  /** Índice 0-based de esta plataforma (P1 = 0). */
  private final int plataforma;

  /**
   * Sesión del padre. Las órdenes de una sesión ANTERIOR se ignoran; con una orden de una sesión
   * NUEVA (tras reinicia() en reposo) el hijo pasa a esa sesión: así el padre reutiliza los hijos
   * sanos. volatile: la escribe main y la leen los demás hilos al enviar.
   */
  private volatile long sesion;

  /** Canal hacia el padre. Lo comparten TODOS los hilos del hijo → solo se usa en envia(). */
  private final PrintWriter salida =
      new PrintWriter(new OutputStreamWriter(System.out, StandardCharsets.UTF_8));

  /** Contador de peticiones DEMANA_MISSIO (identifica cada petición). */
  private long ultimaPeticion = 0;

  // ---- Estado COMPARTIDO entre main, el preparador y los cohetes → solo con synchronized ----

  /** ID de la misión que se está preparando ahora (null = ninguna). */
  private String misionPreparando = null;

  /** Hilo que está preparando esa misión (null = ninguno). */
  private Thread hiloPreparador = null;

  /** Cohetes creados que esperan en su puerta (ENCEN o CANCELLA). Clave: ID de misión. */
  private final Map<String, Cohete> cohetesEsperando = new HashMap<>();

  /** Tokens de ENCEN ya usados: un token repetido no puede encender otro cohete. */
  private final Set<String> tokensUsados = new HashSet<>();

  /** Todos los hilos de cohete creados en esta ronda. Se recogen con join() al final. */
  private final List<Thread> hilosRonda = new ArrayList<>();

  /** Puntos de control de las pruebas (RETEN). Clave "mision/fase". Solo con synchronized. */
  private final Map<String, CountDownLatch> puntosControl = new HashMap<>();

  /** true cuando el hijo está cerrando: ya no se piden más misiones. */
  private volatile boolean cerrando = false;

  private PlataformaConsumer(int plataforma, long sesion) {
    this.plataforma = plataforma;
    this.sesion = sesion;
  }

  // =====================================================================================
  // MAIN
  // =====================================================================================

  public static void main(String[] args) {
    // 1. Validar argumentos. Si son incorrectos: error por stderr y código de salida != 0.
    if (args.length != 2) {
      System.err.println("Uso: PlataformaConsumer <plataforma> <sesion>");
      System.exit(2);
    }
    int plataforma;
    long sesion;
    try {
      plataforma = Integer.parseInt(args[0]);
      sesion = Long.parseLong(args[1]);
      if (plataforma < 0 || sesion < 0) throw new NumberFormatException("negativo");
    } catch (NumberFormatException e) {
      System.err.println("Argumentos inválidos: " + e.getMessage());
      System.exit(2);
      return; // el compilador no sabe que exit no retorna
    }

    new PlataformaConsumer(plataforma, sesion).ejecuta();
  }

  // =====================================================================================
  // BUCLE PRINCIPAL: RECEPTOR DE ÓRDENES
  // =====================================================================================

  private void ejecuta() {
    log("arrancada, pid " + ProcessHandle.current().pid());

    // 2. Anunciarse y pedir la primera misión.
    envia(DISPONIBLE, Protocolo.SIN_MISION, ProcessHandle.current().pid());
    pideMision();

    // 3. Leer órdenes línea a línea. readLine() BLOQUEA hasta que llega una línea;
    //    devuelve null cuando el padre cierra el pipe (o muere) → fin.
    try (BufferedReader entrada =
        new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
      String linea;
      while ((linea = entrada.readLine()) != null) {
        if (!procesa(linea)) break; // false = hay que terminar (TANCA)
      }
    } catch (IOException e) {
      log("error leyendo stdin: " + e.getMessage());
    }

    // 4. TANCA (o el padre ha cerrado el pipe): cancelar lo no encendido, join y salir.
    //    Aquí el join lo hace main: ya no hay que escuchar más órdenes.
    cerrando = true;
    boolean ok = recogeHilos(cierraRonda(true));
    log("finalizada");
    System.exit(ok ? 0 : 1); // si algún hilo no ha acabado, exit lo termina igualmente
  }

  /** Procesa una línea recibida. Devuelve false si el hijo debe terminar. */
  private boolean procesa(String linea) {
    // a) Analizar. Una línea mal formada NO mata al hijo: se registra y se descarta.
    Mensaje m;
    try {
      m = Protocolo.analiza(linea);
    } catch (IllegalArgumentException e) {
      log("línea descartada (" + e.getMessage() + "): " + linea);
      return true;
    }

    // b) Validar origen: solo órdenes, de mi plataforma y de mi sesión.
    if (!m.tipo().orden) {
      log("descartado, no es una orden: " + m);
      return true;
    }
    if (m.plataforma() != plataforma || m.sesion() < sesion) {
      log("descartado, otra plataforma o sesión anterior: " + m);
      return true;
    }
    if (m.sesion() > sesion) {
      log("nueva sesión " + m.sesion() + " (antes " + sesion + ")");
      sesion = m.sesion();
    }

    // c) Atender la orden. Cada caso debe ser RÁPIDO: main tiene que volver a escuchar.
    log("recibido " + m);
    switch (m.tipo()) {
      case PREPARA -> prepara(m);
      case ENCEN -> enciende(m);
      case CANCELLA -> cancela(m.mision());
      case DRENA -> iniciaCoordinador(false);
      case ATURA_LOT -> iniciaCoordinador(true);
      case RETEN -> reten(m);
      case LIBERA -> libera(m);
      case TANCA -> {
        return false; // el cierre se hace al salir del bucle, en ejecuta()
      }
      default -> {
        // Las respuestas ya se han descartado en b)
      }
    }
    return true;
  }

  // =====================================================================================
  // PREPARACIÓN (hilo preparador)
  // =====================================================================================

  /**
   * Orden PREPARA (la ejecuta main). Valida y lanza el hilo preparador. NO espera: retorna
   * enseguida para que main pueda seguir leyendo (por ejemplo, un CANCELLA).
   */
  private synchronized void prepara(Mensaje m) {
    String id = m.mision();
    if (!m.tieneMision()) {
      envia(ERROR, Protocolo.SIN_MISION, "PREPARA sin misión");
      return;
    }
    // La plataforma está ocupada si prepara una misión o tiene un cohete esperando ENCEN.
    if (misionPreparando != null || !cohetesEsperando.isEmpty()) {
      envia(ERROR, id, "plataforma ocupada");
      return;
    }
    long preparacionMs;
    long lanzamientoMs;
    try {
      preparacionMs = m.extraLargo(0);
      lanzamientoMs = m.extraLargo(1);
    } catch (NumberFormatException e) {
      envia(ERROR, id, "tiempo no numérico");
      return;
    }
    if (preparacionMs < 0 || lanzamientoMs < 0) {
      envia(ERROR, id, "tiempo negativo");
      return;
    }

    // Registrar el estado ANTES de start(): así el preparador ya lo encuentra hecho.
    misionPreparando = id;
    hiloPreparador =
        new Thread(() -> preparaMision(id, preparacionMs, lanzamientoMs), "Preparador-" + id);
    hiloPreparador.start();
  }

  /** Cuerpo del hilo preparador: espera por tramos enviando el progreso. */
  private void preparaMision(String id, long preparacionMs, long lanzamientoMs) {
    boolean cancelada = false;
    try {
      for (int pct = 0; pct < 100; pct += 10) {
        if (pct == 50) puntoControl(id, Protocolo.FASE_PREP); // solo en pruebas
        envia(PROGRES_PREPARACIO, id, pct);
        // 1/10 del tiempo (en nanos: también vale si < 10 ms). Aquí llega la interrupción de CANCELLA.
        TimeUnit.NANOSECONDS.sleep(preparacionMs * 100_000);
      }
    } catch (InterruptedException e) {
      cancelada = true;
    }

    // Final ATÓMICO (mismo lock que cancela): o la cancelación llegó antes y la vemos,
    // o llega después y cancela() ya no encuentra la misión. Nunca las dos cosas a medias.
    synchronized (this) {
      cancelada = cancelada || Thread.interrupted();
      misionPreparando = null;
      hiloPreparador = null;
      if (cancelada) {
        envia(CANCEL_LADA, id);
        pideMision(); // la plataforma vuelve a estar libre
      } else {
        envia(PROGRES_PREPARACIO, id, 100);
        envia(PREPARADA, id);
        lanzaCohete(id, lanzamientoMs); // FORK del cohete
      }
    }
  }

  /**
   * Orden CANCELLA (la ejecuta main). Dos casos:
   *
   * <ul>
   *   <li>La misión se está preparando → se interrumpe al preparador.
   *   <li>El cohete espera en su puerta → se le abre la puerta marcado como cancelado.
   * </ul>
   *
   * Si ya ha recibido ENCEN, ya no está en cohetesEsperando → se ignora (punto de no retorno).
   */
  private synchronized void cancela(String id) {
    if (id.equals(misionPreparando)) {
      hiloPreparador.interrupt(); // el preparador responderá CANCEL_LADA
      return;
    }
    Cohete cohete = cohetesEsperando.remove(id);
    if (cohete != null) {
      cohete.cancela(); // el cohete responderá CANCEL_LADA
    } else {
      log("CANCELLA ignorado, " + id + " no se puede cancelar");
    }
  }

  // =====================================================================================
  // COHETES (un hilo por cohete)
  // =====================================================================================

  /**
   * FORK: crea el hilo del cohete y lo arranca con start(). NO se hace join aquí: el cohete vive
   * por su cuenta y el join se hará al final de la ronda.
   */
  private synchronized void lanzaCohete(String id, long lanzamientoMs) {
    Cohete cohete = new Cohete(id, lanzamientoMs, this);
    Thread hilo = new Thread(cohete, "Cohete-" + id);
    try {
      hilo.start();
    } catch (OutOfMemoryError e) {
      // No se ha podido crear el hilo: el padre debe devolver la reserva.
      envia(ERROR, id, "no se ha podido crear el hilo del cohete");
      pideMision();
      return;
    }
    cohetesEsperando.put(id, cohete);
    hilosRonda.add(hilo);
  }

  /**
   * Orden ENCEN (la ejecuta main). Abre la puerta del cohete. Se ignora si el token ya se usó o
   * si esa misión no tiene un cohete esperando (así nunca se enciende dos veces).
   */
  private synchronized void enciende(Mensaje m) {
    String id = m.mision();
    String token = m.extra(0);
    if (tokensUsados.contains(token)) {
      log("ENCEN ignorado, token repetido: " + token);
      return;
    }
    Cohete cohete = cohetesEsperando.remove(id);
    if (cohete == null) {
      log("ENCEN ignorado, ningún cohete esperando para " + id);
      return;
    }
    tokensUsados.add(token);
    cohete.enciende();
    pideMision(); // la plataforma queda libre mientras el cohete vuela
  }

  // =====================================================================================
  // JOIN (recoger los hilos al final de la ronda)
  // =====================================================================================

  /** Tiempo máximo total que se espera a los hilos de una ronda. */
  private static final long TIMEOUT_JOIN_MS = 60_000;

  /** Margen extra que se da a los hilos interrumpidos por superar el timeout. */
  private static final long MARGEN_INTERRUPCION_MS = 2_000;

  /**
   * DRENA y ATURA_LOT (los ejecuta main). Cierra la ronda y lanza un hilo COORDINADOR que hace
   * los join. Así main sigue escuchando órdenes mientras los cohetes terminan.
   */
  private void iniciaCoordinador(boolean cancelaNoEncendidos) {
    List<Thread> hilos = cierraRonda(cancelaNoEncendidos);
    new Thread(() -> recogeHilos(hilos), "Coordinador-join").start();
  }

  /**
   * Cierra la ronda: devuelve los hilos que hay que recoger y vacía hilosRonda (lo que se cree
   * después pertenece a la ronda siguiente). Si cancelaNoEncendidos, además cancela la
   * preparación en curso y los cohetes que esperan ENCEN. Los que ya vuelan no se tocan.
   */
  private synchronized List<Thread> cierraRonda(boolean cancelaNoEncendidos) {
    List<Thread> hilos = new ArrayList<>(hilosRonda);
    hilosRonda.clear();
    if (cancelaNoEncendidos) {
      if (hiloPreparador != null) {
        hiloPreparador.interrupt();
        hilos.add(hiloPreparador); // también se espera: tiene que enviar CANCEL_LADA
      }
      for (Cohete cohete : cohetesEsperando.values()) cohete.cancela();
      cohetesEsperando.clear();
      liberaTodos(); // un cohete retenido por una prueba no puede bloquear el cierre
    }
    return hilos;
  }

  // =====================================================================================
  // PUNTOS DE CONTROL (solo pruebas): el PADRE los coordina por IPC
  // =====================================================================================

  /** RETEN: la próxima vez que esa misión llegue a esa fase, su hilo se parará. */
  private synchronized void reten(Mensaje m) {
    puntosControl.putIfAbsent(m.mision() + "/" + m.extra(0), new CountDownLatch(1));
  }

  /** LIBERA: abre el punto de control. */
  private synchronized void libera(Mensaje m) {
    CountDownLatch l = puntosControl.remove(m.mision() + "/" + m.extra(0));
    if (l != null) l.countDown();
  }

  private synchronized void liberaTodos() {
    for (CountDownLatch l : puntosControl.values()) l.countDown();
    puntosControl.clear();
  }

  /**
   * Lo llaman el preparador y el cohete al 50%. Si hay un RETEN para ellos, avisan RETENIDO y
   * esperan a LIBERA. La espera es FUERA del monitor: main tiene que poder procesar LIBERA.
   */
  @Override
  public void puntoControl(String mision, String fase) throws InterruptedException {
    CountDownLatch l;
    synchronized (this) {
      l = puntosControl.get(mision + "/" + fase);
    }
    if (l == null) return;
    envia(RETENIDO, mision, fase);
    l.await();
  }

  /**
   * JOIN con timeout de todos los hilos. Si todos terminan envía JOIN_COMPLET y devuelve true.
   *
   * <p>NO es synchronized: join() puede esperar mucho rato y, con el lock cogido, main no podría
   * atender órdenes ni los cohetes podrían enviar mensajes (se bloquearían todos).
   */
  private boolean recogeHilos(List<Thread> hilos) {
    long limite = System.currentTimeMillis() + TIMEOUT_JOIN_MS;
    try {
      for (Thread hilo : hilos) {
        long queda = limite - System.currentTimeMillis();
        if (queda > 0) hilo.join(queda); // ¡ojo! join(0) significaría "esperar para siempre"
      }
      // Escalado: a los que siguen vivos se les interrumpe y se espera un poco más.
      List<Thread> vivos = hilos.stream().filter(Thread::isAlive).toList();
      for (Thread hilo : vivos) {
        log("timeout de join, interrumpo " + hilo.getName());
        hilo.interrupt();
      }
      for (Thread hilo : vivos) hilo.join(MARGEN_INTERRUPCION_MS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }

    long vivos = hilos.stream().filter(Thread::isAlive).count();
    if (vivos > 0) {
      envia(ERROR, Protocolo.SIN_MISION, vivos + " hilos no han terminado");
      return false;
    }
    envia(JOIN_COMPLET, Protocolo.SIN_MISION, hilos.size());
    return true;
  }

  // =====================================================================================
  // ENVÍO AL PADRE (Cohete.Canal)
  // =====================================================================================

  /** Pide una misión al padre con un ID de petición nuevo. */
  @Override
  public synchronized void pideMision() {
    if (cerrando) return; // cerrando: no tiene sentido pedir más trabajo
    ultimaPeticion++;
    envia(DEMANA_MISSIO, Protocolo.SIN_MISION, ultimaPeticion);
  }

  /**
   * Envía UNA línea completa al padre y hace flush.
   *
   * <p>synchronized: varios hilos (cohetes) escriben a la vez en el mismo stdout. Sin exclusión
   * mutua, dos líneas podrían mezclarse a medias. Sin flush, la línea se quedaría en el buffer y
   * el padre no la recibiría.
   */
  @Override
  public synchronized void envia(Tipo tipo, String mision, Object... extras) {
    Mensaje m = Protocolo.crea(tipo, sesion, plataforma, mision, extras);
    salida.write(m.formatea());
    salida.write('\n'); // '\n' explícito: igual en Linux y Windows
    salida.flush();
  }

  /** Diagnóstico por stderr (NUNCA por stdout: el padre lo leería como mensaje). */
  private void log(String texto) {
    if (Boolean.getBoolean("missio.silencio")) return; // modo banco de medidas
    System.err.println("[P" + (plataforma + 1) + "] " + texto);
  }
}
