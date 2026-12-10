package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.IntConsumer;

/**
 * BANCO DE MEDIDAS (Fase 6, "Mesures"): referencia secuencial frente al motor mixto con el mismo
 * lote de misiones (semilla 4902026), los mismos recursos, duraciones y registro, sin GUI.
 *
 * <ul>
 *   <li>1, 2 y 4 procesos de plataforma; el límite global de cohetes se mantiene en 2.
 *   <li>2 calentamientos + 5 medidas con System.nanoTime; mediana, misiones/s y aceleración.
 *   <li>Se mide desde la admisión hasta el final de todos los cohetes. Las plataformas se
 *       arrancan ANTES y su coste se informa aparte.
 *   <li>Dos variantes: duraciones cortas (escala) y sin retardo (1 ms, el mínimo de Missio).
 * </ul>
 *
 * <pre>
 * mvn -q compile
 * java -Dmissio.silencio=true -cp target/classes cat.iesebre.missio.BancoMedidas [misiones] [escala]
 * </pre>
 */
public final class BancoMedidas {
  private BancoMedidas() {}

  static final int CALENTAMIENTOS = 2;
  static final int MEDIDAS = 5;

  /** Equipos del banco: suficientes para que 4 plataformas preparen a la vez (misiones de 1–2). */
  static final int EQUIPOS = 8;

  /** Tamaño de cada lote que se entrega al motor (la cola admite 200). */
  static final int TROZO = 100;

  /** Resultado de una ejecución del motor mixto: último snapshot y tiempo medido. */
  record Ejecucion(Snapshot fin, long nanos) {}

  // =====================================================================================
  // EJECUTAR UN LOTE GRANDE EN EL MOTOR MIXTO (lo usa también T8)
  // =====================================================================================

  /**
   * Entrega el lote en trozos de 100 (esperando hueco en la cola, sin sondeo) y espera a que
   * TODAS las misiones sean terminales y el motor quede en reposo.
   *
   * @param comprobador se llama con cada snapshot (en el hilo Publicador): para invariantes
   * @param trasTrozo se llama después de admitir cada trozo (índice 0, 1, 2...): para altas
   *     durante la ejecución
   */
  static Ejecucion ejecutaMixto(
      MotorConcurrent motor,
      List<Missio> lote,
      Consumer<Snapshot> comprobador,
      IntConsumer trasTrozo,
      long timeoutMs)
      throws InterruptedException {
    long sesion = motor.estado().sessio();
    EsperaFin espera = new EsperaFin(sesion, lote.size(), comprobador);
    motor.observa(espera);

    long inicio = System.nanoTime(); // desde la admisión...
    for (int i = 0, trozo = 0; i < lote.size(); i += TROZO, trozo++) {
      List<Missio> parte = lote.subList(i, Math.min(lote.size(), i + TROZO));
      if (!motor.anadeMisionesEsperando(parte, timeoutMs))
        throw new IllegalStateException("La cola no se ha vaciado a tiempo");
      motor.inicia(); // si la ronda anterior ya había terminado, empieza otra
      trasTrozo.accept(trozo);
    }
    Snapshot fin = espera.espera(timeoutMs); // ...hasta el final de todos los cohetes
    return new Ejecucion(fin, System.nanoTime() - inicio);
  }

  /** Receptor que avisa cuando todas las misiones de la sesión han terminado (sin sondeo). */
  private static final class EsperaFin implements Consumer<Snapshot> {
    private final long sesion;
    private final int total;
    private final Consumer<Snapshot> comprobador;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition hecho = lock.newCondition();
    private Snapshot fin;

    EsperaFin(long sesion, int total, Consumer<Snapshot> comprobador) {
      this.sesion = sesion;
      this.total = total;
      this.comprobador = comprobador;
    }

    @Override
    public void accept(Snapshot s) {
      comprobador.accept(s);
      if (s.sessio() != sesion || s.enMarxa()) return;
      long terminales =
          s.missions().stream()
              .filter(v -> v.estat() == Estat.LLANCADA
                  || v.estat() == Estat.CANCEL_LADA
                  || v.estat() == Estat.FALLIDA)
              .count();
      if (terminales < total) return;
      lock.lock();
      try {
        fin = s;
        hecho.signalAll();
      } finally {
        lock.unlock();
      }
    }

    Snapshot espera(long timeoutMs) throws InterruptedException {
      long nanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
      lock.lock();
      try {
        while (fin == null) {
          if (nanos <= 0) throw new IllegalStateException("El lote no ha terminado a tiempo");
          nanos = hecho.awaitNanos(nanos);
        }
        return fin;
      } finally {
        lock.unlock();
      }
    }
  }

  /** Combustible total del lote: se repone lo que falte sobre los 100 iniciales. */
  static int combustibleNecesario(List<Missio> lote) {
    return lote.stream().mapToInt(Missio::combustible).sum();
  }

  // =====================================================================================
  // MEDIDAS
  // =====================================================================================

  public static void main(String[] args) throws Exception {
    int n = args.length > 0 ? Integer.parseInt(args[0]) : 1000;
    double escala = args.length > 1 ? Double.parseDouble(args[1]) : 0.002;

    System.out.printf(
        "JDK %s · %d CPU · %d misiones · semilla %d · %d equipos · límite de cohetes %d%n",
        System.getProperty("java.version"),
        Runtime.getRuntime().availableProcessors(),
        n,
        ReferenciaSecuencial.SEMILLA,
        EQUIPOS,
        MotorConcurrent.LIMITE_COHETES);
    mide("Duraciones cortas (escala " + escala + ")",
        ReferenciaSecuencial.escala(ReferenciaSecuencial.lote(n), escala));
    mide("Sin retardo (1 ms por fase)",
        ReferenciaSecuencial.escala(ReferenciaSecuencial.lote(n), 0));
  }

  private static void mide(String titulo, List<Missio> lote) throws Exception {
    int n = lote.size();
    int combustible = Math.max(100, combustibleNecesario(lote));
    System.out.println();
    System.out.println("== " + titulo);
    System.out.println("| Versión | Arranque plataformas | Mediana | Misiones/s | Aceleración |");
    System.out.println("|---|---|---|---|---|");

    // Referencia secuencial (mismo registro: ninguno).
    long[] sec = new long[MEDIDAS];
    for (int i = 0; i < CALENTAMIENTOS + MEDIDAS; i++) {
      ReferenciaSecuencial.Resultado r =
          ReferenciaSecuencial.ejecuta(lote, combustible, EQUIPOS, s -> {});
      if (r.lanzadas().size() != n) throw new IllegalStateException("Secuencial incompleta");
      if (i >= CALENTAMIENTOS) sec[i - CALENTAMIENTOS] = r.nanos();
    }
    long medSec = mediana(sec);
    fila("Secuencial", "-", medSec, n, medSec);

    for (int plataformas : new int[] {1, 2, 4}) {
      long[] mix = new long[MEDIDAS];
      long arranque;
      try (MotorConcurrent motor = new MotorConcurrent(true, plataformas)) {
        motor.reinicia(); // sin las 20 misiones iniciales
        motor.afegeixEquips(EQUIPOS - 3);
        long t0 = System.nanoTime();
        motor.inicia(); // cola vacía: solo arranca los procesos
        if (!motor.esperaPlataformasListas(plataformas, 30_000))
          throw new IllegalStateException("Las plataformas no arrancan");
        arranque = System.nanoTime() - t0;

        for (int i = 0; i < CALENTAMIENTOS + MEDIDAS; i++) {
          motor.reinicia();
          motor.reompleCombustible(combustible - 100 + 1);
          Ejecucion e = ejecutaMixto(motor, lote, s -> {}, t -> {}, 300_000);
          long lanzadas =
              e.fin().missions().stream().filter(v -> v.estat() == Estat.LLANCADA).count();
          if (lanzadas != n) throw new IllegalStateException("Mixta incompleta: " + lanzadas);
          if (i >= CALENTAMIENTOS) mix[i - CALENTAMIENTOS] = e.nanos();
        }
        motor.close();
        motor.esperaCierre(30_000);
      }
      fila(
          "Mixta · " + plataformas + " plataforma" + (plataformas > 1 ? "s" : ""),
          String.format("%.0f ms", arranque / 1e6),
          mediana(mix),
          n,
          medSec);
    }
  }

  private static void fila(String nombre, String arranque, long mediana, int n, long medSec) {
    System.out.printf(
        "| %s | %s | %.2f s | %.0f | %.2f× |%n",
        nombre, arranque, mediana / 1e9, n / (mediana / 1e9), (double) medSec / mediana);
  }

  static long mediana(long[] valores) {
    long[] copia = valores.clone();
    Arrays.sort(copia);
    int m = copia.length / 2;
    return copia.length % 2 == 1 ? copia[m] : (copia[m - 1] + copia[m]) / 2;
  }
}
