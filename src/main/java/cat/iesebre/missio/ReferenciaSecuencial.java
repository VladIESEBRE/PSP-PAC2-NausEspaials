package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * REFERENCIA SECUENCIAL de consola: las mismas misiones y las mismas dos etapas (preparación y
 * lanzamiento) que el motor concurrente, pero de una en una, en un solo hilo y sin procesos.
 *
 * <p>Sirve para comparar resultados (T1) y tiempos (mediciones). Uso:
 *
 * <pre>
 * java -cp target/classes cat.iesebre.missio.ReferenciaSecuencial [misiones] [escala]
 *   misiones: nº de misiones generadas con la semilla 4902026 (20 por defecto)
 *   escala:   multiplica las duraciones (1 = reales, 0.1 = cortas, 0 = sin retardo)
 * </pre>
 */
public final class ReferenciaSecuencial {
  private ReferenciaSecuencial() {}

  /** Semilla fija del enunciado: mismas misiones y mismos tiempos en todas las comparaciones. */
  public static final long SEMILLA = 4902026;

  /**
   * Resultado de una ejecución.
   *
   * @param lanzadas IDs de las misiones LLANCADA, en orden
   * @param sinRecursos IDs que no se han podido preparar por falta de combustible o equipos
   * @param disponible combustible libre al final
   * @param consumido combustible gastado (suma de las misiones encendidas)
   * @param nanos tiempo total medido con System.nanoTime
   */
  public record Resultado(
      List<String> lanzadas, List<String> sinRecursos, int disponible, int consumido, long nanos) {}

  /**
   * Ejecuta el lote en orden FIFO: para cada misión reserva, prepara, enciende (consume) y vuela.
   * Si a una misión le falta combustible, como no hay reposición, ella y las siguientes se quedan
   * sin lanzar (FIFO estricto, igual que la cola del motor).
   *
   * @param registro recibe una línea por cada paso (puede ser s -> {} para no registrar nada)
   */
  public static Resultado ejecuta(
      List<Missio> lote, int combustible, int equipos, Consumer<String> registro)
      throws InterruptedException {
    long inicio = System.nanoTime();
    int disponible = combustible, consumido = 0;
    List<String> lanzadas = new ArrayList<>();
    List<String> sinRecursos = new ArrayList<>();

    for (Missio m : lote) {
      if (!sinRecursos.isEmpty() || m.combustible() > disponible || m.equips() > equipos) {
        sinRecursos.add(m.id());
        continue;
      }
      // Etapa 1: preparación con el combustible reservado.
      disponible -= m.combustible();
      registro.accept("PREPARA " + m.id() + " (" + m.preparacioMs() + " ms)");
      Thread.sleep(m.preparacioMs());

      // Encendido: lo reservado pasa a consumido.
      consumido += m.combustible();
      registro.accept("ENCEN " + m.id());

      // Etapa 2: lanzamiento.
      Thread.sleep(m.llancamentMs());
      lanzadas.add(m.id());
      registro.accept("FINAL " + m.id());
    }
    return new Resultado(lanzadas, sinRecursos, disponible, consumido, System.nanoTime() - inicio);
  }

  /**
   * Copia del lote con las duraciones multiplicadas por escala (mínimo 1 ms, porque Missio no
   * acepta 0). Escala 0 = variante "sin retardo".
   */
  public static List<Missio> escala(List<Missio> lote, double escala) {
    List<Missio> copia = new ArrayList<>();
    for (Missio m : lote)
      copia.add(
          new Missio(
              m.id(),
              m.combustible(),
              m.equips(),
              Math.max(1, (int) Math.round(m.preparacioMs() * escala)),
              Math.max(1, (int) Math.round(m.llancamentMs() * escala))));
    return List.copyOf(copia);
  }

  /** Lote de n misiones con la semilla fija (las mismas que MotorDemo: M-01, M-02...). */
  public static List<Missio> lote(int n) {
    return MotorDemo.genera(n, SEMILLA);
  }

  public static void main(String[] args) throws InterruptedException {
    int n = args.length > 0 ? Integer.parseInt(args[0]) : 20;
    double escala = args.length > 1 ? Double.parseDouble(args[1]) : 1.0;
    List<Missio> lote = escala(lote(n), escala);
    int combustible = Math.max(100, lote.stream().mapToInt(Missio::combustible).sum());

    System.out.println(
        "Referencia secuencial · " + n + " misiones · semilla " + SEMILLA + " · escala " + escala);
    Resultado r = ejecuta(lote, combustible, 3, System.out::println);
    System.out.printf(
        "Lanzadas: %d · sin recursos: %d · consumido: %d · disponible: %d · %.2f s%n",
        r.lanzadas().size(), r.sinRecursos().size(), r.consumido(), r.disponible(), r.nanos() / 1e9);
  }
}
