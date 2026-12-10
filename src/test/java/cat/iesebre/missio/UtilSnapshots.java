package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Ayudas comunes de las pruebas. Se registra como receptor del motor (motor.observa(util)) y
 * guarda los snapshots que publica el hilo Publicador para que la prueba los vaya sacando.
 */
final class UtilSnapshots implements Consumer<Snapshot> {

  private final BlockingQueue<Snapshot> recibidos = new LinkedBlockingQueue<>();

  /**
   * Último snapshot ya sacado de la cola. Se vuelve a mirar al empezar cada espera: si el estado
   * ya cumple la condición y el sistema está quieto, no llegará ningún snapshot nuevo.
   */
  private Snapshot ultimo;

  @Override
  public void accept(Snapshot s) {
    recibidos.add(s);
  }

  /** Espera un snapshot que cumpla la condición (sin espera activa, como máximo segundos). */
  Snapshot espera(String que, Predicate<Snapshot> condicion, int segundos)
      throws InterruptedException {
    if (ultimo != null && recibidos.isEmpty() && condicion.test(ultimo)) return ultimo;
    long limite = System.nanoTime() + TimeUnit.SECONDS.toNanos(segundos);
    while (true) {
      long queda = limite - System.nanoTime();
      Snapshot s = recibidos.poll(Math.max(queda, 0), TimeUnit.NANOSECONDS);
      if (s == null) return fail("No se ha llegado a: " + que);
      ultimo = s;
      if (condicion.test(s)) return s;
    }
  }

  Snapshot espera(String que, Predicate<Snapshot> condicion) throws InterruptedException {
    return espera(que, condicion, 10);
  }

  /** Vista de la misión; si aún no existe en ese snapshot, una vista "vacía" (estat null). */
  static VistaMissio vista(Snapshot s, String id) {
    return s.missions().stream()
        .filter(v -> v.id().equals(id))
        .findFirst()
        .orElse(new VistaMissio(id, null, -1, 0, ""));
  }

  /** Nº de misiones en un estado. */
  static long cuenta(Snapshot s, Estat e) {
    return s.missions().stream().filter(v -> v.estat() == e).count();
  }

  /** Lote de n misiones prefijo-1, prefijo-2... */
  static List<Missio> lote(String prefijo, int n, int combustible, int prepMs, int lanzMs) {
    List<Missio> l = new ArrayList<>();
    for (int i = 1; i <= n; i++)
      l.add(new Missio(prefijo + "-" + i, combustible, 1, prepMs, lanzMs));
    return l;
  }

  /** Invariante I1: inicial + repuesto = disponible + reservado + consumido, todo ≥ 0. */
  static void compruebaI1(Snapshot s) {
    assertEquals(s.inicial() + s.reposat(), s.disponible() + s.reservat() + s.consumit(), "I1");
    assertTrue(s.disponible() >= 0 && s.reservat() >= 0 && s.consumit() >= 0, "I1 no negativos");
  }
}
