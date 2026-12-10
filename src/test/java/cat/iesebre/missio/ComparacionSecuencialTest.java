package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static cat.iesebre.missio.UtilSnapshots.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * T1 (Fase 6): la referencia secuencial y el motor mixto (procesos + hilos) con las mismas 20
 * misiones de la semilla 4902026 y recursos suficientes terminan las mismas misiones, con el
 * mismo consumo y cumpliendo las invariantes.
 */
@Timeout(90)
class ComparacionSecuencialTest {

  @Test
  void mismasMisionesMismoConsumo() throws Exception {
    // Duraciones cortas (10 %) para que la prueba no tarde un minuto.
    List<Missio> lote = ReferenciaSecuencial.escala(ReferenciaSecuencial.lote(20), 0.1);

    // 1. Referencia secuencial: mismo combustible inicial (100) y mismos equipos (3).
    ReferenciaSecuencial.Resultado sec = ReferenciaSecuencial.ejecuta(lote, 100, 3, s -> {});
    assertTrue(sec.sinRecursos().isEmpty(), "recursos suficientes en la referencia");

    // 2. Motor mixto con el mismo lote.
    UtilSnapshots util = new UtilSnapshots();
    Snapshot fin;
    long nanos;
    try (MotorConcurrent motor = new MotorConcurrent()) {
      motor.reinicia(); // sesión vacía: solo el lote de la prueba
      motor.observa(util);
      motor.afegeixMissions(lote);
      long inicio = System.nanoTime();
      motor.inicia();
      fin = util.espera("reposo con todo lanzado",
          s -> !s.enMarxa() && cuenta(s, Estat.LLANCADA) == 20, 60);
      nanos = System.nanoTime() - inicio;
    }

    // Mismos IDs finalizados.
    Set<String> concurrentes =
        fin.missions().stream()
            .filter(v -> v.estat() == Estat.LLANCADA)
            .map(VistaMissio::id)
            .collect(Collectors.toCollection(TreeSet::new));
    assertEquals(new TreeSet<>(sec.lanzadas()), concurrentes, "mismas misiones lanzadas");

    // Mismo consumo y mismo combustible restante.
    assertEquals(sec.consumido(), fin.consumit(), "mismo consumo");
    assertEquals(sec.disponible(), fin.disponible(), "mismo disponible");

    // Invariantes al final (I1 y reposo de I5).
    compruebaI1(fin);
    assertEquals(0, fin.reservat(), "I5: sin reservas en reposo");
    assertEquals(fin.equipsTotals(), fin.equipsLliures(), "I1/I5: todos los equipos libres");
    assertEquals(0, fin.cua(), "cola vacía");

    System.out.printf(
        "T1 · secuencial %.2f s · mixto %.2f s%n", sec.nanos() / 1e9, nanos / 1e9);
  }
}
