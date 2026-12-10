package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * T8 (Fase 6): estrés sin GUI. 1.000 misiones de la semilla 4902026, 10 repeticiones, con 1, 2 y
 * 4 plataformas y el límite global de cohetes fijo (2). Duraciones cortas (1 ms por fase) y
 * recursos suficientes. Se comprueban I1–I6 en CADA snapshot y al final de cada repetición.
 *
 * <p>Incluye ampliación de equipos y reposición de combustible con reservas activas durante la
 * ejecución, y la validación del intervalo aleatorio del generador.
 */
class EstresTest {

  static final int MISIONES = 1000;
  static final int REPETICIONES = 10;

  private static String silencioAnterior;

  @BeforeAll
  static void silencio() {
    silencioAnterior = System.getProperty("missio.silencio");
    System.setProperty("missio.silencio", "true"); // miles de líneas de log no aportan nada
  }

  @AfterAll
  static void restaura() {
    if (silencioAnterior == null) System.clearProperty("missio.silencio");
    else System.setProperty("missio.silencio", silencioAnterior);
  }

  // =====================================================================================
  // INTERVALO ALEATORIO
  // =====================================================================================

  @Test
  void elGeneradorRespetaElIntervaloYEsReproducible() {
    List<Missio> lote = ReferenciaSecuencial.lote(MISIONES);
    assertEquals(MISIONES, lote.size());
    assertEquals(lote, ReferenciaSecuencial.lote(MISIONES), "misma semilla → mismo lote");
    assertEquals(MISIONES, lote.stream().map(Missio::id).distinct().count(), "IDs únicos");
    for (Missio m : lote) {
      assertTrue(m.combustible() >= 1 && m.combustible() <= 5, "combustible 1–5: " + m);
      assertTrue(m.equips() >= 1 && m.equips() <= 2, "equipos 1–2: " + m);
      assertTrue(m.preparacioMs() >= 1200 && m.preparacioMs() <= 2999, "preparación: " + m);
      assertEquals(1800, m.llancamentMs(), "lanzamiento: " + m);
    }
    // Con 1.000 muestras aparecen los extremos de cada intervalo.
    assertEquals(1, lote.stream().mapToInt(Missio::combustible).min().orElseThrow());
    assertEquals(5, lote.stream().mapToInt(Missio::combustible).max().orElseThrow());
    assertEquals(2, lote.stream().mapToInt(Missio::equips).max().orElseThrow());
    // La escala conserva todo menos las duraciones (mínimo 1 ms).
    List<Missio> corto = ReferenciaSecuencial.escala(lote, 0);
    for (int i = 0; i < MISIONES; i++) {
      assertEquals(lote.get(i).id(), corto.get(i).id());
      assertEquals(lote.get(i).combustible(), corto.get(i).combustible());
      assertEquals(1, corto.get(i).preparacioMs());
    }
  }

  // =====================================================================================
  // 1.000 MISIONES × 10 REPETICIONES × 1, 2, 4 PLATAFORMAS
  // =====================================================================================

  @ParameterizedTest(name = "{0} plataforma(s)")
  @ValueSource(ints = {1, 2, 4})
  @Timeout(600)
  void milMisionesDiezRepeticiones(int plataformas) throws Exception {
    List<Missio> lote = ReferenciaSecuencial.escala(ReferenciaSecuencial.lote(MISIONES), 0);
    int combustible = BancoMedidas.combustibleNecesario(lote);
    Map<String, Missio> porId = new HashMap<>();
    for (Missio m : lote) porId.put(m.id(), m);
    int reposicionesConReservas = 0;

    try (MotorConcurrent motor = new MotorConcurrent(true, plataformas)) {
      motor.reinicia(); // sin las 20 misiones iniciales
      motor.inicia(); // arranca los procesos antes de medir
      assertTrue(motor.esperaPlataformasListas(plataformas, 30_000), "plataformas listas");
      List<Long> pids = motor.pidsListas();

      for (int rep = 1; rep <= REPETICIONES; rep++) {
        motor.reinicia(); // nueva sesión, mismos hijos
        motor.reompleCombustible(combustible / 2); // la otra mitad, durante la ejecución
        int eventos0 = motor.eventos().size();
        int hilos0 = motor.registroHilos().size();

        ConcurrentLinkedQueue<String> fallos = new ConcurrentLinkedQueue<>();
        Map<String, Estat> terminales = new ConcurrentHashMap<>();
        AtomicInteger reservaAlReponer = new AtomicInteger(-1);
        final int r = rep;
        final long sesion = motor.estado().sessio();

        BancoMedidas.Ejecucion e =
            BancoMedidas.ejecutaMixto(
                motor,
                lote,
                s -> {
                  // Solo los snapshots de esta repetición (puede quedar alguno de la anterior).
                  if (s.sessio() == sesion) compruebaSnapshot(s, plataformas, terminales, fallos);
                },
                trozo -> {
                  // Ampliación de equipos durante la ejecución (solo la 1.ª vez: 3 → 8).
                  if (r == 1 && trozo == 1) motor.afegeixEquips(5);
                  // Reposición con reservas activas: la otra mitad del combustible.
                  if (trozo == 3) {
                    reservaAlReponer.set(motor.estado().reservat());
                    motor.reompleCombustible(combustible - combustible / 2);
                  }
                },
                120_000);

        String rep_ = plataformas + "P rep " + rep + ": ";
        assertEquals(List.of(), List.copyOf(fallos), rep_ + "invariantes en los snapshots");
        if (reservaAlReponer.get() > 0) reposicionesConReservas++;

        Snapshot fin = e.fin();
        // I3: todas terminan una sola vez y como LLANCADA.
        assertEquals(MISIONES, fin.missions().stream()
            .filter(v -> v.estat() == Estat.LLANCADA).count(), rep_ + "todas lanzadas");
        // I4: consumido = suma del combustible de todas las encendidas.
        assertEquals(combustible, fin.consumit(), rep_ + "I4");
        // I5: en reposo no hay reservas ni preparaciones ni cohetes activos.
        assertFalse(fin.enMarxa());
        assertEquals(0, fin.reservat(), rep_ + "I5 reservas");
        assertEquals(fin.equipsTotals(), fin.equipsLliures(), rep_ + "I5 equipos");
        assertEquals(0, fin.cua());
        assertEquals(100 + combustible, fin.inicial() + fin.reposat(), rep_ + "reposición");
        assertEquals(fin.inicial() + fin.reposat(),
            fin.disponible() + fin.reservat() + fin.consumit(), rep_ + "I1 final");

        // I3/I6 por eventos: un ENCEN y un FINAL por misión; los JOIN recogen todos los hilos.
        List<String> ev = motor.eventos().subList(eventos0, motor.eventos().size());
        Set<String> encendidas = new HashSet<>();
        int finales = 0, hilosJoin = 0;
        for (String x : ev) {
          String[] p = x.split(" ");
          if (p[0].equals("ENCEN")) assertTrue(encendidas.add(p[1]), rep_ + "ENCEN repetido " + x);
          if (p[0].equals("FINAL")) finales++;
          if (p[0].equals("JOIN")) hilosJoin += Integer.parseInt(p[2]);
        }
        assertEquals(MISIONES, encendidas.size(), rep_ + "ENCEN");
        assertEquals(MISIONES, finales, rep_ + "FINAL");
        assertEquals(MISIONES, hilosJoin, rep_ + "cada ronda confirma su join (I6)");

        // I6: un Thread propio por cohete, dentro del proceso de su plataforma.
        List<MotorConcurrent.HiloCohete> hilos =
            new ArrayList<>(motor.registroHilos().subList(hilos0, motor.registroHilos().size()));
        assertEquals(MISIONES, hilos.size(), rep_ + "hilos de cohete");
        assertEquals(MISIONES, hilos.stream().map(MotorConcurrent.HiloCohete::nombre)
            .distinct().count(), rep_ + "nombres de hilo distintos");
        for (MotorConcurrent.HiloCohete h : hilos) {
          assertEquals("Cohete-" + h.mision(), h.nombre());
          assertEquals(pids.get(h.plataforma()), h.pid(), rep_ + "el PID es el de su plataforma");
        }
        assertEquals(pids, motor.pidsListas(), rep_ + "reinicia reutiliza los mismos hijos");
      }
      assertTrue(motor.maxCohetesAutorizados() <= MotorConcurrent.LIMITE_COHETES, "límite global");
      assertTrue(reposicionesConReservas > 0, "alguna reposición con reservas activas");

      motor.close();
      assertTrue(motor.esperaCierre(30_000), "cierre limpio");
      for (long pid : pids)
        assertFalse(ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false), "huérfano");
    }
  }

  /** Invariantes que se pueden ver en un snapshot. Se ejecuta en el hilo Publicador. */
  private static void compruebaSnapshot(
      Snapshot s, int plataformas, Map<String, Estat> terminales, ConcurrentLinkedQueue<String> fallos) {
    if (fallos.size() > 20) return; // con unos pocos basta para diagnosticar
    // I1
    if (s.inicial() + s.reposat() != s.disponible() + s.reservat() + s.consumit()
        || s.disponible() < 0 || s.reservat() < 0 || s.consumit() < 0)
      fallos.add("I1: " + s.disponible() + "/" + s.reservat() + "/" + s.consumit());
    if (s.equipsLliures() < 0 || s.equipsLliures() > s.equipsTotals())
      fallos.add("I1 equipos: " + s.equipsLliures() + "/" + s.equipsTotals());
    // I2 e I6
    int[] preparando = new int[plataformas];
    int enVuelo = 0;
    for (VistaMissio v : s.missions()) {
      if (v.estat() == Estat.PREPARANT) {
        if (v.plataforma() < 0 || v.plataforma() >= plataformas) fallos.add("I2 sin plataforma");
        else if (++preparando[v.plataforma()] > 1) fallos.add("I2: 2 preparaciones en P" + (v.plataforma() + 1));
      }
      if (v.estat() == Estat.EN_LLANCAMENT) enVuelo++;
      // I3: un resultado terminal no cambia nunca.
      if (v.estat() == Estat.LLANCADA || v.estat() == Estat.CANCEL_LADA || v.estat() == Estat.FALLIDA) {
        Estat antes = terminales.putIfAbsent(v.id(), v.estat());
        if (antes != null && antes != v.estat()) fallos.add("I3: " + v.id() + " " + antes + "→" + v.estat());
      } else if (terminales.containsKey(v.id())) {
        fallos.add("I3: " + v.id() + " vuelve de terminal a " + v.estat());
      }
    }
    if (enVuelo > MotorConcurrent.LIMITE_COHETES) fallos.add("I6: " + enVuelo + " cohetes en vuelo");
    if (s.cua() > MotorConcurrent.CAPACIDAD_COLA) fallos.add("I6: cola " + s.cua());
  }
}
