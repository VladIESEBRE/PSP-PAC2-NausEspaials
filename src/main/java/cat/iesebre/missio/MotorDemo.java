package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;

import java.util.*;
import java.util.function.Consumer;

/**
 * Motor de REFERENCIA secuencial. Solo hay UNA misión activa a la vez y no usa procesos
 * ni hilos: el tiempo avanza cuando alguien llama a pas(delta) (el AnimationTimer de SimuladorApp
 * o las pruebas JUnit). Sirve como modelo de lo que debe hacer MotorConcurrent.
 */
public final class MotorDemo implements Motor {

  // =====================================================================================
  // ESTADO DEL MOTOR
  // =====================================================================================

  /** Datos de cada misión (id → Missio). LinkedHashMap mantiene el orden de inserción (FIFO). */
  private final LinkedHashMap<String, Missio> missions = new LinkedHashMap<>();

  /** Estado visible de cada misión (id → VistaMissio: estado, plataforma, % progreso, causa). */
  private final LinkedHashMap<String, VistaMissio> vistes = new LinkedHashMap<>();

  /** Receptor de snapshots (lo registra SimuladorApp con observa). Por defecto no hace nada. */
  private Consumer<Snapshot> sink = s -> {};

  /** Número de sesión: se incrementa en cada reinicia(). */
  private long sessio = 1;

  private int plataformes = 2, // plataformas existentes (máx. 12)
      equipsTotals = 3, // equipos técnicos totales (máx. 100)
      disponible = 100, // combustible libre
      reservat, // combustible reservado por la misión en preparación
      consumit, // combustible ya gastado por misiones que han despegado
      reposat, // combustible añadido con reompleCombustible (acumulado de la sesión)
      temps, // ms transcurridos en la fase actual de la misión activa
      propera; // contador para repartir misiones entre plataformas (round-robin)

  /** Misión en curso (PREPARANT o EN_LLANCAMENT). null si no hay ninguna. Solo UNA a la vez. */
  private Missio activa;

  private boolean enMarxa, // hay una ejecución en curso (inicia() la activa)
      aturant, // se ha pedido parar el lote y se espera a que acabe el cohete en vuelo
      tancat; // close() ya se ha llamado: el motor no acepta más órdenes

  /** Texto resumen para mostrar en la interfaz. */
  private String resum = "Preparat: afegeix missions o inicia";

  // =====================================================================================
  // CONSTRUCTOR
  // =====================================================================================

  /** Crea el motor con las 20 misiones iniciales (semilla fija 4902026), todas en PENDENT. */
  public MotorDemo() {
    for (Missio m : genera(20, 4902026)) {
      missions.put(m.id(), m);
      vistes.put(m.id(), new VistaMissio(m.id(), Estat.PENDENT, -1, 0, ""));
    }
  }

  // =====================================================================================
  // INFORMACIÓN Y OBSERVACIÓN
  // =====================================================================================

  /** Nombre del motor que se muestra en la interfaz. */
  public String nom() {
    return "DEMO SEQÜENCIAL · processos de plataforma i fork/join pendents";
  }

  /** Registra el receptor de snapshots y le envía inmediatamente el estado actual. */
  public void observa(Consumer<Snapshot> s) {
    validaObert();
    sink = s;
    emet();
  }

  // =====================================================================================
  // CONTROL DE LA EJECUCIÓN: iniciar, avanzar, finalizar
  // =====================================================================================

  /**
   * Pone el motor en marcha. Si ya estaba en marcha, o no hay misiones pendientes, no hace nada
   * (un segundo inicia() es inocuo).
   */
  public void inicia() {
    validaObert();
    if (enMarxa) return;
    if (vistes.values().stream()
        .noneMatch(v -> v.estat() == Estat.PENDENT || v.estat() == Estat.ESPERANT_RECURSOS)) return;
    enMarxa = true;
    aturant = false;
    resum = "Execució seqüencial";
    emet();
  }

  /**
   * Avanza el reloj "delta" milisegundos. Es el corazón de la demo:
   *
   * <ol>
   *   <li>Si no hay misión activa: escoge la primera pendiente. Si no hay combustible, la marca
   *       ESPERANT_RECURSOS; si lo hay, lo reserva y la pasa a PREPARANT en una plataforma.
   *   <li>Si la activa está en PREPARANT: avanza el progreso. Al 100% el combustible pasa de
   *       reservado a consumido y la misión pasa a EN_LLANCAMENT (progreso vuelve a 0).
   *   <li>Si la activa está EN_LLANCAMENT: avanza el progreso. Al 100% pasa a LLANCADA y deja de
   *       ser la activa.
   * </ol>
   *
   * En MotorConcurrent no existe pas(): la preparación ocurre en el proceso hijo y el vuelo en un
   * hilo del hijo; el padre solo recibe mensajes de progreso.
   */
  public void pas(int delta) {
    if (!enMarxa || tancat) return;

    if (activa == null) {
      // --- 1. No hay misión activa: seleccionar la siguiente ---
      Missio next = seleccionaPendent();
      if (next == null) { // no queda nada pendiente → fin de la ejecución
        finalitza();
        emet();
        return;
      }
      if (next.combustible() > disponible) {
        // Falta combustible: la misión espera (sin reservar nada) hasta una reposición.
        vistes.put(
            next.id(),
            new VistaMissio(
                next.id(), Estat.ESPERANT_RECURSOS, -1, 0, "Espera reposició de combustible"));
      } else {
        // Hay combustible: reservar y empezar a preparar en la plataforma que toque.
        activa = next;
        temps = 0;
        disponible -= next.combustible();
        reservat = next.combustible();
        int p = propera++ % plataformes; // round-robin: 0, 1, 0, 1...
        vistes.put(next.id(), new VistaMissio(next.id(), Estat.PREPARANT, p, 0, ""));
      }
    } else {
      VistaMissio v = vistes.get(activa.id());
      temps += delta;
      if (v.estat() == Estat.PREPARANT) {
        // --- 2. Fase de preparación ---
        int progress = (int) Math.min(100, 100L * temps / activa.preparacioMs());
        if (progress == 100) {
          // Encendido: punto de no retorno. Reservado → consumido.
          consumit += reservat;
          reservat = 0;
          temps = 0; // el % de fase se reinicia al cambiar de fase
          vistes.put(
              activa.id(),
              new VistaMissio(activa.id(), Estat.EN_LLANCAMENT, v.plataforma(), 0, ""));
        } else
          vistes.put(
              activa.id(),
              new VistaMissio(activa.id(), Estat.PREPARANT, v.plataforma(), progress, ""));
      } else {
        // --- 3. Fase de lanzamiento (vuelo) ---
        int progress = (int) Math.min(100, 100L * temps / activa.llancamentMs());
        vistes.put(
            activa.id(),
            new VistaMissio(
                activa.id(),
                progress == 100 ? Estat.LLANCADA : Estat.EN_LLANCAMENT,
                v.plataforma(),
                progress,
                ""));
        if (progress == 100) activa = null; // terminada: queda libre para la siguiente
      }
    }

    // Si no hay activa ni pendientes, la sesión queda en reposo.
    if (activa == null
        && vistes.values().stream()
            .noneMatch(v -> v.estat() == Estat.PENDENT || v.estat() == Estat.ESPERANT_RECURSOS))
      finalitza();
    emet();
  }

  /** Deja el motor en reposo: ni en marcha ni parando. */
  private void finalitza() {
    enMarxa = false;
    aturant = false;
    resum = "Sessió en repòs: afegeix missions o crea una nova sessió";
  }

  // =====================================================================================
  // ALTAS: PRODUCTOR DE MISIONES Y AMPLIACIÓN DE RECURSOS
  // =====================================================================================

  /**
   * PRODUCTOR: añade un lote de misiones. Es "todo o nada": primero valida todo el lote
   * (no nulas, IDs únicos, equipos suficientes, máx. 2.000) y solo si todo es correcto las añade.
   * Si algo falla, lanza excepción sin haber añadido ninguna.
   */
  public void afegeixMissions(List<Missio> lot) {
    validaObert();
    if (aturant) throw new IllegalStateException("Aturada en curs");
    // Fase 1: validar el lote completo
    Set<String> ids = new HashSet<>(missions.keySet());
    for (Missio m : lot)
      if (m == null || m.equips() > equipsTotals || !ids.add(m.id()))
        throw new IllegalArgumentException(
            "Missió nul·la, ID duplicat o equips superiors a la capacitat actual");
    if (missions.size() + lot.size() > 2000)
      throw new IllegalArgumentException("Màxim 2.000 missions per sessió visual");
    // Fase 2: admitir todas
    for (Missio m : lot) {
      missions.put(m.id(), m);
      vistes.put(m.id(), new VistaMissio(m.id(), Estat.PENDENT, -1, 0, ""));
    }
    resum = lot.size() + " missions afegides";
    emet();
  }

  /** Añade una plataforma (máx. 12). En MotorConcurrent esto lanzará un proceso hijo nuevo. */
  public void afegeixPlataforma() {
    validaObert();
    if (aturant) throw new IllegalStateException("Aturada en curs");
    if (plataformes >= 12) throw new IllegalArgumentException("Màxim 12 plataformes visuals");
    plataformes++;
    resum = "Plataforma P" + plataformes + " afegida";
    emet();
  }

  /** Añade n equipos técnicos (el total no puede superar 100). */
  public void afegeixEquips(int n) {
    validaObert();
    if (aturant) throw new IllegalStateException("Aturada en curs");
    if (n < 1 || n > 100 - equipsTotals)
      throw new IllegalArgumentException("Entre 1 i " + (100 - equipsTotals) + " equips nous");
    equipsTotals += n;
    resum = n + " equips afegits";
    emet();
  }

  /**
   * Repone n unidades de combustible (1–100.000 por operación, máx. 1.000.000 acumulado). Suma a
   * disponible Y a reposat, para que se siga cumpliendo: inicial + reposat = disponible + reservat
   * + consumit. Desbloquea las misiones en ESPERANT_RECURSOS.
   */
  public void reompleCombustible(int n) {
    validaObert();
    if (aturant) throw new IllegalStateException("Aturada en curs");
    if (n < 1 || n > 100000 || reposat > 1000000 - n)
      throw new IllegalArgumentException("Reposició: 1–100.000; màxim acumulat 1.000.000");
    disponible += n;
    reposat += n;
    resum = "Reposició de " + n + " unitats";
    emet();
  }

  // =====================================================================================
  // CONSUMIDOR: SELECCIÓN DE LA SIGUIENTE MISIÓN
  // =====================================================================================

  /**
   * Devuelve la primera misión (orden FIFO) en PENDENT o ESPERANT_RECURSOS, o null si no
   * hay ninguna. En MotorConcurrent, esto será atender el DEMANA_MISSIO de un proceso hijo.
   */
  private Missio seleccionaPendent() {
    return missions.values().stream()
        .filter(
            m ->
                vistes.get(m.id()).estat() == Estat.PENDENT
                    || vistes.get(m.id()).estat() == Estat.ESPERANT_RECURSOS)
        .findFirst()
        .orElse(null);
  }

  // =====================================================================================
  // CANCELACIÓN, PARADA Y REINICIO
  // =====================================================================================

  /**
   * Cancela UNA misión, solo si aún no ha despegado:
   *
   * <ul>
   *   <li>EN_LLANCAMENT / LLANCADA → demasiado tarde, no se cancela (solo se informa).
   *   <li>CANCEL_LADA / FALLIDA → ya es terminal, no hace nada.
   *   <li>PREPARANT (es la activa) → devuelve el combustible reservado a disponible.
   *   <li>PENDENT / ESPERANT_RECURSOS → no tenía reservas, solo cambia el estado.
   * </ul>
   */
  public void cancella(String id) {
    validaObert();
    VistaMissio v = vistes.get(id);
    if (v == null) return; // id desconocido
    if (v.estat() == Estat.EN_LLANCAMENT || v.estat() == Estat.LLANCADA) {
      resum = "Cancel·lació massa tardana: " + id;
      emet();
      return;
    }
    if (v.estat() == Estat.CANCEL_LADA || v.estat() == Estat.FALLIDA) return;
    if (activa != null && activa.id().equals(id)) {
      // Estaba preparándose: devolver la reserva
      disponible += reservat;
      reservat = 0;
      activa = null;
    }
    vistes.put(id, new VistaMissio(id, Estat.CANCEL_LADA, -1, 0, "Cancel·lada abans de l'encesa"));
    emet();
  }

  /**
   * Para el LOTE entero: cancela todas las misiones que no han despegado. Si hay un cohete en
   * vuelo, no se puede cancelar: se marca aturant=true y se espera a que termine.
   */
  public void cancellaLot() {
    validaObert();
    for (String id : new ArrayList<>(vistes.keySet())) {
      var e = vistes.get(id).estat();
      if (e == Estat.PENDENT || e == Estat.PREPARANT || e == Estat.ESPERANT_RECURSOS) cancella(id);
    }
    if (activa != null) {
      aturant = true;
      resum = "Aturant: espera el llançament ja iniciat";
    } else finalitza();
    emet();
  }

  /**
   * Nueva sesión vacía. Solo se permite en reposo (enMarxa == false). Borra misiones, combustible
   * vuelve a 100 y reposat a 0; conserva plataformas y equipos.
   */
  public void reinicia() {
    validaObert();
    if (enMarxa) throw new IllegalStateException("Atura i espera abans de reiniciar");
    sessio++;
    missions.clear();
    vistes.clear();
    activa = null;
    disponible = 100;
    reservat = consumit = reposat = temps = propera = 0;
    aturant = false;
    resum = "Nova sessió buida: combustible 100; plataformes i equips conservats";
    emet();
  }

  // =====================================================================================
  // CIERRE
  // =====================================================================================

  /**
   * Cierra el motor (idempotente: una segunda llamada no hace nada). Cancela lo pendiente y, como
   * en la demo no hay hilos reales, da por terminado visualmente el cohete en vuelo.
   */
  public void close() {
    if (tancat) return;
    cancellaLot();
    if (activa != null) {
      var v = vistes.get(activa.id());
      vistes.put(
          v.id(),
          new VistaMissio(
              v.id(), Estat.LLANCADA, v.plataforma(), 100, "Finalització visual en tancar"));
      activa = null;
    }
    finalitza();
    emet();
    tancat = true;
  }

  /** Lanza excepción si el motor ya está cerrado. Se llama al principio de cada orden. */
  private void validaObert() {
    if (tancat) throw new IllegalStateException("Motor tancat");
  }

  // =====================================================================================
  // SNAPSHOT: FOTO INMUTABLE DEL ESTADO PARA LAS VISTAS
  // =====================================================================================

  /**
   * Construye un Snapshot con el estado actual. Los equipos solo están ocupados mientras la misión
   * activa está en PREPARANT; al despegar se liberan (igual que la plataforma).
   */
  public Snapshot estat() {
    int e =
        activa != null && vistes.get(activa.id()).estat() == Estat.PREPARANT ? activa.equips() : 0;
    return new Snapshot(
        sessio,
        new ArrayList<>(vistes.values()), // copia: la vista no puede modificar el motor
        plataformes,
        100, // combustible inicial
        disponible,
        reservat,
        consumit,
        equipsTotals - e, // equipos libres
        (int) // misiones en cola (pendientes o esperando recursos)
            vistes.values().stream()
                .filter(v -> v.estat() == Estat.PENDENT || v.estat() == Estat.ESPERANT_RECURSOS)
                .count(),
        enMarxa,
        aturant,
        resum,
        equipsTotals,
        reposat);
  }

  /** Publica el estado actual al receptor registrado con observa(). */
  private void emet() {
    sink.accept(estat());
  }

  // =====================================================================================
  // UTILIDADES
  // =====================================================================================

  /**
   * Genera n misiones reproducibles con una semilla (misma semilla → mismas misiones). IDs
   * M-01, M-02...; combustible 1–5; equipos 1–2; preparación 1200–2999 ms; lanzamiento 1800 ms.
   */
  public static List<Missio> genera(int n, long seed) {
    Random r = new Random(seed);
    List<Missio> m = new ArrayList<>();
    for (int i = 1; i <= n; i++)
      m.add(
          new Missio(
              String.format("M-%02d", i),
              1 + r.nextInt(5),
              1 + r.nextInt(2),
              1200 + r.nextInt(1800),
              1800));
    return List.copyOf(m);
  }
}
