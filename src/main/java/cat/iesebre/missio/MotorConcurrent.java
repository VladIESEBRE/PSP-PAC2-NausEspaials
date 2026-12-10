package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;

import cat.iesebre.missio.EstadoPlataforma.Fase;
import cat.iesebre.missio.Protocolo.Mensaje;
import cat.iesebre.missio.Protocolo.Tipo;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * MOTOR CONCURRENTE (proceso padre = centro de control).
 *
 * <ul>
 *   <li>Productor: cola FIFO LIMITADA de misiones pendientes.
 *   <li>Consumidores: un proceso hijo por plataforma (PlataformaConsumer) que pide trabajo con
 *       DEMANA_MISSIO.
 *   <li>Hilo "Coordinador-centro": empareja misiones con peticiones, reserva recursos (todo o
 *       nada) y autoriza encendidos respetando el límite GLOBAL de cohetes.
 *   <li>Snapshots coherentes publicados fuera del mutex (PublicadorSnapshots).
 * </ul>
 *
 * <p>Regla de oro del mutex: dentro solo se tocan datos en memoria (rápido). NUNCA dentro: IPC
 * bloqueante, sleep, join, waitFor ni llamadas a JavaFX o al receptor de snapshots.
 *
 * <p>Los métodos públicos (inicia, afegeixMissions...) son el contrato Motor del profesor y
 * conservan su nombre.
 */
public final class MotorConcurrent implements Motor {

  // =====================================================================================
  // LÍMITES
  // =====================================================================================

  static final int MAX_PLATAFORMAS = 12;
  static final int MAX_MISIONES_SESION = 2000;

  /** Capacidad de la cola de pendientes. Si un lote no cabe entero, se rechaza entero. */
  static final int CAPACIDAD_COLA = 200;

  /** Tiempo máximo para que un hijo recién lanzado envíe DISPONIBLE. */
  static final long TIMEOUT_DISPONIBLE_MS = 10_000;

  /** Tiempo que el cierre espera a cada hijo tras TANCA antes de destruirlo. */
  static final long TIMEOUT_CIERRE_MS = 10_000;

  /** Máximo de cohetes autorizados (en vuelo) a la vez en TODO el sistema. */
  static final int LIMITE_COHETES = 2;

  // =====================================================================================
  // SINCRONIZACIÓN
  // =====================================================================================

  /**
   * EL mutex del padre. Protege TODO el estado de abajo. ReentrantLock en vez de synchronized
   * porque permite varias Conditions y esperas con timeout.
   */
  private final ReentrantLock mutex = new ReentrantLock();

  /**
   * "Algo ha cambiado" (canviEstat en el enunciado): misiones, peticiones, recursos, permisos,
   * parada... La espera el coordinador.
   */
  private final Condition cambioEstado = mutex.newCondition();

  /** "La cola ya no está llena" (noPlena en el enunciado): la esperan los productores de pruebas. */
  private final Condition noLlena = mutex.newCondition();

  // =====================================================================================
  // ESTADO (solo se toca con el mutex cogido)
  // =====================================================================================

  /** Cola FIFO de IDs en PENDENT. Una misión asignada a una plataforma ya NO está aquí. */
  private final Deque<String> cola = new ArrayDeque<>();

  /** Datos de todas las misiones de la sesión, en orden de alta. */
  private final Map<String, Missio> misiones = new LinkedHashMap<>();

  /** Estado visible de cada misión (lo que sale en el snapshot). */
  private final Map<String, VistaMissio> vistas = new LinkedHashMap<>();

  private final Recursos recursos = new Recursos(3);

  private long sesion = 1;
  private int plataformas = 2;
  private boolean enMarcha = false; // hay trabajo en curso
  private boolean parando = false; // parando el lote, esperando cohetes en vuelo
  private boolean cerrado = false; // close() llamado: no se aceptan más órdenes
  private boolean finalizado = false; // limpieza del cierre terminada: último snapshot
  private Thread hiloCierre; // "Cierre-centro" (NO daemon)
  private String resumen = "Preparado: añade misiones o inicia";

  // ---- Consumidores ----

  /** Consumidores lanzados. La posición i es la plataforma i: nunca hay dos para el mismo i. */
  private final List<EstadoPlataforma> consumidores = new ArrayList<>();

  /** FIFO de peticiones DEMANA_MISSIO pendientes (una como máximo por plataforma). */
  private final Deque<EstadoPlataforma> peticiones = new ArrayDeque<>();

  /** true desde el primer inicia(): a partir de ahí cada plataforma nueva se lanza al momento. */
  private boolean procesosEnMarcha = false;

  /** false solo en pruebas de estado: no se lanzan hijos. */
  private final boolean conProcesos;

  /**
   * Misiones ASIGNADAS (ya fuera de la cola) esperando su reserva, en orden de asignación. Se
   * reservan en FIFO estricto: si la primera no cabe, las de detrás esperan (sin inanición).
   */
  private final Deque<String> esperandoRecursos = new ArrayDeque<>();

  // ---- Límite global de cohetes ----

  /** Cohetes autorizados que aún no han enviado FINAL/ERROR. Nunca > LIMITE_COHETES. */
  private int cohetesAutorizados = 0;

  /** Máximo observado de cohetesAutorizados (para comprobar el límite en las pruebas). */
  private int maxCohetesAutorizados = 0;

  /** FIFO de plataformas con el cohete en la puerta (FIL_A_PUNT) esperando permiso. */
  private final Deque<EstadoPlataforma> colaEncendido = new ArrayDeque<>();

  /** Contador de tokens de ENCEN. Nunca se reinicia: cada token es único en todo el motor. */
  private long ultimoToken = 0;

  // ---- Rondas (fork/join) ----

  /** Ronda actual de la sesión. Las altas durante el drenaje pertenecen a la siguiente. */
  private long ronda = 1;

  /** true entre el DRENA y el último JOIN_COMPLET: la ronda está cerrada, no se asigna nada. */
  private boolean drenando = false;

  /** Plataformas a las que se ha enviado DRENA y aún no han respondido JOIN_COMPLET. */
  private final Set<EstadoPlataforma> pendientesJoin = new HashSet<>();

  /** Registro ordenado de eventos (ASIGNA, FINAL, DRENA, JOIN, FIN_RONDA) para las pruebas. */
  private final List<String> eventos = new ArrayList<>();

  /** Solo pruebas: puntos de control pedidos ("mision/fase"); se envían antes de PREPARA/ENCEN. */
  private final Set<String> puntosControl = new HashSet<>();

  /** Un hilo de cohete tal como lo anuncia el hijo en FIL_A_PUNT. */
  record HiloCohete(String mision, int plataforma, String nombre, long pid) {}

  /** Registro de todos los hilos de cohete (nombre + PID del hijo). */
  private final List<HiloCohete> registroHilos = new ArrayList<>();

  private final PublicadorSnapshots publicador = new PublicadorSnapshots();

  // =====================================================================================
  // CONSTRUCTOR
  // =====================================================================================

  /** Crea el motor con las mismas 20 misiones iniciales que la demo (el centro es productor). */
  public MotorConcurrent() {
    this(true);
  }

  /**
   * Solo para pruebas: con conProcesos=false no se lanza ningún hijo y se puede probar la parte
   * productor/cola/recursos sin procesos.
   */
  MotorConcurrent(boolean conProcesos) {
    this(conProcesos, 2);
  }

  /**
   * Solo pruebas y banco de medidas: empieza con n plataformas (1–12) en vez de 2. Se valida
   * antes de arrancar ningún hilo.
   */
  MotorConcurrent(boolean conProcesos, int plataformasIniciales) {
    if (plataformasIniciales < 1 || plataformasIniciales > MAX_PLATAFORMAS)
      throw new IllegalArgumentException("Plataformas iniciales: 1–" + MAX_PLATAFORMAS);
    this.conProcesos = conProcesos;
    mutex.lock();
    try {
      plataformas = plataformasIniciales;
      admite(MotorDemo.genera(20, 4902026));
      resumen = "Preparado: añade misiones o inicia";
    } finally {
      mutex.unlock();
    }
    // Último paso del constructor: el objeto ya está completo cuando los hilos empiezan.
    publicador.arranca();
    Thread coordinador = new Thread(this::bucleCoordinador, "Coordinador-centro");
    coordinador.setDaemon(true); // termina solo en close(); la limpieza la hace Cierre-centro
    coordinador.start();
  }

  // =====================================================================================
  // OBSERVACIÓN
  // =====================================================================================

  @Override
  public void observa(Consumer<Snapshot> nuevoReceptor) {
    Objects.requireNonNull(nuevoReceptor, "receptor");
    mutex.lock();
    try {
      validaAbierto();
      publicador.cambiaReceptor(nuevoReceptor);
      publica(); // estado inicial
    } finally {
      mutex.unlock();
    }
  }

  /** Foto coherente del estado actual (para pruebas). Coge el mutex un instante. */
  Snapshot estado() {
    mutex.lock();
    try {
      return construyeSnapshot();
    } finally {
      mutex.unlock();
    }
  }

  // =====================================================================================
  // EJECUCIÓN
  // =====================================================================================

  @Override
  public void inicia() {
    List<EstadoPlataforma> nuevas;
    mutex.lock();
    try {
      validaAbierto();
      procesosEnMarcha = true;
      nuevas = reservaPlataformasNuevas(); // solo las que aún no tienen proceso: no duplica
      if (!enMarcha && !cola.isEmpty()) { // segundo inicia() o nada pendiente: inocuo
        enMarcha = true;
        parando = false;
        resumen = "Ejecución concurrente en marcha";
        cambioEstado.signalAll(); // el coordinador empieza a servir peticiones
        publica();
      }
    } finally {
      mutex.unlock();
    }
    nuevas.forEach(this::lanzaHiloArranque); // FUERA del mutex
  }

  // =====================================================================================
  // PRODUCTORES
  // =====================================================================================

  /**
   * Productor de la GUI. Se llama desde el hilo JavaFX → NUNCA espera: si el lote no cabe en la
   * cola lo rechaza entero con IllegalStateException.
   */
  @Override
  public void afegeixMissions(List<Missio> lote) {
    List<Missio> copia = copiaLote(lote); // fuera del mutex: no depende del estado
    mutex.lock();
    try {
      validaAbierto();
      validaAdmision(copia);
      if (cola.size() + copia.size() > CAPACIDAD_COLA)
        throw new IllegalStateException(
            "Cola llena: caben " + (CAPACIDAD_COLA - cola.size()) + " misiones, lote rechazado");
      admite(copia);
    } finally {
      mutex.unlock();
    }
  }

  /**
   * Productor de PRUEBAS (no se llama desde JavaFX). Si el lote no cabe, ESPERA en noLlena hasta
   * que haya sitio, como máximo timeoutMs.
   *
   * <p>Patrón de espera con Condition:
   *
   * <ol>
   *   <li>while, nunca if: al despertar hay que volver a comprobar (otro productor puede haber
   *       ocupado el hueco, o puede ser un "despertar espurio").
   *   <li>awaitNanos SUELTA el mutex mientras espera y lo vuelve a coger al despertar.
   *   <li>En cada vuelta se comprueba cierre, parada y cambio de sesión.
   * </ol>
   *
   * @return true si se ha admitido, false si se ha agotado el tiempo
   * @throws InterruptedException si interrumpen el hilo mientras espera
   */
  boolean anadeMisionesEsperando(List<Missio> lote, long timeoutMs) throws InterruptedException {
    List<Missio> copia = copiaLote(lote);
    if (copia.size() > CAPACIDAD_COLA)
      throw new IllegalArgumentException("El lote no cabrá nunca: máximo " + CAPACIDAD_COLA);
    long nanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    mutex.lockInterruptibly();
    try {
      long sesionInicial = sesion;
      while (true) {
        validaAbierto();
        if (sesion != sesionInicial)
          throw new IllegalStateException("La sesión ha cambiado mientras se esperaba");
        validaAdmision(copia); // se revalida: mientras esperábamos han podido cambiar cosas
        if (cola.size() + copia.size() <= CAPACIDAD_COLA) {
          admite(copia);
          return true;
        }
        if (nanos <= 0) return false;
        nanos = noLlena.awaitNanos(nanos); // suelta el mutex mientras espera
      }
    } finally {
      mutex.unlock();
    }
  }

  /** Copia el lote (el que llama podría modificar su lista después) y rechaza nulos/vacío. */
  private static List<Missio> copiaLote(List<Missio> lote) {
    if (lote == null || lote.isEmpty()) throw new IllegalArgumentException("Lote vacío");
    List<Missio> copia = new ArrayList<>(lote);
    if (copia.contains(null)) throw new IllegalArgumentException("Misión nula en el lote");
    return copia;
  }

  /**
   * Fase 1 del "todo o nada": valida el lote ENTERO sin tocar nada. Si algo falla lanza
   * excepción y el estado queda exactamente igual. Con mutex.
   */
  private void validaAdmision(List<Missio> lote) {
    if (parando) throw new IllegalStateException("Parada en curso");
    if (misiones.size() + lote.size() > MAX_MISIONES_SESION)
      throw new IllegalArgumentException("Máximo 2.000 misiones por sesión");
    Set<String> ids = new HashSet<>(misiones.keySet());
    for (Missio m : lote) {
      if (!Protocolo.idValido(m.id())) // el ID viajará por IPC: sin ';' ni espacios
        throw new IllegalArgumentException("ID inválido: " + m.id());
      if (!ids.add(m.id())) throw new IllegalArgumentException("ID duplicado: " + m.id());
      if (m.equips() > recursos.equiposTotales())
        throw new IllegalArgumentException(
            m.id() + " necesita " + m.equips() + " equipos y solo hay "
                + recursos.equiposTotales());
    }
  }

  /** Fase 2 del "todo o nada": añade todas (ya validadas). Con mutex. */
  private void admite(List<Missio> lote) {
    for (Missio m : lote) {
      misiones.put(m.id(), m);
      vistas.put(m.id(), new VistaMissio(m.id(), Estat.PENDENT, -1, 0, ""));
      cola.addLast(m.id());
    }
    resumen = lote.size() + " misiones añadidas";
    cambioEstado.signalAll(); // hay trabajo nuevo
    publica();
  }

  // =====================================================================================
  // RECURSOS Y PLATAFORMAS
  // =====================================================================================

  @Override
  public void afegeixEquips(int n) {
    mutex.lock();
    try {
      validaAbierto();
      if (parando) throw new IllegalStateException("Parada en curso");
      recursos.anadeEquipos(n); // valida el rango
      resumen = n + " equipos añadidos";
      cambioEstado.signalAll(); // puede desbloquear misiones en ESPERANT_RECURSOS
      publica();
    } finally {
      mutex.unlock();
    }
  }

  @Override
  public void reompleCombustible(int n) {
    mutex.lock();
    try {
      validaAbierto();
      if (parando) throw new IllegalStateException("Parada en curso");
      recursos.repone(n);
      resumen = "Reposición de " + n + " unidades";
      cambioEstado.signalAll(); // puede desbloquear misiones en ESPERANT_RECURSOS
      publica();
    } finally {
      mutex.unlock();
    }
  }

  @Override
  public void afegeixPlataforma() {
    List<EstadoPlataforma> nuevas;
    mutex.lock();
    try {
      validaAbierto();
      if (parando) throw new IllegalStateException("Parada en curso");
      if (plataformas >= MAX_PLATAFORMAS)
        throw new IllegalArgumentException("Máximo 12 plataformas");
      plataformas++;
      // Si los procesos ya están en marcha, exactamente UN proceso nuevo; si no, en inicia().
      nuevas = procesosEnMarcha ? reservaPlataformasNuevas() : List.of();
      resumen = "Plataforma P" + plataformas + " añadida";
      cambioEstado.signalAll();
      publica();
    } finally {
      mutex.unlock();
    }
    nuevas.forEach(this::lanzaHiloArranque); // asíncrono: la GUI no espera al proceso
  }

  // =====================================================================================
  // ARRANQUE DE LOS CONSUMIDORES (procesos hijo)
  // =====================================================================================

  /**
   * Crea la entrada de cada plataforma que aún no tiene proceso. Con mutex: por eso dos inicia()
   * seguidos no pueden crear dos procesos para la misma plataforma.
   */
  private List<EstadoPlataforma> reservaPlataformasNuevas() {
    List<EstadoPlataforma> nuevas = new ArrayList<>();
    if (!conProcesos) return nuevas;
    while (consumidores.size() < plataformas) {
      EstadoPlataforma p = new EstadoPlataforma(consumidores.size());
      consumidores.add(p);
      nuevas.add(p);
    }
    return nuevas;
  }

  /** Un hilo por arranque: ProcessBuilder.start() y la espera de DISPONIBLE son lentos. */
  private void lanzaHiloArranque(EstadoPlataforma p) {
    Thread t = new Thread(() -> arranca(p), "Arranque-" + p.nombre());
    t.setDaemon(false); // si close() llega mientras arranca, este hilo espera a su hijo
    t.start();
  }

  /** Cuerpo del hilo Arranque-Pn. Nunca con el mutex cogido mientras lanza el proceso. */
  private void arranca(EstadoPlataforma p) {
    long sesionArranque;
    mutex.lock();
    try {
      sesionArranque = sesion;
    } finally {
      mutex.unlock();
    }

    // 1. Lanzar el proceso (lento, puede fallar) SIN el mutex.
    ConexionPlataforma c;
    try {
      c = ConexionPlataforma.arranca(p.indice, sesionArranque, m -> recibe(p, m), () -> alMorir(p));
    } catch (IOException | RuntimeException e) {
      mutex.lock();
      try {
        marcaCaida(p, "no se ha podido arrancar: " + e.getMessage()); // se conserva la causa
        publica();
      } finally {
        mutex.unlock();
      }
      return;
    }

    // 2. Esperar DISPONIBLE con timeout. awaitNanos suelta el mutex mientras espera.
    boolean destruir = false;
    boolean cerrar = false;
    mutex.lock();
    try {
      p.conexion = c;
      cambioEstado.signalAll(); // alMorir() puede estar esperando a tener la conexión
      long nanos = TimeUnit.MILLISECONDS.toNanos(TIMEOUT_DISPONIBLE_MS);
      while (p.pid < 0 && p.fase == Fase.ARRANCANDO && !cerrado && nanos > 0)
        nanos = cambioEstado.awaitNanos(nanos);

      if (cerrado) {
        cerrar = true; // close() llegó mientras arrancaba: este hijo también hay que cerrarlo
      } else if (p.fase == Fase.ARRANCANDO && p.pid >= 0) {
        // 3. Ya es un consumidor válido. Si ya había pedido trabajo, su petición entra en la FIFO.
        p.fase = Fase.LISTA;
        log(p.nombre() + " DISPONIBLE, pid " + p.pid);
        if (p.peticion >= 0) peticiones.addLast(p);
        resumen = "Plataforma " + p.nombre() + " disponible (pid " + p.pid + ")";
        cambioEstado.signalAll();
        publica();
      } else if (p.fase == Fase.ARRANCANDO) {
        marcaCaida(p, "sin DISPONIBLE en " + TIMEOUT_DISPONIBLE_MS + " ms");
        destruir = true;
        publica();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      destruir = true;
    } finally {
      mutex.unlock();
    }

    // 4. Fuera del mutex: cerrar o matar (destruye CONFIRMA la muerte con waitFor).
    if (cerrar) {
      enviaTanca(c, sesionArranque, p.indice);
      confirmaMuerte(c); // ningún hijo puede sobrevivir al cierre
    }
    if (destruir) destruyeSeguro(c);
  }

  /** Marca la plataforma como no utilizable y retira su petición. Con mutex. */
  private void marcaCaida(EstadoPlataforma p, String causa) {
    p.fase = Fase.CAIDA;
    p.causa = causa;
    p.peticion = -1;
    peticiones.remove(p);
    resumen = cerrado ? p.nombre() + " cerrada" : p.nombre() + " caída: " + causa;
    log(resumen);
    cambioEstado.signalAll();
  }

  /**
   * Lo llama el hilo Lector-Pn cuando el stdout del hijo se cierra (ha terminado o ha muerto).
   * Ya no llegarán más mensajes de él: el Lector los entrega todos antes de llamar aquí.
   *
   * <ol>
   *   <li>Confirmar la muerte FUERA del mutex: un fin de stdout o un timeout no bastan; mientras
   *       el proceso viva, un cohete suyo podría estar volando.
   *   <li>Con la muerte confirmada, resolver sus misiones bajo el mutex (una sola vez).
   * </ol>
   */
  private void alMorir(EstadoPlataforma p) {
    ConexionPlataforma c;
    mutex.lock();
    try {
      // La conexión la guarda el hilo Arranque-Pn justo después de lanzar el proceso.
      long nanos = TimeUnit.SECONDS.toNanos(5);
      while (p.conexion == null && nanos > 0) nanos = cambioEstado.awaitNanos(nanos);
      c = p.conexion;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return;
    } finally {
      mutex.unlock();
    }

    boolean muerto = c != null && confirmaMuerte(c);

    mutex.lock();
    try {
      resuelveMisiones(p, muerto);
    } finally {
      mutex.unlock();
    }
  }

  /** Espera a que el hijo termine solo; si no, destroy/destroyForcibly. Fuera del mutex. */
  private static boolean confirmaMuerte(ConexionPlataforma c) {
    try {
      return c.espera(2_000) || c.destruye();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * Resuelve TODAS las misiones de una plataforma muerta. Con mutex. Idempotente.
   *
   * <ul>
   *   <li>Antes del encendido (ESPERANT_RECURSOS o PREPARANT): FALLIDA y se DEVUELVE la reserva.
   *   <li>Después del encendido (EN_LLANCAMENT): FALLIDA, el combustible SIGUE consumido y se
   *       libera su permiso global.
   * </ul>
   */
  private void resuelveMisiones(EstadoPlataforma p, boolean muerteConfirmada) {
    if (p.resuelta) return;
    if (!muerteConfirmada) {
      // Sin confirmación no se reutiliza nada: mejor perder recursos que duplicarlos.
      if (p.fase != Fase.CAIDA) marcaCaida(p, "no se ha podido confirmar su muerte");
      publica();
      return;
    }
    p.resuelta = true;
    if (p.fase != Fase.CAIDA) marcaCaida(p, "el proceso ha terminado");
    String causa = p.nombre() + " caída";

    // a) La misión que ocupaba la plataforma (todavía no encendida).
    if (p.mision != null) {
      String id = p.mision;
      if (vistas.get(id).estat() == Estat.PREPARANT) recursos.devuelve(misiones.get(id));
      esperandoRecursos.remove(id);
      colaEncendido.remove(p);
      liberaPlataforma(p);
      vistas.put(
          id, new VistaMissio(id, Estat.FALLIDA, p.indice, 0, causa + " antes del encendido"));
    }

    // b) Los cohetes que salieron de ella y aún volaban.
    for (VistaMissio v : new ArrayList<>(vistas.values())) {
      if (v.estat() == Estat.EN_LLANCAMENT && v.plataforma() == p.indice) {
        cohetesAutorizados--;
        vistas.put(
            v.id(),
            new VistaMissio(
                v.id(), Estat.FALLIDA, p.indice, v.progres(), causa + " en vuelo (consumido)"));
      }
    }

    log(p.nombre() + " resuelta tras su muerte");
    registra("CAIDA " + p.nombre());
    cambioEstado.signalAll(); // permisos y recursos libres: el coordinador vuelve a mirar
    pendientesJoin.remove(p); // muerto: ya no responderá JOIN_COMPLET
    compruebaFinRonda();
    revisaRonda();
    publica();
  }

  // =====================================================================================
  // RECEPTOR IPC (respuestas de los hijos)
  // =====================================================================================

  /**
   * Lo llama el hilo Lector-Pn con cada mensaje del hijo. Valida y actualiza bajo el mutex y
   * retorna enseguida (nunca espera: tiene que seguir recibiendo mensajes).
   */
  private void recibe(EstadoPlataforma p, Mensaje m) {
    mutex.lock();
    try {
      if (m.sesion() != sesion && !demandaDeSesionAnterior(p, m)) {
        log("descartado, sesión obsoleta: " + m);
        return;
      }
      if (m.plataforma() != p.indice || m.tipo().orden) {
        log("descartado, origen o tipo incorrecto: " + m);
        return;
      }
      if (p.fase == Fase.CAIDA) {
        log("descartado, plataforma caída: " + m);
        return;
      }
      switch (m.tipo()) {
        case DISPONIBLE -> recibeDisponible(p, m);
        case DEMANA_MISSIO -> recibeDemandaMision(p, m);
        case PROGRES_PREPARACIO -> recibeProgresoPreparacion(p, m);
        case PREPARADA -> recibePreparada(p, m);
        case FIL_A_PUNT -> recibeHiloListo(p, m);
        case PROGRES_COET -> recibeProgresoCohete(p, m);
        case FINAL -> recibeFinal(p, m);
        case ERROR -> recibeError(p, m);
        case CANCEL_LADA -> recibeCancelada(p, m);
        case JOIN_COMPLET -> recibeJoinCompleto(p, m);
        case RETENIDO -> recibeRetenido(p, m);
        default -> log("descartado, tipo inesperado: " + m);
      }
    } finally {
      mutex.unlock();
    }
  }

  /**
   * Caso especial de reinicia(): un hijo sano pide trabajo justo antes del cambio de sesión y su
   * DEMANA_MISSIO llega con la sesión anterior. Si se descartara, el hijo se quedaría esperando
   * respuesta para siempre (solo hay una petición por consumidor). Se acepta SOLO si la
   * plataforma está LISTA, libre y sin otra petición: no libera recursos ni crea cohetes, solo
   * dice "estoy libre". El hijo adopta la sesión nueva con el PREPARA que reciba. Con mutex.
   */
  private boolean demandaDeSesionAnterior(EstadoPlataforma p, Mensaje m) {
    boolean ok =
        m.tipo() == Tipo.DEMANA_MISSIO
            && m.sesion() < sesion
            && p.fase == Fase.LISTA
            && p.mision == null
            && p.peticion < 0;
    if (ok) log(p.nombre() + ": DEMANA_MISSIO de la sesión anterior aceptada (hijo libre)");
    return ok;
  }

  /** DISPONIBLE: guarda el PID. Lo pasa a LISTA el hilo de arranque. Con mutex. */
  private void recibeDisponible(EstadoPlataforma p, Mensaje m) {
    if (p.pid >= 0) {
      log("descartado, DISPONIBLE duplicado: " + m);
      return;
    }
    try {
      p.pid = m.extraLargo(0);
    } catch (NumberFormatException e) {
      log("descartado, pid inválido: " + m);
      return;
    }
    cambioEstado.signalAll(); // despierta al hilo Arranque-Pn
  }

  /**
   * DEMANA_MISSIO: una petición pendiente por consumidor como máximo. Se encola UNA vez y se
   * avisa; si no hay misiones, simplemente se queda en la FIFO (sin sondeo). Con mutex.
   */
  private void recibeDemandaMision(EstadoPlataforma p, Mensaje m) {
    long id;
    try {
      id = m.extraLargo(0);
    } catch (NumberFormatException e) {
      log("descartado, idPeticion inválido: " + m);
      return;
    }
    if (p.peticion >= 0 || p.mision != null) {
      log("descartado, " + p.nombre() + " ya tiene petición o misión: " + m);
      return;
    }
    p.peticion = id;
    if (p.fase == Fase.LISTA) peticiones.addLast(p); // si ARRANCANDO, la encola arranca()
    cambioEstado.signalAll(); // el coordinador asignará
  }

  /** ¿El mensaje habla de la misión que ESTA plataforma tiene en el estado esperado? Con mutex. */
  private boolean valida(EstadoPlataforma p, Mensaje m, Estat esperado) {
    VistaMissio v = m.tieneMision() ? vistas.get(m.mision()) : null;
    boolean ok =
        v != null
            && m.mision().equals(p.mision)
            && v.estat() == esperado
            && v.plataforma() == p.indice;
    if (!ok) log("descartado, no corresponde al estado: " + m);
    return ok;
  }

  /** ¿El mensaje habla de un cohete EN VUELO que salió de esta plataforma? Con mutex. */
  private boolean validaEnVuelo(EstadoPlataforma p, Mensaje m) {
    VistaMissio v = m.tieneMision() ? vistas.get(m.mision()) : null;
    boolean ok = v != null && v.estat() == Estat.EN_LLANCAMENT && v.plataforma() == p.indice;
    if (!ok) log("descartado, ningún cohete en vuelo para: " + m);
    return ok;
  }

  /** Lee un porcentaje 0–100 del extra 0; -1 si no es válido. */
  private static int porcentaje(Mensaje m) {
    try {
      int pct = m.extraEntero(0);
      return pct >= 0 && pct <= 100 ? pct : -1;
    } catch (NumberFormatException e) {
      return -1;
    }
  }

  /** PROGRES_PREPARACIO: actualiza el porcentaje. Con mutex. */
  private void recibeProgresoPreparacion(EstadoPlataforma p, Mensaje m) {
    if (!valida(p, m, Estat.PREPARANT) || p.preparada) return;
    int pct = porcentaje(m);
    if (pct < 0) {
      log("descartado, porcentaje inválido: " + m);
      return;
    }
    vistas.put(
        m.mision(), new VistaMissio(m.mision(), Estat.PREPARANT, p.indice, pct, causaPreparando(p)));
    publica();
  }

  private static String causaPreparando(EstadoPlataforma p) {
    return p.cancelando ? "Cancelando: esperando confirmación" : "";
  }

  /**
   * PREPARADA: la misión sigue en PREPARANT al 100%, con la reserva y la plataforma ocupada
   * hasta el ENCEN. Con mutex.
   */
  private void recibePreparada(EstadoPlataforma p, Mensaje m) {
    if (!valida(p, m, Estat.PREPARANT)) return;
    if (p.preparada) {
      log("descartado, PREPARADA duplicada: " + m);
      return;
    }
    p.preparada = true;
    vistas.put(m.mision(), new VistaMissio(m.mision(), Estat.PREPARANT, p.indice, 100, "Preparada"));
    resumen = m.mision() + " preparada en " + p.nombre();
    publica();
  }

  /**
   * FIL_A_PUNT: el hijo ha hecho start() del hilo del cohete y espera en la puerta. Se registra
   * el nombre del hilo y el PID del hijo, y la plataforma entra en la FIFO de encendido. Con
   * mutex.
   */
  private void recibeHiloListo(EstadoPlataforma p, Mensaje m) {
    if (!valida(p, m, Estat.PREPARANT)) return;
    if (!p.preparada || p.hiloListo) {
      log("descartado, FIL_A_PUNT fuera de orden o duplicado: " + m);
      return;
    }
    long pid;
    try {
      pid = m.extraLargo(1);
    } catch (NumberFormatException e) {
      log("descartado, pid inválido: " + m);
      return;
    }
    if (pid != p.pid)
      log("AVISO: " + m.extra(0) + " dice pid " + pid + " pero " + p.nombre() + " es " + p.pid);
    p.hiloListo = true;
    registroHilos.add(new HiloCohete(m.mision(), p.indice, m.extra(0), pid));
    log("hilo " + m.extra(0) + " listo en el pid " + pid + " (" + p.nombre() + ")");
    if (p.cancelando) return; // la cancelación ya va de camino: este cohete no se autorizará
    colaEncendido.addLast(p);
    vistas.put(
        m.mision(),
        new VistaMissio(m.mision(), Estat.PREPARANT, p.indice, 100, "Esperando permiso de encendido"));
    cambioEstado.signalAll(); // el coordinador mirará si hay permiso
    publica();
  }

  /** PROGRES_COET: porcentaje del vuelo. Con mutex. */
  private void recibeProgresoCohete(EstadoPlataforma p, Mensaje m) {
    if (!validaEnVuelo(p, m)) return;
    int pct = porcentaje(m);
    if (pct < 0) {
      log("descartado, porcentaje inválido: " + m);
      return;
    }
    vistas.put(m.mision(), new VistaMissio(m.mision(), Estat.EN_LLANCAMENT, p.indice, pct, ""));
    publica();
  }

  /**
   * FINAL: el cohete ha terminado. Estado terminal LLANCADA y se devuelve el permiso global UNA
   * vez (un FINAL repetido ya no pasa validaEnVuelo). El combustible NO se devuelve. Con mutex.
   */
  private void recibeFinal(EstadoPlataforma p, Mensaje m) {
    if (!validaEnVuelo(p, m)) return;
    vistas.put(m.mision(), new VistaMissio(m.mision(), Estat.LLANCADA, p.indice, 100, ""));
    registra("FINAL " + m.mision() + " " + p.nombre());
    cohetesAutorizados--;
    resumen = m.mision() + " lanzada";
    cambioEstado.signalAll(); // hay un permiso libre
    revisaRonda();
    publica();
  }

  /**
   * ERROR del hijo. Con mutex.
   *
   * <ul>
   *   <li>Misión en PREPARANT (p. ej. no se pudo crear el hilo): el hijo confirma que no la
   *       ejecutará → se DEVUELVE la reserva y la misión queda FALLIDA.
   *   <li>Cohete en vuelo: FALLIDA, se devuelve el permiso pero el combustible sigue consumido.
   *   <li>Sin misión: solo se registra.
   * </ul>
   */
  private void recibeError(EstadoPlataforma p, Mensaje m) {
    String causa = "Error en " + p.nombre() + ": " + m.extra(0);
    VistaMissio v = m.tieneMision() ? vistas.get(m.mision()) : null;
    if (v != null && v.estat() == Estat.PREPARANT && m.mision().equals(p.mision)) {
      recursos.devuelve(misiones.get(m.mision()));
      colaEncendido.remove(p);
      liberaPlataforma(p);
      vistas.put(m.mision(), new VistaMissio(m.mision(), Estat.FALLIDA, p.indice, 0, causa));
    } else if (v != null && v.estat() == Estat.EN_LLANCAMENT && v.plataforma() == p.indice) {
      cohetesAutorizados--;
      vistas.put(
          m.mision(), new VistaMissio(m.mision(), Estat.FALLIDA, p.indice, v.progres(), causa));
    } else if (!m.tieneMision() && pendientesJoin.contains(p)) {
      // El join del hijo ha superado su timeout: tiene hilos colgados. Se mata y, cuando se
      // confirme su muerte, alMorir() resolverá sus misiones y lo quitará de pendientesJoin.
      marcaCaida(p, "join incompleto: " + m.extra(0));
      lanzaDestruccion(p);
      publica();
      return;
    } else {
      log(causa + " (" + m + ")");
      return;
    }
    resumen = causa;
    cambioEstado.signalAll();
    revisaRonda();
    publica();
  }

  /**
   * CANCEL_LADA: el hijo CONFIRMA que la misión ha terminado sin encenderse (preparación
   * interrumpida o cohete que salió de la puerta sin volar). Solo ahora se devuelve la reserva.
   * Un CANCEL_LADA repetido ya no pasa valida(). Con mutex.
   */
  private void recibeCancelada(EstadoPlataforma p, Mensaje m) {
    if (!valida(p, m, Estat.PREPARANT)) return;
    String id = m.mision();
    recursos.devuelve(misiones.get(id));
    colaEncendido.remove(p);
    liberaPlataforma(p);
    vistas.put(id, new VistaMissio(id, Estat.CANCEL_LADA, -1, 0, "Cancelada antes del encendido"));
    resumen = "Cancelada " + id + " (confirmado por " + p.nombre() + ")";
    cambioEstado.signalAll(); // recursos devueltos
    revisaRonda();
    publica();
  }

  /**
   * JOIN_COMPLET: el hijo ha hecho join de TODOS los hilos de cohete de la ronda. Solo cuenta si
   * se le había enviado DRENA y aún no había respondido (un duplicado se descarta). Con mutex.
   */
  private void recibeJoinCompleto(EstadoPlataforma p, Mensaje m) {
    if (!drenando || !pendientesJoin.remove(p)) {
      if (!cerrado) log("descartado, JOIN_COMPLET no esperado: " + m); // en el cierre es normal
      return;
    }
    registra("JOIN " + p.nombre() + " " + m.extra(0));
    log(p.nombre() + " JOIN_COMPLET (" + m.extra(0) + " hilos)");
    compruebaFinRonda();
    publica();
  }

  /** RETENIDO (solo pruebas): el hilo del hijo está parado en el punto de control. Con mutex. */
  private void recibeRetenido(EstadoPlataforma p, Mensaje m) {
    boolean ok =
        Protocolo.FASE_PREP.equals(m.extra(0))
            ? valida(p, m, Estat.PREPARANT)
            : validaEnVuelo(p, m);
    if (ok) registra("RETENIDO " + m.mision() + " " + m.extra(0) + " " + p.nombre());
  }

  /** La plataforma deja de estar ocupada por una misión. Con mutex. */
  private static void liberaPlataforma(EstadoPlataforma p) {
    p.mision = null;
    p.preparada = false;
    p.hiloListo = false;
    p.cancelando = false;
  }

  // =====================================================================================
  // COORDINADOR: asignación, reserva y autorización
  // =====================================================================================

  /**
   * Cuerpo del hilo Coordinador-centro. Patrón clásico de Condition:
   *
   * <pre>
   * lock
   *   while (!cerrado)
   *     si no he podido hacer nada → await (suelta el mutex y duerme)
   * unlock
   * </pre>
   *
   * Lo despiertan con cambioEstado.signalAll(): misión nueva, petición nueva, recursos,
   * permisos... Al despertar NO supone nada: vuelve a mirar el estado (por eso es un while).
   */
  private void bucleCoordinador() {
    mutex.lock();
    try {
      while (!cerrado) {
        boolean hecho = asigna() | autoriza(); // | (no ||): siempre se intentan las dos
        if (!hecho) cambioEstado.await();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      mutex.unlock();
    }
  }

  /**
   * Un paso de asignación. Con mutex. Devuelve true si ha cambiado algo.
   *
   * <ol>
   *   <li>Empareja misión (cabeza de la cola) con petición (cabeza de la FIFO de peticiones). La
   *       misión sale de la cola UNA vez y queda asignada a esa plataforma.
   *   <li>Reserva, en FIFO estricto, las asignadas que esperan recursos: todo o nada.
   * </ol>
   */
  private boolean asigna() {
    if (!enMarcha || parando || drenando) return false; // reposo o ronda cerrada: esperan
    boolean cambio = false;

    // 1. Emparejar cola + peticiones.
    while (!cola.isEmpty() && !peticiones.isEmpty()) {
      EstadoPlataforma p = peticiones.pollFirst();
      String id = cola.pollFirst(); // retirada atómica: nadie más la puede coger
      p.mision = id;
      p.preparada = false;
      esperandoRecursos.addLast(id);
      vistas.put(id, new VistaMissio(id, Estat.ESPERANT_RECURSOS, p.indice, 0, "Asignada"));
      registra("ASIGNA " + id + " " + p.nombre() + " R" + ronda);
      noLlena.signalAll(); // ha quedado un hueco en la cola
      cambio = true;
    }

    // 2. Reservar en orden. Si la primera no cabe, se para (las de detrás esperan su turno).
    while (!esperandoRecursos.isEmpty()) {
      String id = esperandoRecursos.peekFirst();
      Missio m = misiones.get(id);
      EstadoPlataforma p = consumidores.get(vistas.get(id).plataforma());
      if (!recursos.hayPara(m)) {
        vistas.put(id, new VistaMissio(id, Estat.ESPERANT_RECURSOS, p.indice, 0, causaEspera(m)));
        resumen = id + " espera recursos";
        break;
      }
      esperandoRecursos.pollFirst();
      recursos.reserva(m); // combustible + equipos JUNTOS
      enviaPrepara(p, m);
      cambio = true;
    }

    if (cambio) publica();
    return cambio;
  }

  private String causaEspera(Missio m) {
    if (recursos.disponible() < m.combustible())
      return "Falta combustible: necesita " + m.combustible() + ", hay " + recursos.disponible();
    return "Faltan equipos: necesita " + m.equips() + ", libres " + recursos.equiposLibres();
  }

  /**
   * Con mutex y con la reserva YA hecha. Deja PREPARA en la cola de órdenes del hijo: envia() no
   * bloquea y el write+flush lo hace el hilo Escritor sin el mutex. Encolar aquí fija el orden
   * comprometido de las órdenes de ese hijo.
   */
  private void enviaPrepara(EstadoPlataforma p, Missio m) {
    p.peticion = -1; // la petición queda servida
    vistas.put(m.id(), new VistaMissio(m.id(), Estat.PREPARANT, p.indice, 0, ""));
    resumen = m.id() + " → " + p.nombre();
    enviaRetenSiHace(p, m.id(), Protocolo.FASE_PREP); // solo pruebas; va ANTES de PREPARA
    boolean ok =
        p.conexion.envia(
            Protocolo.crea(Tipo.PREPARA, sesion, p.indice, m.id(), m.preparacioMs(), m.llancamentMs()));
    if (!ok) falloEnvioPrepara(p, m);
  }

  /**
   * PREPARA no ha entrado en la cola del hijo (conexión cerrada o cola llena): el hijo NO la ha
   * recibido, así que la reserva se puede devolver ya. Se resuelve una sola vez. Con mutex.
   */
  private void falloEnvioPrepara(EstadoPlataforma p, Missio m) {
    recursos.devuelve(m);
    vistas.put(
        m.id(), new VistaMissio(m.id(), Estat.FALLIDA, p.indice, 0, "No se ha podido enviar PREPARA"));
    liberaPlataforma(p);
    marcaCaida(p, "canal de órdenes no disponible");
    lanzaDestruccion(p);
    revisaRonda();
  }

  /**
   * Autoriza cohetes mientras haya permiso global y cohetes en la puerta. Con mutex.
   *
   * <p>Paso ATÓMICO (todo dentro de la misma sección crítica): consumir la reserva, ocupar un
   * permiso, liberar la plataforma y encolar ENCEN con un token nuevo. Desde aquí la misión ya
   * no se puede cancelar.
   */
  private boolean autoriza() {
    if (parando) return false; // cancellaLot bloquea las autorizaciones (P4)
    boolean cambio = false;
    while (cohetesAutorizados < LIMITE_COHETES && !colaEncendido.isEmpty()) {
      EstadoPlataforma p = colaEncendido.pollFirst();
      Missio m = misiones.get(p.mision);

      recursos.consume(m); // reservado → consumido; los equipos vuelven a estar libres
      cohetesAutorizados++;
      maxCohetesAutorizados = Math.max(maxCohetesAutorizados, cohetesAutorizados);
      String token = String.valueOf(++ultimoToken);
      vistas.put(m.id(), new VistaMissio(m.id(), Estat.EN_LLANCAMENT, p.indice, 0, ""));
      liberaPlataforma(p); // un cohete en vuelo ya NO ocupa su plataforma (I2)
      resumen = "Encendido de " + m.id() + " (" + p.nombre() + ")";

      enviaRetenSiHace(p, m.id(), Protocolo.FASE_VUELO); // solo pruebas; va ANTES de ENCEN
      boolean ok = p.conexion.envia(Protocolo.crea(Tipo.ENCEN, sesion, p.indice, m.id(), token));
      registra("ENCEN " + m.id() + " " + p.nombre());
      if (!ok) {
        // Ya está autorizada: el combustible se queda consumido. La misión y el permiso se
        // resolverán cuando se CONFIRME la muerte del hijo (alMorir, P3d), no antes.
        marcaCaida(p, "no se ha podido enviar ENCEN");
        lanzaDestruccion(p);
      }
      cambio = true;
    }
    if (cambio) {
      revisaRonda(); // si ya no queda nada por preparar, la ronda se cierra (DRENA)
      publica();
    }
    return cambio;
  }

  /** Mata el proceso de la plataforma y confirma su muerte, en un hilo y FUERA del mutex. */
  private static void lanzaDestruccion(EstadoPlataforma p) {
    ConexionPlataforma c = p.conexion;
    Thread t = new Thread(() -> destruyeSeguro(c), "Destruye-" + p.nombre());
    t.setDaemon(true);
    t.start();
  }

  private static void destruyeSeguro(ConexionPlataforma c) {
    try {
      c.destruye();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  // =====================================================================================
  // CANCELACIÓN, PARADA Y REINICIO
  // =====================================================================================

  @Override
  public void cancella(String id) {
    mutex.lock();
    try {
      validaAbierto();
      if (cancelaMision(id)) {
        revisaRonda();
        publica();
      }
    } finally {
      mutex.unlock();
    }
  }

  /**
   * Cancela una misión. Si aún no está en ningún hijo se cancela al momento; si está en
   * PREPARANT se pide al hijo (pideCancelacion). Devuelve true si ha cambiado algo. Con mutex.
   */
  private boolean cancelaMision(String id) {
    VistaMissio v = vistas.get(id);
    if (v == null) return false;
    switch (v.estat()) {
      case PENDENT -> {
        cola.remove(id);
        noLlena.signalAll(); // ha quedado un hueco en la cola
      }
      case ESPERANT_RECURSOS -> {
        // No tenía reservas (nunca hay reservas parciales): nada que devolver.
        // El hijo aún no ha recibido nada y sigue esperando: su petición vuelve a la FIFO.
        esperandoRecursos.remove(id);
        EstadoPlataforma p = consumidores.get(v.plataforma());
        liberaPlataforma(p);
        if (p.fase == Fase.LISTA && p.peticion >= 0) peticiones.addFirst(p);
        cambioEstado.signalAll(); // la siguiente de esperandoRecursos puede caber ahora
      }
      case PREPARANT -> {
        return pideCancelacion(consumidores.get(v.plataforma()), v);
      }
      case EN_LLANCAMENT, LLANCADA -> {
        resumen = "Cancelación demasiado tardía: " + id;
        return true;
      }
      default -> {
        return false; // CANCEL_LADA o FALLIDA: ya es terminal
      }
    }
    vistas.put(id, new VistaMissio(id, Estat.CANCEL_LADA, -1, 0, "Cancelada antes del encendido"));
    resumen = "Cancelada " + id;
    return true;
  }

  /**
   * Cancelación de una misión que YA está en un hijo (PREPARANT, también con el cohete en la
   * puerta). Con mutex, así que es atómica frente a autoriza():
   *
   * <ul>
   *   <li>Si autoriza() ya la encendió, ahora está EN_LLANCAMENT y aquí no se llega.
   *   <li>Si no, se saca de colaEncendido y ya no se autorizará nunca.
   * </ul>
   *
   * La reserva NO se devuelve aquí: se devuelve al recibir CANCEL_LADA (el hijo confirma).
   */
  private boolean pideCancelacion(EstadoPlataforma p, VistaMissio v) {
    if (p.cancelando) return false; // ya pedida: un segundo cancella() no hace nada
    p.cancelando = true;
    colaEncendido.remove(p);
    vistas.put(v.id(), new VistaMissio(v.id(), Estat.PREPARANT, p.indice, v.progres(), causaPreparando(p)));
    resumen = "Cancelando " + v.id();
    boolean ok = p.conexion.envia(Protocolo.crea(Tipo.CANCELLA, sesion, p.indice, v.id()));
    if (!ok) {
      // Canal roto: al confirmarse la muerte, alMorir() devolverá la reserva (antes del encendido).
      marcaCaida(p, "no se ha podido enviar CANCELLA");
      lanzaDestruccion(p);
    }
    return true;
  }

  /**
   * Cancela todo lo que aún no se ha encendido. Con mutex.
   *
   * <ul>
   *   <li>PENDENT y ESPERANT_RECURSOS: al momento (no tienen reserva).
   *   <li>PREPARANT: deja de poder autorizarse; la cancelación la hace el hijo al recibir
   *       ATURA_LOT o TANCA y la confirma con CANCEL_LADA (entonces se devuelve la reserva).
   *   <li>EN_LLANCAMENT: no se toca; el cohete termina su vuelo.
   * </ul>
   */
  private void cancelaLoNoEncendido() {
    for (String id : new ArrayList<>(vistas.keySet())) {
      VistaMissio v = vistas.get(id);
      switch (v.estat()) {
        case PENDENT, ESPERANT_RECURSOS -> cancelaMision(id);
        case PREPARANT -> {
          EstadoPlataforma p = consumidores.get(v.plataforma());
          if (!p.cancelando) {
            p.cancelando = true;
            colaEncendido.remove(p);
            vistas.put(
                id, new VistaMissio(id, Estat.PREPARANT, p.indice, v.progres(), causaPreparando(p)));
          }
        }
        default -> {}
      }
    }
  }

  /**
   * PARADA DEL LOTE (Fase 5, punto 2). Retorna enseguida.
   *
   * <p>Bloquea altas y autorizaciones (parando = true, que se publica como aturant), cancela lo
   * no encendido y envía ATURA_LOT: cada hijo cancela su preparación y su cohete de la puerta, y
   * hace join de los cohetes que ya vuelan antes de responder JOIN_COMPLET. Cuando todos han
   * respondido y no queda nada activo, reposo.
   */
  @Override
  public void cancellaLot() {
    mutex.lock();
    try {
      validaAbierto();
      if (!enMarcha) { // en reposo: solo hay pendientes que esperaban inicia()
        cancelaLoNoEncendido();
        resumen = "Lote cancelado";
        publica();
        return;
      }
      if (parando) return; // ya se está parando
      parando = true;
      cancelaLoNoEncendido();
      if (!drenando) { // si ya drenaba la ronda, los JOIN_COMPLET pendientes sirven igual
        drenando = true;
        pendientesJoin.clear();
        registra("ATURA_LOT R" + ronda);
        for (EstadoPlataforma p : consumidores) {
          if (p.fase != Fase.LISTA) continue;
          if (p.conexion.envia(
              Protocolo.crea(Tipo.ATURA_LOT, sesion, p.indice, Protocolo.SIN_MISION)))
            pendientesJoin.add(p);
          else {
            marcaCaida(p, "no se ha podido enviar ATURA_LOT");
            lanzaDestruccion(p);
          }
        }
      }
      resumen = "Parando el lote: esperando a los cohetes en vuelo";
      compruebaFinRonda(); // sin nada activo, reposo ya
      publica();
    } finally {
      mutex.unlock();
    }
  }

  /**
   * Nueva sesión, solo en reposo (Fase 5, punto 4). Los hijos sanos se REUTILIZAN: adoptan la
   * sesión nueva con la primera orden que reciban de ella, y el padre descarta cualquier
   * respuesta de la sesión anterior. Las plataformas cuyo proceso murió (muerte confirmada) se
   * sustituyen por un proceso nuevo.
   */
  @Override
  public void reinicia() {
    List<EstadoPlataforma> sustitutas = new ArrayList<>();
    mutex.lock();
    try {
      validaAbierto();
      if (enMarcha) throw new IllegalStateException("Para y espera antes de reiniciar");
      recursos.nuevaSesion(); // lanza excepción si aún hay reservas
      sesion++;
      misiones.clear();
      vistas.clear();
      cola.clear();
      parando = false;
      ronda = 1;
      drenando = false;
      pendientesJoin.clear();
      puntosControl.clear();
      for (int i = 0; i < consumidores.size(); i++) {
        EstadoPlataforma vieja = consumidores.get(i);
        if (vieja.fase == Fase.CAIDA && vieja.resuelta) {
          EstadoPlataforma nueva = new EstadoPlataforma(i);
          consumidores.set(i, nueva);
          sustitutas.add(nueva);
        }
      }
      resumen = "Nueva sesión vacía: combustible 100; plataformas y equipos conservados";
      noLlena.signalAll(); // los productores que esperan verán que la sesión ha cambiado
      cambioEstado.signalAll();
      publica();
    } finally {
      mutex.unlock();
    }
    sustitutas.forEach(this::lanzaHiloArranque); // FUERA del mutex
  }

  /**
   * FIN NATURAL DE LA RONDA (paso 1). Con mutex.
   *
   * <p>Si ninguna misión está pendiente, esperando recursos o preparándose (solo quedan cohetes
   * en vuelo o misiones terminadas), se CIERRA la ronda de forma atómica: las altas de ahora en
   * adelante esperan a la siguiente. Se envía DRENA a cada hijo para que haga join de sus cohetes.
   */
  private void revisaRonda() {
    if (!enMarcha || cerrado) return; // tras close() el final lo gestiona Cierre-centro
    if (drenando) {
      compruebaFinRonda(); // p. ej. llega el último CANCEL_LADA de una parada
      return;
    }
    boolean porPreparar =
        vistas.values().stream()
            .anyMatch(
                v ->
                    switch (v.estat()) {
                      case PENDENT, ESPERANT_RECURSOS, PREPARANT -> true;
                      default -> false;
                    });
    if (porPreparar) return; // una cola temporalmente vacía no acaba la ronda

    drenando = true;
    pendientesJoin.clear();
    registra("DRENA R" + ronda);
    for (EstadoPlataforma p : consumidores) {
      if (p.fase != Fase.LISTA) continue;
      if (p.conexion.envia(Protocolo.crea(Tipo.DRENA, sesion, p.indice, Protocolo.SIN_MISION, ronda)))
        pendientesJoin.add(p);
      else {
        marcaCaida(p, "no se ha podido enviar DRENA");
        lanzaDestruccion(p);
      }
    }
    resumen = "Ronda " + ronda + ": drenando (join de los cohetes)";
    compruebaFinRonda(); // sin hijos a los que esperar, termina ya
  }

  /**
   * FIN NATURAL DE LA RONDA (paso 2). Con mutex. Cuando TODOS los hijos han confirmado el join
   * (o han muerto y se han resuelto) y no queda ningún cohete en vuelo, la ronda termina:
   * si hay altas nuevas empieza la siguiente; si no, reposo.
   */
  private void compruebaFinRonda() {
    if (!drenando || !pendientesJoin.isEmpty()) return;
    boolean activa =
        vistas.values().stream()
            .anyMatch(v -> v.estat() == Estat.EN_LLANCAMENT || v.estat() == Estat.PREPARANT);
    if (activa) return; // cohetes en vuelo o cancelaciones sin confirmar
    drenando = false;
    registra("FIN_RONDA R" + ronda);
    if (!parando && !cola.isEmpty()) {
      ronda++;
      resumen = "Ronda " + ronda + " en marcha";
      cambioEstado.signalAll(); // el coordinador asigna las altas que esperaban
    } else {
      enMarcha = false;
      parando = false;
      resumen = "Sesión en reposo: añade misiones o crea una nueva sesión";
    }
  }

  // =====================================================================================
  // CIERRE
  // =====================================================================================

  /**
   * CIERRE (Fase 5, punto 5). Retorna enseguida (se llama desde JavaFX). Idempotente.
   *
   * <p>Bajo el mutex: bloquea las órdenes, cancela lo no encendido y despierta a todos los que
   * esperan. La limpieza (TANCA, waitFor, destroy) la hace el hilo "Cierre-centro", que NO es
   * daemon: la JVM no termina hasta que no queda ningún hijo vivo. Los receptores IPC siguen
   * activos hasta el final (CANCEL_LADA, FINAL y JOIN_COMPLET del cierre se procesan).
   */
  @Override
  public void close() {
    List<ConexionPlataforma> hijos = new ArrayList<>();
    long sesionFinal;
    mutex.lock();
    try {
      if (cerrado) return;
      cerrado = true;
      cancelaLoNoEncendido();
      parando = true;
      for (EstadoPlataforma p : consumidores) if (p.conexion != null) hijos.add(p.conexion);
      sesionFinal = sesion;
      resumen = "Cerrando: esperando a los procesos de plataforma";
      // Despertar a TODOS los que esperan: verán cerrado=true y saldrán.
      noLlena.signalAll();
      cambioEstado.signalAll();
      publica();
      hiloCierre = new Thread(() -> cierra(hijos, sesionFinal), "Cierre-centro");
      hiloCierre.setDaemon(false);
      hiloCierre.start(); // start() no bloquea
    } finally {
      mutex.unlock();
    }
  }

  /**
   * Cuerpo del hilo Cierre-centro. Todo FUERA del mutex salvo el final.
   *
   * <ol>
   *   <li>TANCA a cada hijo: cancela sus preparaciones, hace join de los cohetes ya autorizados,
   *       responde JOIN_COMPLET y termina.
   *   <li>waitFor con timeout; si no termina: destroy y luego destroyForcibly, confirmando la
   *       muerte.
   *   <li>Espera a que alMorir() haya resuelto las misiones de cada hijo y publica el ÚLTIMO
   *       snapshot (el consumido de los cohetes autorizados nunca se devuelve).
   * </ol>
   */
  private void cierra(List<ConexionPlataforma> hijos, long sesionFinal) {
    for (ConexionPlataforma c : hijos) enviaTanca(c, sesionFinal, c.plataforma());
    for (ConexionPlataforma c : hijos) {
      try {
        if (!c.espera(TIMEOUT_CIERRE_MS)) {
          log("P" + (c.plataforma() + 1) + " no termina tras TANCA: destroy");
          c.destruye();
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    mutex.lock();
    try {
      long nanos = TimeUnit.SECONDS.toNanos(5);
      while (nanos > 0
          && consumidores.stream().anyMatch(p -> p.conexion != null && !p.resuelta))
        nanos = cambioEstado.awaitNanos(nanos); // alMorir() avisa al resolver cada hijo
      enMarcha = false;
      parando = false;
      drenando = false;
      resumen = "Motor cerrado";
      finalizado = true;
      publica(); // último snapshot: el Publicador termina después de entregarlo
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      mutex.unlock();
    }
  }

  /** Solo pruebas: espera a que termine la limpieza del cierre. */
  boolean esperaCierre(long timeoutMs) throws InterruptedException {
    Thread t;
    mutex.lock();
    try {
      t = hiloCierre;
    } finally {
      mutex.unlock();
    }
    if (t == null) return false;
    t.join(timeoutMs);
    return !t.isAlive();
  }

  /** TANCA y cierre del stdin del hijo. Nunca con el mutex (es IPC). */
  private static void enviaTanca(ConexionPlataforma c, long sesion, int plataforma) {
    c.envia(Protocolo.crea(Tipo.TANCA, sesion, plataforma, Protocolo.SIN_MISION));
    c.cierraEntrada();
  }

  @Override
  public String nom() {
    return "Motor concurrente · procesos de plataforma e hilos de cohete";
  }

  /** Con mutex. */
  private void validaAbierto() {
    if (cerrado) throw new IllegalStateException("Motor cerrado");
  }

  /**
   * Modo silencioso para el banco de medidas y el estrés (T8): -Dmissio.silencio=true. Se pasa
   * también a los hijos. Los errores graves se siguen escribiendo directamente en stderr.
   */
  static boolean silencio() {
    return Boolean.getBoolean("missio.silencio");
  }

  private static void log(String texto) {
    if (silencio()) return;
    System.err.println("[padre " + ProcessHandle.current().pid() + "] " + texto);
  }

  // =====================================================================================
  // SNAPSHOTS
  // =====================================================================================

  /** Construye la foto con el mutex cogido → coherente (nadie cambia nada a medias). */
  private Snapshot construyeSnapshot() {
    int esperando =
        (int)
            vistas.values().stream()
                .filter(v -> v.estat() == Estat.PENDENT || v.estat() == Estat.ESPERANT_RECURSOS)
                .count();
    return new Snapshot(
        sesion,
        new ArrayList<>(vistas.values()), // el record hace List.copyOf: inmutable
        plataformas,
        Recursos.INICIAL,
        recursos.disponible(),
        recursos.reservado(),
        recursos.consumido(),
        recursos.equiposLibres(),
        esperando,
        enMarcha,
        parando,
        resumen,
        recursos.equiposTotales(),
        recursos.repuesto());
  }

  /** Con mutex: deja la foto actual en el buzón del publicador (no llama al receptor). */
  private void publica() {
    publicador.publica(construyeSnapshot(), finalizado);
  }

  // =====================================================================================
  // CONSULTAS PARA LAS PRUEBAS (cogen el mutex un instante)
  // =====================================================================================

  /** PIDs de las plataformas LISTA, en orden de plataforma. */
  List<Long> pidsListas() {
    mutex.lock();
    try {
      return consumidores.stream().filter(p -> p.fase == Fase.LISTA).map(p -> p.pid).toList();
    } finally {
      mutex.unlock();
    }
  }

  /** Espera (con timeout, sin espera activa) a que haya n plataformas LISTA. */
  boolean esperaPlataformasListas(int n, long timeoutMs) throws InterruptedException {
    long nanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    mutex.lock();
    try {
      while (consumidores.stream().filter(p -> p.fase == Fase.LISTA).count() < n) {
        if (nanos <= 0) return false;
        nanos = cambioEstado.awaitNanos(nanos);
      }
      return true;
    } finally {
      mutex.unlock();
    }
  }

  /** PID del proceso de la plataforma i (-1 si no ha llegado DISPONIBLE). */
  long pidPlataforma(int i) {
    mutex.lock();
    try {
      return i < consumidores.size() ? consumidores.get(i).pid : -1;
    } finally {
      mutex.unlock();
    }
  }

  /** Hilos de cohete registrados (copia). */
  List<HiloCohete> registroHilos() {
    mutex.lock();
    try {
      return List.copyOf(registroHilos);
    } finally {
      mutex.unlock();
    }
  }

  /** Apunta un evento y despierta a quien espere uno (esperaEvento). Con mutex. */
  private void registra(String evento) {
    eventos.add(evento);
    cambioEstado.signalAll();
  }

  /** Con mutex. Si una prueba pidió punto de control para esa misión y fase, envía RETEN. */
  private void enviaRetenSiHace(EstadoPlataforma p, String id, String fase) {
    if (puntosControl.remove(id + "/" + fase))
      p.conexion.envia(Protocolo.crea(Tipo.RETEN, sesion, p.indice, id, fase));
  }

  /** Pide un punto de control: la misión se parará al 50% de esa fase (PREP o VUELO). */
  void reten(String id, String fase) {
    mutex.lock();
    try {
      puntosControl.add(id + "/" + fase);
    } finally {
      mutex.unlock();
    }
  }

  /** Abre el punto de control de una misión retenida (envía LIBERA a su plataforma). */
  void libera(String id, String fase) {
    mutex.lock();
    try {
      EstadoPlataforma p = consumidores.get(vistas.get(id).plataforma());
      p.conexion.envia(Protocolo.crea(Tipo.LIBERA, sesion, p.indice, id, fase));
    } finally {
      mutex.unlock();
    }
  }

  /**
   * Espera (con timeout, sin espera activa) a que se registre un evento que empiece por el
   * prefijo. Devuelve el evento completo o null si se agota el tiempo.
   */
  String esperaEvento(String prefijo, long timeoutMs) throws InterruptedException {
    long nanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    mutex.lock();
    try {
      while (true) {
        for (String e : eventos) if (e.startsWith(prefijo)) return e;
        if (nanos <= 0) return null;
        nanos = cambioEstado.awaitNanos(nanos);
      }
    } finally {
      mutex.unlock();
    }
  }

  /** Eventos registrados en orden (copia). */
  List<String> eventos() {
    mutex.lock();
    try {
      return List.copyOf(eventos);
    } finally {
      mutex.unlock();
    }
  }

  /** Máximo de cohetes autorizados a la vez que se ha visto. */
  int maxCohetesAutorizados() {
    mutex.lock();
    try {
      return maxCohetesAutorizados;
    } finally {
      mutex.unlock();
    }
  }

  /**
   * Solo pruebas (T7): procesa una línea como si la hubiera enviado el hijo de esa plataforma.
   * Pasa por el mismo recibe() que los mensajes reales, así que se validan sesión, origen,
   * asignación y transición igual. Sirve para inyectar mensajes duplicados u obsoletos.
   */
  void inyecta(int indicePlataforma, String linea) {
    EstadoPlataforma p;
    mutex.lock();
    try {
      p = consumidores.get(indicePlataforma);
    } finally {
      mutex.unlock();
    }
    recibe(p, Protocolo.analiza(linea));
  }
}
