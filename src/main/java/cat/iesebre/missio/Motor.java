package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;

import java.util.*;
import java.util.function.Consumer;

/**
 * CONTRATO entre el motor y la interfaz. Lo implementan MotorDemo (secuencial, ya hecho)
 * y MotorConcurrent (lo que hay que programar). Reglas que debe cumplir cualquier motor:
 *
 * <ul>
 *   <li>Las órdenes se llaman desde el hilo de JavaFX → deben RETORNAR RÁPIDO (sin sleep, join,
 *       waitFor ni lecturas IPC bloqueantes).
 *   <li>Solo hay UN receptor de snapshots; las publicaciones van en orden y FUERA del mutex.
 *   <li>Los errores se comunican con excepciones: IllegalArgumentException (datos inválidos) o
 *       IllegalStateException (no se puede en este momento). La interfaz muestra su mensaje.
 *   <li>Extiende AutoCloseable: se puede usar con try-with-resources (útil en las pruebas).
 * </ul>
 */
public interface Motor extends AutoCloseable {

  // =====================================================================================
  // OBSERVACIÓN
  // =====================================================================================

  /** Registra el receptor de snapshots y publica inmediatamente el estado inicial. */
  void observa(Consumer<Snapshot> receptor);

  // =====================================================================================
  // EJECUCIÓN
  // =====================================================================================

  /** Pone en marcha las misiones pendientes. Llamarlo dos veces es inocuo; no crea misiones. */
  void inicia();

  // =====================================================================================
  // ALTAS (productor y recursos)
  // =====================================================================================

  /** Añade una plataforma (máx. 12). En el motor concurrente: un proceso hijo nuevo. */
  void afegeixPlataforma();

  /** Aumenta los equipos totales y libres (total máx. 100). Despierta esperas de recursos. */
  void afegeixEquips(int quantitat);

  /** Suma a disponible y a reposat (1–100.000; acumulado máx. 1.000.000). Despierta esperas. */
  void reompleCombustible(int unitats);

  /** PRODUCTOR: admite el lote entero o lo rechaza entero (atómico). Nunca espera. */
  void afegeixMissions(List<Missio> missions);

  // =====================================================================================
  // CANCELACIÓN, PARADA Y REINICIO
  // =====================================================================================

  /** Cancela una misión si aún no ha sido autorizada para encender. */
  void cancella(String id);

  /** Para el lote: cancela lo no encendido y deja terminar los cohetes en vuelo. */
  void cancellaLot();

  /** Nueva sesión (solo en reposo): sessio++, borra misiones, combustible 100, reposat 0. */
  void reinicia();

  // =====================================================================================
  // CIERRE E INFORMACIÓN
  // =====================================================================================

  /** Inicia el cierre y retorna enseguida; la limpieza (join, waitFor) va en otro hilo. */
  void close();

  /** Nombre descriptivo del motor. */
  String nom();
}
