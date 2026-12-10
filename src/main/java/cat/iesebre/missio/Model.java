package cat.iesebre.missio;

import java.util.List;

/**
 * MODELO DE DATOS. Solo contiene tipos inmutables (enum y records): no tiene lógica ni
 * depende de JavaFX. Como son inmutables, se pueden pasar de un hilo a otro sin peligro (el motor
 * los crea y la interfaz los lee). Todas las clases hacen "import static Model.*" para usarlos
 * directamente como Estat, Missio, VistaMissio y Snapshot.
 */
public final class Model {
  /** Constructor privado: esta clase solo agrupa tipos, no se instancia. */
  private Model() {}

  // =====================================================================================
  // ESTADOS DE UNA MISIÓN
  // =====================================================================================

  /**
   * Ciclo de vida de una misión:
   *
   * <pre>
   * PENDENT ──► ESPERANT_RECURSOS ──► PREPARANT ──► EN_LLANCAMENT ──► LLANCADA
   *    │               │                  │               │
   *    └───────────────┴──────────────────┴──► CANCEL_LADA │ (solo antes del encendido)
   *                                                        └──► FALLIDA (error tras encender)
   * </pre>
   *
   * LLANCADA, CANCEL_LADA y FALLIDA son TERMINALES: una misión acaba en uno solo de ellos.
   */
  public enum Estat {
    PENDENT, // en la cola, esperando que una plataforma la pida
    ESPERANT_RECURSOS, // asignada, pero falta combustible o equipos (sin reservas parciales)
    PREPARANT, // recursos reservados; ocupa la plataforma mientras se prepara
    EN_LLANCAMENT, // encendida: combustible consumido, plataforma libre, cohete en vuelo
    LLANCADA, // terminal: vuelo completado
    CANCEL_LADA, // terminal: cancelada antes del encendido (no consume combustible)
    FALLIDA // terminal: error (p. ej. muere el proceso hijo); conserva lo consumido
  }

  // =====================================================================================
  // MISIÓN (datos de entrada)
  // =====================================================================================

  /**
   * Datos de una misión, tal como la crea el productor.
   *
   * @param id identificador único en la sesión (p. ej. "M-01")
   * @param combustible unidades de combustible que necesita (≥ 1)
   * @param equips equipos técnicos que necesita durante la preparación (1–100)
   * @param preparacioMs duración de la preparación en ms (se sortea UNA vez al crearla)
   * @param llancamentMs duración del vuelo en ms
   */
  public record Missio(String id, int combustible, int equips, int preparacioMs, int llancamentMs) {
    /** Constructor compacto: valida los datos. Es imposible crear una Missio inválida. */
    public Missio {
      if (id == null
          || id.isBlank()
          || combustible < 1
          || equips < 1
          || equips > 100
          || preparacioMs < 1
          || llancamentMs < 1) throw new IllegalArgumentException("Missió invàlida");
    }
  }

  // =====================================================================================
  // VISTA DE UNA MISIÓN (estado actual, para la interfaz)
  // =====================================================================================

  /**
   * Cómo está una misión en este momento.
   *
   * @param id identificador de la misión
   * @param estat estado actual
   * @param plataforma índice 0-based (0 = P1). -1 = no asignada. En PREPARANT la ocupa; en
   *     EN_LLANCAMENT/LLANCADA solo indica de dónde salió (ya no la ocupa)
   * @param progres porcentaje 0–100 de la FASE actual (vuelve a 0 al pasar a lanzamiento)
   * @param causa texto explicativo (motivo de espera, cancelación o error); "" si no hay
   */
  public record VistaMissio(String id, Estat estat, int plataforma, int progres, String causa) {}

  // =====================================================================================
  // SNAPSHOT (foto completa del sistema)
  // =====================================================================================

  /**
   * Foto inmutable y coherente de todo el estado del motor en un instante. El motor la publica
   * con el receptor de observa() y las dos ventanas la dibujan.
   *
   * <p>Invariante de combustible (I1): inicial + reposat = disponible + reservat + consumit.
   *
   * @param sessio número de sesión (sube con cada reinicia)
   * @param missions vista de todas las misiones de la sesión
   * @param plataformes número de plataformas
   * @param inicial combustible inicial de la sesión (100)
   * @param disponible combustible libre
   * @param reservat combustible reservado por misiones en preparación
   * @param consumit combustible gastado por misiones ya encendidas
   * @param equipsLliures equipos libres
   * @param cua misiones esperando (PENDENT o ESPERANT_RECURSOS)
   * @param enMarxa hay trabajo en curso; false = reposo, es seguro reiniciar
   * @param aturant se está parando el lote (esperando a los cohetes en vuelo)
   * @param resum texto resumen para la interfaz
   * @param equipsTotals equipos totales (libres + ocupados)
   * @param reposat combustible repuesto acumulado en la sesión
   */
  public record Snapshot(
      long sessio,
      List<VistaMissio> missions,
      int plataformes,
      int inicial,
      int disponible,
      int reservat,
      int consumit,
      int equipsLliures,
      int cua,
      boolean enMarxa,
      boolean aturant,
      String resum,
      int equipsTotals,
      int reposat) {
    /**
     * Copia defensiva: List.copyOf crea una lista inmutable. Así, aunque el motor siga
     * modificando su lista, este snapshot no cambia.
     */
    public Snapshot {
      missions = List.copyOf(missions);
    }

    /** true si la sesión está en reposo (no queda trabajo en curso). */
    public boolean acabat() {
      return !enMarxa;
    }
  }
}
