package cat.iesebre.missio;

/**
 * Lo que el PADRE sabe de UN consumidor (una plataforma = un proceso hijo).
 *
 * <p>Es solo un contenedor de datos SIN sincronización propia: todos sus campos se leen y
 * escriben con el mutex de MotorConcurrent cogido.
 */
final class EstadoPlataforma {

  enum Fase {
    ARRANCANDO, // proceso lanzado, aún no ha llegado DISPONIBLE (no se le asigna nada)
    LISTA, // DISPONIBLE recibido: puede consumir misiones
    CAIDA // no arrancó, timeout o el proceso ha muerto
  }

  /** Índice 0-based (P1 = 0). */
  final int indice;

  Fase fase = Fase.ARRANCANDO;

  /** Canal con el hijo. null hasta que el proceso ha arrancado. */
  ConexionPlataforma conexion;

  /** PID que el hijo anuncia en DISPONIBLE (-1 = todavía no). */
  long pid = -1;

  /** ID de la DEMANA_MISSIO pendiente (-1 = ninguna). Como máximo una por consumidor. */
  long peticion = -1;

  /** Misión que ocupa la plataforma (ESPERANT_RECURSOS o PREPARANT). null = libre. */
  String mision = null;

  /** PREPARADA recibida para esa misión. */
  boolean preparada = false;

  /** FIL_A_PUNT recibido: su cohete espera ENCEN en la puerta (máximo 1 por plataforma). */
  boolean hiloListo = false;

  /** CANCELLA enviado: se espera CANCEL_LADA. Mientras tanto NO se puede autorizar. */
  boolean cancelando = false;

  /** Motivo de la caída, si la hay. */
  String causa = "";

  /** true cuando, tras confirmar su muerte, sus misiones ya se han resuelto (solo una vez). */
  boolean resuelta = false;

  EstadoPlataforma(int indice) {
    this.indice = indice;
  }

  /** "P1", "P2"... */
  String nombre() {
    return "P" + (indice + 1);
  }
}
