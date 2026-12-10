package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;

/**
 * RECURSOS GLOBALES del centro: combustible y equipos técnicos.
 *
 * <p>NO tiene lock propio: todos sus métodos se llaman con el mutex de MotorConcurrent cogido.
 * Así "comprobar + reservar" es atómico junto con el resto del estado (cola, asignaciones...).
 * Un synchronized aquí no bastaría: la sección crítica es más grande que esta clase.
 *
 * <p>Invariante I1: INICIAL + repuesto = disponible + reservado + consumido, todo ≥ 0, y
 * equiposLibres + equipos reservados = equiposTotales.
 */
final class Recursos {

  static final int INICIAL = 100;
  static final int MAX_EQUIPOS = 100;
  static final int MAX_REPOSICION = 100_000;
  static final int MAX_REPUESTO = 1_000_000;

  private int disponible = INICIAL;
  private int reservado = 0;
  private int consumido = 0;
  private int repuesto = 0;
  private int equiposTotales;
  private int equiposLibres;

  Recursos(int equiposIniciales) {
    if (equiposIniciales < 1 || equiposIniciales > MAX_EQUIPOS)
      throw new IllegalArgumentException("Equipos iniciales fuera de rango");
    equiposTotales = equiposLibres = equiposIniciales;
  }

  // =====================================================================================
  // RESERVA CONJUNTA (todo o nada)
  // =====================================================================================

  /** ¿Hay combustible Y equipos para esta misión? */
  boolean hayPara(Missio m) {
    return disponible >= m.combustible() && equiposLibres >= m.equips();
  }

  /** Reserva combustible y equipos JUNTOS. Si falta algo, no reserva nada (sin parciales). */
  void reserva(Missio m) {
    if (!hayPara(m)) throw new IllegalStateException("Recursos insuficientes para " + m.id());
    disponible -= m.combustible();
    reservado += m.combustible();
    equiposLibres -= m.equips();
  }

  /** Cancelada o fallida ANTES del encendido: la reserva vuelve a estar disponible. */
  void devuelve(Missio m) {
    compruebaReserva(m);
    reservado -= m.combustible();
    disponible += m.combustible();
    equiposLibres += m.equips();
  }

  /** ENCEN autorizado: el combustible pasa a consumido (no vuelve nunca) y se liberan equipos. */
  void consume(Missio m) {
    compruebaReserva(m);
    reservado -= m.combustible();
    consumido += m.combustible();
    equiposLibres += m.equips();
  }

  /** Detecta liberar dos veces la misma reserva (error de programación). */
  private void compruebaReserva(Missio m) {
    if (reservado < m.combustible() || equiposLibres + m.equips() > equiposTotales)
      throw new IllegalStateException("No hay ninguna reserva de " + m.id() + " que liberar");
  }

  // =====================================================================================
  // AMPLIACIONES
  // =====================================================================================

  /** Reposición: suma a disponible y a repuesto (1–100.000; acumulado máx. 1.000.000). */
  void repone(int n) {
    if (n < 1 || n > MAX_REPOSICION || repuesto > MAX_REPUESTO - n) // resta: evita overflow
      throw new IllegalArgumentException("Reposición: 1–100.000; máximo acumulado 1.000.000");
    disponible += n;
    repuesto += n;
  }

  /** Suma equipos totales y libres (total máx. 100). */
  void anadeEquipos(int n) {
    if (n < 1 || n > MAX_EQUIPOS - equiposTotales)
      throw new IllegalArgumentException(
          "Entre 1 y " + (MAX_EQUIPOS - equiposTotales) + " equipos nuevos");
    equiposTotales += n;
    equiposLibres += n;
  }

  /** Nueva sesión: combustible a 100, repuesto a 0. Los equipos se conservan. */
  void nuevaSesion() {
    if (reservado != 0 || equiposLibres != equiposTotales)
      throw new IllegalStateException("Todavía hay reservas activas");
    disponible = INICIAL;
    consumido = 0;
    repuesto = 0;
  }

  /** Comprueba la invariante I1. */
  boolean balanceCorrecto() {
    return INICIAL + repuesto == disponible + reservado + consumido
        && disponible >= 0
        && reservado >= 0
        && equiposLibres >= 0
        && equiposLibres <= equiposTotales;
  }

  // =====================================================================================
  // CONSULTAS
  // =====================================================================================

  int disponible() {
    return disponible;
  }

  int reservado() {
    return reservado;
  }

  int consumido() {
    return consumido;
  }

  int repuesto() {
    return repuesto;
  }

  int equiposTotales() {
    return equiposTotales;
  }

  int equiposLibres() {
    return equiposLibres;
  }
}
