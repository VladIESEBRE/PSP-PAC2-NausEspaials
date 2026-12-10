package cat.iesebre.missio;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

/**
 * PROTOCOLO IPC entre el padre (MotorConcurrent) y los hijos (PlataformaConsumer).
 *
 * <p>Cada mensaje es UNA línea de texto UTF-8:
 *
 * <pre>
 * TIPO;sesion;plataforma;mision[;extra1;extra2...]
 * </pre>
 *
 * Esta clase solo convierte mensajes a texto (formatea) y texto a mensajes (analiza). No lee ni
 * escribe en ningún stream: así se puede probar sin procesos. Documentación completa en
 * docs/PROTOCOL.md.
 *
 * <p>Los nombres de los tipos (PREPARA, ENCEN, DEMANA_MISSIO...) son los que fija el enunciado.
 */
public final class Protocolo {
  private Protocolo() {}

  /** Separador de campos. */
  public static final String SEP = ";";

  /** Valor del campo mision cuando el mensaje no se refiere a ninguna misión. */
  public static final String SIN_MISION = "-";

  /** Fases de los puntos de control de las pruebas (RETEN, LIBERA, RETENIDO). */
  public static final String FASE_PREP = "PREP";

  public static final String FASE_VUELO = "VUELO";

  /** IDs válidos de misión: sin ';', espacios ni saltos de línea. */
  private static final Pattern ID_VALIDO = Pattern.compile("[A-Za-z0-9_.\\-]{1,40}");

  // =====================================================================================
  // TIPOS DE MENSAJE
  // =====================================================================================

  /**
   * Tipos de mensaje con el número de campos extra de cada uno. Las ÓRDENES van del padre al
   * hijo; las RESPUESTAS, del hijo al padre.
   */
  public enum Tipo {
    // ---- Órdenes (padre → hijo) ----
    PREPARA(2, true), // preparacionMs, lanzamientoMs
    ENCEN(1, true), // token
    CANCELLA(0, true),
    DRENA(1, true), // ronda
    ATURA_LOT(0, true),
    TANCA(0, true),
    RETEN(1, true), // fase (PREP o VUELO). Solo pruebas: punto de control
    LIBERA(1, true), // fase. Solo pruebas: abre el punto de control
    // ---- Respuestas (hijo → padre) ----
    DISPONIBLE(1, false), // pid
    DEMANA_MISSIO(1, false), // idPeticion
    PROGRES_PREPARACIO(1, false), // porcentaje
    PREPARADA(0, false),
    FIL_A_PUNT(2, false), // nombreHilo, pid
    PROGRES_COET(1, false), // porcentaje
    FINAL(1, false), // nombreHilo
    CANCEL_LADA(0, false),
    JOIN_COMPLET(1, false), // nº de hilos recogidos
    ERROR(1, false), // causa
    RETENIDO(1, false); // fase. Solo pruebas: el hilo está parado en el punto de control

    /** Número de campos extra (después de mision). */
    public final int extras;

    /** true si es una orden del padre al hijo. */
    public final boolean orden;

    Tipo(int extras, boolean orden) {
      this.extras = extras;
      this.orden = orden;
    }
  }

  // =====================================================================================
  // MENSAJE
  // =====================================================================================

  /**
   * Un mensaje del protocolo, ya validado. Es inmutable.
   *
   * @param tipo tipo de mensaje
   * @param sesion número de sesión
   * @param plataforma índice 0-based de la plataforma
   * @param mision ID de misión o "-" (SIN_MISION)
   * @param extras campos extra (exactamente tipo.extras)
   */
  public record Mensaje(Tipo tipo, long sesion, int plataforma, String mision, List<String> extras) {

    /** Valida que el mensaje se pueda convertir en una línea correcta. */
    public Mensaje {
      if (tipo == null) throw new IllegalArgumentException("Tipo nulo");
      if (sesion < 0) throw new IllegalArgumentException("Sesión negativa");
      if (plataforma < 0) throw new IllegalArgumentException("Plataforma negativa");
      if (mision == null || !(mision.equals(SIN_MISION) || idValido(mision)))
        throw new IllegalArgumentException("ID de misión inválido: " + mision);
      extras = List.copyOf(extras);
      if (extras.size() != tipo.extras)
        throw new IllegalArgumentException(
            tipo + " necesita " + tipo.extras + " extras y tiene " + extras.size());
      for (String e : extras)
        if (e.isEmpty() || e.contains(SEP) || e.contains("\n") || e.contains("\r"))
          throw new IllegalArgumentException("Campo extra inválido: " + e);
    }

    /** Convierte el mensaje en una línea de texto (sin el '\n' final). */
    public String formatea() {
      StringBuilder sb = new StringBuilder();
      sb.append(tipo).append(SEP).append(sesion).append(SEP).append(plataforma).append(SEP);
      sb.append(mision);
      for (String e : extras) sb.append(SEP).append(e);
      return sb.toString();
    }

    /** true si el mensaje se refiere a una misión concreta. */
    public boolean tieneMision() {
      return !mision.equals(SIN_MISION);
    }

    /** Campo extra i como texto. */
    public String extra(int i) {
      return extras.get(i);
    }

    /** Campo extra i como int. */
    public int extraEntero(int i) {
      return Integer.parseInt(extras.get(i));
    }

    /** Campo extra i como long. */
    public long extraLargo(int i) {
      return Long.parseLong(extras.get(i));
    }

    @Override
    public String toString() {
      return formatea();
    }
  }

  // =====================================================================================
  // CREAR Y ANALIZAR
  // =====================================================================================

  /**
   * Crea un mensaje. Los extras pueden ser de cualquier tipo (se convierten con toString).
   * Ejemplo: Protocolo.crea(Tipo.PREPARA, 1, 0, "M-01", 2300, 1800)
   */
  public static Mensaje crea(Tipo tipo, long sesion, int plataforma, String mision, Object... extras) {
    List<String> textos = new ArrayList<>();
    for (Object o : extras) textos.add(String.valueOf(o));
    return new Mensaje(tipo, sesion, plataforma, mision, textos);
  }

  /**
   * Convierte una línea en un mensaje. Lanza IllegalArgumentException si la línea no es válida
   * (tipo desconocido, número de campos incorrecto, números mal formados...). Quien lee la línea
   * debe capturarla, registrarla en el log y descartar el mensaje.
   */
  public static Mensaje analiza(String linea) {
    if (linea == null || linea.isBlank()) throw new IllegalArgumentException("Línea vacía");
    String[] partes = linea.strip().split(SEP, -1); // -1: conserva campos vacíos para detectarlos
    if (partes.length < 4) throw new IllegalArgumentException("Demasiado pocos campos: " + linea);
    Tipo tipo;
    try {
      tipo = Tipo.valueOf(partes[0]);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Tipo desconocido: " + partes[0]);
    }
    if (partes.length != 4 + tipo.extras)
      throw new IllegalArgumentException("Número de campos incorrecto para " + tipo + ": " + linea);
    long sesion;
    int plataforma;
    try {
      sesion = Long.parseLong(partes[1]);
      plataforma = Integer.parseInt(partes[2]);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Sesión o plataforma no numérica: " + linea);
    }
    List<String> extras = Arrays.asList(partes).subList(4, partes.length);
    return new Mensaje(tipo, sesion, plataforma, partes[3], extras);
  }

  // =====================================================================================
  // UTILIDADES
  // =====================================================================================

  /** true si el ID se puede enviar por el protocolo. */
  public static boolean idValido(String id) {
    return id != null && ID_VALIDO.matcher(id).matches();
  }

  /**
   * Limpia un texto libre (p. ej. la causa de un ERROR) para que quepa en un campo: cambia ';' y
   * saltos de línea. Si queda vacío devuelve "?".
   */
  public static String limpiaTexto(String texto) {
    if (texto == null) return "?";
    String limpio = texto.replace(SEP, ",").replaceAll("[\\r\\n]+", " ").strip();
    return limpio.isEmpty() ? "?" : limpio;
  }
}
