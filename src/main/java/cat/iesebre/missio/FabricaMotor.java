package cat.iesebre.missio;

/**
 * FÁBRICA de motores: elige la implementación según el argumento --motor.
 *
 * <ul>
 *   <li>mvn javafx:run → "demo" (por defecto) → MotorDemo
 *   <li>mvn javafx:run -Djavafx.args="--motor=concurrent" → MotorConcurrent
 * </ul>
 *
 * No hace falta modificarla: cuando MotorConcurrent esté hecho, ya se podrá seleccionar.
 */
public final class FabricaMotor {
  /** Constructor privado: solo tiene métodos estáticos. */
  private FabricaMotor() {}

  /** Crea el motor indicado por "mode" o lanza excepción si el nombre no existe. */
  public static Motor crea(String mode) {
    return switch (mode) {
      case "demo" -> new MotorDemo();
      case "concurrent" -> new MotorConcurrent();
      default -> throw new IllegalArgumentException("Motor desconegut: " + mode);
    };
  }
}
