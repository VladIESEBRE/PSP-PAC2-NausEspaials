package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;

/** Controlador del centro de control: pendiente de DI (otra asignatura). */
public final class ControlController {
  private Motor motor;
  private Snapshot actual;

  public void connecta(Motor motor) {
    this.motor = motor;
  }

  public void mostra(Snapshot snapshot) {
    actual = snapshot;
  }
}
