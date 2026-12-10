package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;

import java.util.concurrent.atomic.AtomicReference;
import javafx.animation.AnimationTimer;
import javafx.application.Application;
import javafx.fxml.FXMLLoader;
import javafx.scene.Scene;
import javafx.stage.Stage;

/**
 * APLICACIÓN JavaFX (punto de entrada). Crea UN motor y DOS ventanas (centro de control y
 * naves) que comparten ese motor. Cómo llega el estado del motor a la pantalla:
 *
 * <pre>
 *  hilos del motor ──observa──► AtomicReference "pendent" (guarda solo el ÚLTIMO snapshot)
 *                                         │
 *  AnimationTimer (hilo JavaFX, ~cada 50 ms) ──getAndSet(null)──► mostra() en las 2 ventanas
 * </pre>
 *
 * Así el motor nunca toca controles gráficos (solo se pueden tocar desde el hilo de JavaFX) y,
 * si llegan muchos snapshots seguidos, solo se pinta el más reciente.
 */
public class SimuladorApp extends Application {

  // =====================================================================================
  // ESTADO
  // =====================================================================================

  /** El único motor de la aplicación (demo o concurrente). */
  private Motor motor;

  /** Temporizador de refresco que se ejecuta en el hilo de JavaFX en cada frame. */
  private AnimationTimer refresc;

  /** Evita cerrar dos veces (cerrar cualquiera de las dos ventanas cierra ambas). */
  private boolean tancant;

  /**
   * Buzón del último snapshot. AtomicReference es seguro entre hilos: el motor escribe (set) desde
   * sus hilos y el hilo JavaFX lee y vacía (getAndSet(null)) sin necesidad de locks.
   */
  private final AtomicReference<Snapshot> pendent = new AtomicReference<>();

  // =====================================================================================
  // ARRANQUE
  // =====================================================================================

  /** JavaFX llama a start() al arrancar. "control" es la ventana principal que crea JavaFX. */
  @Override
  public void start(Stage control) throws Exception {
    // --- 1. Crear el motor según --motor=demo|concurrent (por defecto demo) ---
    motor = FabricaMotor.crea(getParameters().getNamed().getOrDefault("motor", "demo"));

    // --- 2. Ventana del centro de control (DI): control.fxml + ControlController ---
    FXMLLoader loader = new FXMLLoader(getClass().getResource("control.fxml"));
    Scene scene = new Scene(loader.load(), 1100, 790);
    scene.getStylesheets().add(getClass().getResource("estil.css").toExternalForm());
    ControlController controller = loader.getController();
    controller.connecta(motor);

    // --- 3. Ventana de las naves: naus.fxml + NausController ---
    FXMLLoader celLoader = new FXMLLoader(getClass().getResource("naus.fxml"));
    Scene celScene = new Scene(celLoader.load(), 640, 580);
    celScene.getStylesheets().add(getClass().getResource("estil.css").toExternalForm());
    NausController naus = celLoader.getController();
    naus.connecta(motor);

    // --- 4. Configurar las dos ventanas (Stage) ---
    Stage cel = new Stage();
    cel.setTitle("Naus espacials · Visualització");
    cel.setScene(celScene);
    control.setTitle("Missió concurrent · Centre de control");
    control.setScene(scene);
    control.setMinWidth(900);
    control.setMinHeight(650);
    cel.setMinWidth(480);
    cel.setMinHeight(400);

    // --- 5. Registrar el ÚNICO receptor del motor: guarda el snapshot en el buzón ---
    motor.observa(pendent::set);

    // --- 6. Temporizador de refresco (hilo JavaFX) ---
    refresc =
        new AnimationTimer() {
          private long anterior; // instante del último refresco (ns)

          public void handle(long now) {
            if (anterior == 0) anterior = now;
            if (now - anterior < 50_000_000) return; // como máximo cada 50 ms
            int delta = (int) Math.min(250, (now - anterior) / 1_000_000); // ms transcurridos
            anterior = now;
            // Solo la demo necesita que alguien le avance el reloj.
            if (motor instanceof MotorDemo demo) demo.pas(delta);
            // Recoger el último snapshot (si hay) y pintarlo en las dos ventanas.
            Snapshot s = pendent.getAndSet(null);
            if (s != null) {
              controller.mostra(s);
              naus.mostra(s);
            }
          }
        };

    // --- 7. Cerrar cualquiera de las dos ventanas cierra ambas ---
    control.setOnCloseRequest(
        e -> {
          e.consume(); // evita el cierre automático; lo gestionamos en tanca()
          tanca(control, cel);
        });
    cel.setOnCloseRequest(
        e -> {
          e.consume();
          tanca(control, cel);
        });

    // --- 8. Mostrar y arrancar ---
    control.show();
    cel.show();
    refresc.start();
  }

  // =====================================================================================
  // CIERRE
  // =====================================================================================

  /**
   * Cierra la aplicación una sola vez: para el refresco, pide al motor que se cierre (debe
   * retornar enseguida) y oculta las dos ventanas.
   */
  private void tanca(Stage a, Stage b) {
    if (tancant) return;
    tancant = true;
    refresc.stop();
    motor.close();
    a.hide();
    b.hide();
  }

  /** JavaFX llama a stop() al terminar la aplicación. Cierra el motor si aún no se ha hecho. */
  @Override
  public void stop() {
    if (refresc != null) refresc.stop();
    if (motor != null && !tancant) motor.close();
  }

  // =====================================================================================
  // MAIN
  // =====================================================================================

  /** Punto de entrada: launch() arranca JavaFX, que llamará a start(). */
  public static void main(String[] args) {
    launch(args);
  }
}
