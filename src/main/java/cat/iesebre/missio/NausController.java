package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;

import javafx.fxml.FXML;
import javafx.scene.canvas.Canvas;
import javafx.scene.canvas.GraphicsContext;
import javafx.scene.control.*;
import javafx.scene.layout.Pane;
import javafx.scene.paint.Color;

/**
 * CONTROLADOR de la ventana de las naves (naus.fxml). Ya está terminado: no hay que
 * modificarlo. Solo LEE snapshots y llama a 3 órdenes del motor: inicia, cancella y cancellaLot.
 * La altura de cada cohete se calcula a partir del % de progreso del snapshot.
 */
public final class NausController {

  // =====================================================================================
  // COMPONENTES FXML (los inyecta JavaFX por su fx:id en naus.fxml)
  // =====================================================================================

  @FXML private Canvas canvas; // lienzo donde se dibujan plataformas y cohetes
  @FXML private Pane espai; // contenedor del canvas (el canvas se adapta a su tamaño)
  @FXML private Label recursos, info; // línea de recursos y línea de detalle/mensajes
  @FXML private ComboBox<String> seleccio; // selector de misión
  @FXML private Button inicia, cancella, atura; // botones de órdenes

  // =====================================================================================
  // ESTADO
  // =====================================================================================

  private Motor motor; // motor compartido (lo pasa SimuladorApp)
  private Snapshot actual; // último snapshot recibido

  // =====================================================================================
  // INICIALIZACIÓN Y CONEXIÓN
  // =====================================================================================

  /** JavaFX lo llama tras cargar el FXML: ajusta el canvas al panel y escucha la selección. */
  @FXML
  private void initialize() {
    canvas.widthProperty().bind(espai.widthProperty());
    canvas.heightProperty().bind(espai.heightProperty());
    canvas.widthProperty().addListener(o -> dibuixa());
    canvas.heightProperty().addListener(o -> dibuixa());
    seleccio.valueProperty().addListener(o -> detall());
  }

  /** SimuladorApp le pasa el motor al arrancar. */
  public void connecta(Motor motor) {
    this.motor = motor;
  }

  // =====================================================================================
  // PRESENTACIÓN DEL ESTADO
  // =====================================================================================

  /**
   * Pinta un snapshot (se llama en el hilo JavaFX). Conserva la misión seleccionada si sigue
   * existiendo en la misma sesión, actualiza los recursos y habilita/deshabilita botones.
   */
  public void mostra(Snapshot s) {
    // Recordar la selección solo si seguimos en la misma sesión
    String id = actual != null && actual.sessio() == s.sessio() ? seleccio.getValue() : null;
    actual = s;
    // Actualizar la lista del ComboBox solo si ha cambiado (evita parpadeos)
    var ids = s.missions().stream().map(VistaMissio::id).toList();
    if (!seleccio.getItems().equals(ids)) seleccio.getItems().setAll(ids);
    if (id != null && ids.contains(id)) seleccio.setValue(id);
    else seleccio.getSelectionModel().clearSelection();
    recursos.setText(
        "Plataformes: "
            + s.plataformes()
            + " · Combustible: "
            + s.disponible()
            + " · Equips: "
            + s.equipsLliures()
            + "/"
            + s.equipsTotals()
            + " · Cua: "
            + s.cua());
    // Habilitar botones según el estado
    inicia.setDisable(s.enMarxa() || s.cua() == 0);
    atura.setDisable(!s.enMarxa() || s.aturant());
    detall();
    dibuixa();
  }

  /** Devuelve la VistaMissio de la misión seleccionada en el ComboBox, o null. */
  private VistaMissio seleccionada() {
    return actual == null
        ? null
        : actual.missions().stream()
            .filter(v -> v.id().equals(seleccio.getValue()))
            .findFirst()
            .orElse(null);
  }

  /** Muestra el detalle de la misión seleccionada (o el resumen) y activa "Cancel·la". */
  private void detall() {
    var v = seleccionada();
    cancella.setDisable(!cancellable(v));
    info.setText(
        v == null
            ? (actual == null ? "" : actual.resum())
            : v.id() + " · " + etiqueta(v.estat()) + " · " + v.progres() + " % · " + v.causa());
  }

  /** Texto legible de cada estado. */
  static String etiqueta(Estat e) {
    return switch (e) {
      case PENDENT -> "Pendent";
      case ESPERANT_RECURSOS -> "Esperant recursos";
      case PREPARANT -> "Preparant";
      case EN_LLANCAMENT -> "En llançament";
      case LLANCADA -> "Llançada";
      case CANCEL_LADA -> "Cancel·lada";
      case FALLIDA -> "Fallida";
    };
  }

  /** Una misión se puede cancelar solo si aún no ha despegado. */
  static boolean cancellable(VistaMissio v) {
    return v != null
        && (v.estat() == Estat.PENDENT
            || v.estat() == Estat.ESPERANT_RECURSOS
            || v.estat() == Estat.PREPARANT);
  }

  // =====================================================================================
  // ÓRDENES AL MOTOR (botones)
  // =====================================================================================

  /** Ejecuta una orden del motor y, si la rechaza con excepción, muestra el mensaje. */
  private void ordre(Runnable r) {
    try {
      r.run();
    } catch (IllegalArgumentException | IllegalStateException e) {
      info.setText(e.getMessage());
    }
  }

  /** Botón "Inicia". */
  @FXML
  private void inicia() {
    ordre(motor::inicia);
  }

  /** Botón "Cancel·la": cancela la misión seleccionada. */
  @FXML
  private void cancella() {
    var v = seleccionada();
    if (cancellable(v)) ordre(() -> motor.cancella(v.id()));
  }

  /** Botón "Atura": pide confirmación y para el lote entero. */
  @FXML
  private void atura() {
    Alert a =
        new Alert(
            Alert.AlertType.CONFIRMATION,
            "Es cancel·laran les missions no enceses. Els coets en vol acabaran.",
            ButtonType.OK,
            ButtonType.CANCEL);
    a.initOwner(canvas.getScene().getWindow());
    a.setHeaderText("Aturar el lot?");
    if (a.showAndWait().orElse(ButtonType.CANCEL) == ButtonType.OK) ordre(motor::cancellaLot);
  }

  // =====================================================================================
  // DIBUJO
  // =====================================================================================

  /**
   * Dibuja el fondo, las plataformas (P1, P2...) y los cohetes: en PREPARANT el cohete está
   * quieto sobre su plataforma; en EN_LLANCAMENT sube según su % de progreso.
   */
  private void dibuixa() {
    var g = canvas.getGraphicsContext2D();
    double w = canvas.getWidth(), h = canvas.getHeight();
    g.setFill(Color.web("#d5d9e0"));
    g.fillRect(0, 0, w, h);
    if (actual == null) return;
    double bottom = h - 45;
    int n = actual.plataformes();
    // Plataformas repartidas uniformemente a lo ancho
    for (int p = 0; p < n; p++) {
      double x = w * (p + 1) / (n + 1);
      g.setFill(Color.web("#5f6973"));
      g.fillRect(x - 13, bottom + 18, 26, 4);
      g.fillText("P" + (p + 1), x - 9, bottom + 37);
    }
    // Cohetes
    for (var v : actual.missions()) {
      if (v.plataforma() < 0) continue; // sin plataforma asignada: no se dibuja
      double x = w * (v.plataforma() + 1) / (n + 1), y = bottom;
      if (v.estat() == Estat.EN_LLANCAMENT) {
        y = bottom - (bottom + 30) * v.progres() / 100; // altura proporcional al progreso
        coet(g, x, y, true);
        g.setFill(Color.web("#303744"));
        g.fillText(v.id(), x + 10, y);
      } else if (v.estat() == Estat.PREPARANT) {
        coet(g, x, y, false);
        g.setFill(Color.web("#303744"));
        g.fillText(v.id(), x + 10, y);
      }
    }
  }

  /** Dibuja un cohete en (x, y). Si foc es true, dibuja la llama del motor. */
  private void coet(GraphicsContext g, double x, double y, boolean foc) {
    g.setFill(Color.web("#7c1818"));
    g.fillPolygon(new double[] {x - 5, x, x + 5}, new double[] {y, y - 15, y}, 3);
    g.setFill(Color.web("#cd2c26"));
    g.fillRect(x - 4, y, 8, 11);
    g.fillPolygon(new double[] {x - 4, x - 9, x - 5}, new double[] {y + 4, y + 15, y + 13}, 3);
    g.fillPolygon(new double[] {x + 4, x + 9, x + 5}, new double[] {y + 4, y + 15, y + 13}, 3);
    g.setFill(Color.web("#e1e9eb"));
    g.fillRect(x - 2, y, 4, 5);
    g.setFill(Color.GRAY);
    g.fillRect(x - 3, y + 11, 6, 3);
    if (foc) {
      g.setFill(Color.ORANGE);
      g.fillPolygon(new double[] {x - 3, x, x + 3}, new double[] {y + 14, y + 22, y + 14}, 3);
    }
  }
}
