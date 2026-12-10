package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.concurrent.*;
import javafx.application.Platform;
import javafx.fxml.FXMLLoader;
import javafx.scene.Parent;
import javafx.scene.Scene;
import javafx.scene.control.*;
import javafx.stage.Stage;
import org.junit.jupiter.api.*;

@Tag("gui")
class InterficieTest {
  @BeforeAll
  static void arrenca() throws Exception {
    CountDownLatch l = new CountDownLatch(1);
    Platform.startup(
        () -> {
          Platform.setImplicitExit(false);
          l.countDown();
        });
    assertTrue(l.await(15, TimeUnit.SECONDS));
  }

  private void fx(Runnable r) throws Exception {
    FutureTask<Void> t = new FutureTask<>(r, null);
    Platform.runLater(t);
    t.get(20, TimeUnit.SECONDS);
  }

  @Test
  void fxmlControlsISincronitzacio() throws Exception {
    fx(
        () -> {
          try {
            FXMLLoader l = new FXMLLoader(getClass().getResource("control.fxml"));
            Parent root = l.load();
            ControlController c = l.getController();
            FXMLLoader n = new FXMLLoader(getClass().getResource("naus.fxml"));
            Parent sky = n.load();
            NausController nc = n.getController();
            var m = new MotorDemo();
            c.connecta(m);
            nc.connecta(m);
            m.observa(
                s -> {
                  c.mostra(s);
                  nc.mostra(s);
                });
            Stage a = new Stage(), b = new Stage();
            Scene sc = new Scene(root, 1100, 790), ss = new Scene(sky, 640, 580);
            String css = getClass().getResource("estil.css").toExternalForm();
            sc.getStylesheets().add(css);
            ss.getStylesheets().add(css);
            a.setScene(sc);
            b.setScene(ss);
            a.show();
            b.show();
            assertTrue(root.getChildrenUnmodifiable().isEmpty(), "El panell és una tasca pendent");
            assertEquals(20, m.estat().missions().size());
            ((Button) n.getNamespace().get("inicia")).fire();
            m.pas(50);
            m.pas(400);
            assertEquals(Estat.PREPARANT, m.estat().missions().get(0).estat());
            @SuppressWarnings("unchecked")
            ComboBox<String> seleccio = (ComboBox<String>) n.getNamespace().get("seleccio");
            seleccio.setValue("M-01");
            assertFalse(((Button) n.getNamespace().get("cancella")).isDisabled());
            snapshot(sky, "naus.png");
            ((Button) n.getNamespace().get("cancella")).fire();
            assertEquals(Estat.CANCEL_LADA, m.estat().missions().get(0).estat());
            assertTrue(((Label) n.getNamespace().get("recursos")).getText().contains("100"));
            m.close();
            a.hide();
            b.hide();
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  private void snapshot(Parent root, String name) throws Exception {
    root.applyCss();
    root.layout();
    var img = root.snapshot(null, null);
    var b =
        new java.awt.image.BufferedImage(
            (int) img.getWidth(),
            (int) img.getHeight(),
            java.awt.image.BufferedImage.TYPE_INT_ARGB);
    for (int y = 0; y < b.getHeight(); y++)
      for (int x = 0; x < b.getWidth(); x++) b.setRGB(x, y, img.getPixelReader().getArgb(x, y));
    var dir = new java.io.File("target/captures");
    dir.mkdirs();
    javax.imageio.ImageIO.write(b, "png", new java.io.File(dir, name));
  }
}
