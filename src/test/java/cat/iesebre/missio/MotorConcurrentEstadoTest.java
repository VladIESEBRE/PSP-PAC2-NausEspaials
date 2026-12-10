package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static cat.iesebre.missio.UtilSnapshots.*;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Estado del padre: cola limitada, productores, recursos y snapshots. SIN procesos hijo. */
@Timeout(20)
class MotorConcurrentEstadoTest {

  // Sin hijos: estas pruebas solo miran productor, cola y recursos.
  private final MotorConcurrent motor = new MotorConcurrent(false);

  @AfterEach
  void cierra() {
    motor.close();
  }

  private static List<Missio> lote(String prefijo, int n) {
    return UtilSnapshots.lote(prefijo, n, 1, 100, 100);
  }

  @Test
  void estadoInicialIgualQueLaDemo() {
    Snapshot s = motor.estado();
    assertEquals(1, s.sessio());
    assertEquals(20, s.missions().size());
    assertEquals(20, cuenta(s, Estat.PENDENT));
    assertEquals(20, s.cua());
    assertEquals(2, s.plataformes());
    assertEquals(100, s.disponible());
    assertEquals(3, s.equipsLliures());
    assertEquals(3, s.equipsTotals());
    assertFalse(s.enMarxa());
  }

  @Test
  void observaPublicaFueraDelMutex() throws Exception {
    UtilSnapshots util = new UtilSnapshots();
    String[] hilo = new String[1];
    motor.observa(
        s -> {
          hilo[0] = Thread.currentThread().getName();
          util.accept(s);
        });

    // Publica el estado inicial...
    Snapshot inicial = util.espera("estado inicial", s -> true, 5);
    assertEquals(20, inicial.missions().size());
    // ...desde el hilo Publicador, no desde el que llama a observa().
    assertEquals("Publicador-snapshots", hilo[0]);

    // Los cambios llegan en orden: el último publicado siempre es el más reciente.
    motor.reompleCombustible(7);
    motor.afegeixEquips(2);
    Snapshot ultimo = util.espera("5 equipos", s -> s.equipsTotals() == 5, 5);
    assertEquals(107, ultimo.disponible());
    assertEquals(7, ultimo.reposat());
  }

  @Test
  void loteAtomicoTodoONada() {
    // El 3º del lote repite un ID ya existente → se rechaza el lote ENTERO.
    List<Missio> malo = new ArrayList<>(lote("N", 2));
    malo.add(new Missio("M-01", 1, 1, 100, 100));
    assertThrows(IllegalArgumentException.class, () -> motor.afegeixMissions(malo));
    assertEquals(20, motor.estado().missions().size(), "no se tiene que añadir ninguna");

    // ID con espacio: no se podría enviar por el protocolo.
    assertThrows(
        IllegalArgumentException.class,
        () -> motor.afegeixMissions(List.of(new Missio("X 1", 1, 1, 100, 100))));
    // Más equipos de los que existen.
    assertThrows(
        IllegalArgumentException.class,
        () -> motor.afegeixMissions(List.of(new Missio("X-1", 1, 4, 100, 100))));
    // Duplicado dentro del propio lote.
    assertThrows(
        IllegalArgumentException.class,
        () -> motor.afegeixMissions(List.of(lote("D", 1).get(0), lote("D", 1).get(0))));

    motor.afegeixMissions(lote("N", 5));
    Snapshot s = motor.estado();
    assertEquals(25, s.missions().size());
    assertEquals("N-5", s.missions().get(24).id(), "orden FIFO de alta");
  }

  @Test
  void colaLlenaRechazaSinEsperar() {
    int libres = MotorConcurrent.CAPACIDAD_COLA - 20;
    motor.afegeixMissions(lote("A", libres)); // llena exactamente la cola
    assertEquals(MotorConcurrent.CAPACIDAD_COLA, motor.estado().cua());

    // La GUI no puede esperar: se rechaza al momento.
    assertTimeoutPreemptively(
        Duration.ofSeconds(1),
        () -> assertThrows(IllegalStateException.class, () -> motor.afegeixMissions(lote("B", 1))));
    assertEquals(MotorConcurrent.CAPACIDAD_COLA, motor.estado().cua());
  }

  @Test
  void productorDePruebasEsperaHueco() throws Exception {
    motor.afegeixMissions(lote("A", MotorConcurrent.CAPACIDAD_COLA - 20)); // cola llena

    ExecutorService ex = Executors.newSingleThreadExecutor();
    try {
      // Sin hueco y timeout corto → false, sin añadir nada.
      assertFalse(motor.anadeMisionesEsperando(lote("T", 1), 200));

      // Un productor espera (máx. 5 s) a que haya sitio para 2...
      Future<Boolean> productor = ex.submit(() -> motor.anadeMisionesEsperando(lote("B", 2), 5_000));
      Thread.sleep(200);
      assertFalse(productor.isDone(), "tiene que estar esperando en noLlena");

      // ...cancelar 1 no basta (cabe 1, el lote es de 2: todo o nada)...
      motor.cancella("M-01");
      Thread.sleep(200);
      assertFalse(productor.isDone());

      // ...cancelar otra sí: despierta y admite el lote entero.
      motor.cancella("M-02");
      assertTrue(productor.get(5, TimeUnit.SECONDS));
      assertEquals(MotorConcurrent.CAPACIDAD_COLA, motor.estado().cua());
    } finally {
      ex.shutdownNow();
    }
  }

  @Test
  void closeDespiertaAlProductorQueEspera() throws Exception {
    motor.afegeixMissions(lote("A", MotorConcurrent.CAPACIDAD_COLA - 20));
    ExecutorService ex = Executors.newSingleThreadExecutor();
    try {
      Future<Boolean> productor = ex.submit(() -> motor.anadeMisionesEsperando(lote("B", 1), 60_000));
      Thread.sleep(200);
      motor.close();
      // No se queda esperando 60 s: sale enseguida con excepción.
      var e = assertThrows(Exception.class, () -> productor.get(2, TimeUnit.SECONDS));
      assertInstanceOf(IllegalStateException.class, e.getCause());
    } finally {
      ex.shutdownNow();
    }
  }

  @Test
  void cancelaYReposo() {
    motor.inicia();
    assertTrue(motor.estado().enMarxa());
    motor.inicia(); // segundo inicia(): inocuo
    assertEquals(20, motor.estado().missions().size());

    motor.cancella("M-03");
    Snapshot s = motor.estado();
    assertEquals(Estat.CANCEL_LADA, s.missions().get(2).estat());
    assertEquals(19, s.cua());
    motor.cancella("M-03"); // ya terminal: no pasa nada
    motor.cancella("NO-EXISTE");

    // Sin trabajo pendiente → reposo.
    motor.cancellaLot();
    s = motor.estado();
    assertEquals(20, cuenta(s, Estat.CANCEL_LADA));
    assertFalse(s.enMarxa());
    assertEquals(0, s.cua());
  }

  @Test
  void reiniciaSoloEnReposo() {
    motor.inicia();
    assertThrows(IllegalStateException.class, motor::reinicia);
    motor.cancellaLot();

    motor.reompleCombustible(50);
    motor.afegeixEquips(2);
    motor.afegeixPlataforma();
    motor.reinicia();
    Snapshot s = motor.estado();
    assertEquals(2, s.sessio());
    assertTrue(s.missions().isEmpty());
    assertEquals(100, s.disponible());
    assertEquals(0, s.reposat());
    assertEquals(5, s.equipsTotals(), "los equipos se conservan");
    assertEquals(3, s.plataformes(), "las plataformas se conservan");

    // En la sesión nueva se pueden volver a usar los IDs.
    motor.afegeixMissions(List.of(new Missio("M-01", 1, 1, 100, 100)));
  }

  @Test
  void ordenesDespuesDeCerrarFallan() {
    motor.close();
    motor.close(); // idempotente
    assertThrows(IllegalStateException.class, motor::inicia);
    assertThrows(IllegalStateException.class, () -> motor.afegeixMissions(lote("Z", 1)));
    assertThrows(IllegalStateException.class, () -> motor.reompleCombustible(1));
  }
}
