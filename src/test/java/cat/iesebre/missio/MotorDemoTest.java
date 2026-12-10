package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.Test;

class MotorDemoTest {
  private MotorDemo buit() {
    var m = new MotorDemo();
    m.reinicia();
    return m;
  }

  private Missio missio(String id, int fuel) {
    return new Missio(id, fuel, 1, 100, 100);
  }

  private void balanc(MotorDemo m) {
    var s = m.estat();
    assertEquals(s.inicial() + s.reposat(), s.disponible() + s.reservat() + s.consumit());
  }

  @Test
  void sequencialIComptabilitat() {
    var m = buit();
    m.afegeixMissions(List.of(missio("A", 20), missio("B", 30)));
    m.inicia();
    m.pas(50);
    assertEquals(20, m.estat().reservat());
    m.pas(100);
    assertEquals(Estat.EN_LLANCAMENT, m.estat().missions().get(0).estat());
    assertEquals(Estat.PENDENT, m.estat().missions().get(1).estat());
    balanc(m);
    m.pas(100);
    m.pas(50);
    m.pas(100);
    m.pas(100);
    assertFalse(m.estat().enMarxa());
    assertEquals(50, m.estat().consumit());
    balanc(m);
    m.close();
  }

  @Test
  void esperaRefill() {
    var m = buit();
    m.afegeixMissions(List.of(missio("A", 120)));
    m.inicia();
    m.pas(50);
    assertEquals(Estat.ESPERANT_RECURSOS, m.estat().missions().get(0).estat());
    assertEquals(0, m.estat().reservat());
    m.reompleCombustible(20);
    m.pas(50);
    assertEquals(120, m.estat().reservat());
    balanc(m);
    m.close();
  }

  @Test
  void cancelIAturada() {
    var m = buit();
    m.afegeixMissions(List.of(missio("A", 40), missio("B", 20)));
    m.inicia();
    m.pas(50);
    m.cancella("A");
    assertEquals(100, m.estat().disponible());
    m.pas(50);
    m.pas(100);
    m.cancellaLot();
    assertTrue(m.estat().aturant());
    m.pas(100);
    assertFalse(m.estat().enMarxa());
    assertEquals(20, m.estat().consumit());
    balanc(m);
    m.close();
  }

  @Test
  void altesAtomiquesIReinici() {
    var m = buit();
    m.afegeixPlataforma();
    m.afegeixEquips(2);
    m.afegeixMissions(List.of(missio("A", 10)));
    assertThrows(
        IllegalArgumentException.class,
        () -> m.afegeixMissions(List.of(missio("B", 10), missio("A", 10))));
    assertEquals(1, m.estat().missions().size());
    long s = m.estat().sessio();
    m.reinicia();
    assertEquals(s + 1, m.estat().sessio());
    assertEquals(3, m.estat().plataformes());
    assertEquals(5, m.estat().equipsTotals());
    assertTrue(m.estat().missions().isEmpty());
    m.close();
  }

  @Test
  void generacioReproduible() {
    assertEquals(MotorDemo.genera(20, 4902026), MotorDemo.genera(20, 4902026));
    assertThrows(IllegalArgumentException.class, () -> new Missio("A", 0, 1, 100, 100));
  }

  @Test
  void closeIdempotent() {
    var m = buit();
    m.close();
    m.close();
    assertThrows(IllegalStateException.class, m::inicia);
  }
}
