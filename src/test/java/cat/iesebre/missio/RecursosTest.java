package cat.iesebre.missio;

import static cat.iesebre.missio.Model.*;
import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

/** Recursos con reserva conjunta y balance de combustible (sin procesos). */
class RecursosTest {

  private static Missio mision(String id, int combustible, int equipos) {
    return new Missio(id, combustible, equipos, 100, 100);
  }

  @Test
  void reservaConjuntaTodoONada() {
    Recursos r = new Recursos(3);
    // Hay combustible (80 ≤ 100) pero NO equipos (4 > 3): no se reserva NADA.
    Missio m = mision("M-01", 80, 4);
    assertFalse(r.hayPara(m));
    assertThrows(IllegalStateException.class, () -> r.reserva(m));
    assertEquals(100, r.disponible());
    assertEquals(0, r.reservado());
    assertEquals(3, r.equiposLibres());
  }

  @Test
  void cicloReservaConsumoYDevolucion() {
    Recursos r = new Recursos(3);
    Missio a = mision("A", 80, 2);
    Missio b = mision("B", 10, 1);

    r.reserva(a);
    assertEquals(20, r.disponible());
    assertEquals(80, r.reservado());
    assertEquals(1, r.equiposLibres());
    assertTrue(r.balanceCorrecto());

    r.consume(a); // ENCEN: reservado → consumido; equipos libres
    assertEquals(0, r.reservado());
    assertEquals(80, r.consumido());
    assertEquals(3, r.equiposLibres());
    assertTrue(r.balanceCorrecto());

    r.reserva(b);
    r.devuelve(b); // cancelada antes de ENCEN: vuelve a disponible
    assertEquals(20, r.disponible());
    assertTrue(r.balanceCorrecto());

    // Devolver dos veces es un error de programación: se detecta.
    assertThrows(IllegalStateException.class, () -> r.devuelve(b));
    assertTrue(r.balanceCorrecto());
  }

  @Test
  void reposicionYEquiposRespetanLosLimites() {
    Recursos r = new Recursos(3);
    r.reserva(mision("A", 80, 1));
    Missio b = mision("B", 80, 1);
    assertFalse(r.hayPara(b)); // solo quedan 20

    r.repone(60);
    assertTrue(r.hayPara(b)); // 20 + 60 = 80: ahora sí
    assertEquals(60, r.repuesto());
    assertTrue(r.balanceCorrecto());

    assertThrows(IllegalArgumentException.class, () -> r.repone(0));
    assertThrows(IllegalArgumentException.class, () -> r.repone(100_001));
    assertThrows(IllegalArgumentException.class, () -> r.anadeEquipos(98)); // 3 + 98 > 100
    r.anadeEquipos(97);
    assertEquals(100, r.equiposTotales());
  }

  @Test
  void nuevaSesionSoloSinReservas() {
    Recursos r = new Recursos(3);
    Missio a = mision("A", 30, 1);
    r.reserva(a);
    assertThrows(IllegalStateException.class, r::nuevaSesion);
    r.consume(a);
    r.repone(5);
    r.anadeEquipos(2);
    r.nuevaSesion();
    assertEquals(100, r.disponible());
    assertEquals(0, r.consumido());
    assertEquals(0, r.repuesto());
    assertEquals(5, r.equiposTotales()); // los equipos se conservan
  }
}
