package cat.iesebre.missio;

import static cat.iesebre.missio.Protocolo.Tipo.*;
import static org.junit.jupiter.api.Assertions.*;

import cat.iesebre.missio.Protocolo.Mensaje;
import org.junit.jupiter.api.Test;

/** Formato de los mensajes IPC (sin procesos). */
class ProtocoloTest {

  @Test
  void formateaYAnalizaSonInversos() {
    Mensaje m = Protocolo.crea(PREPARA, 3, 1, "M-01", 2300, 1800);
    assertEquals("PREPARA;3;1;M-01;2300;1800", m.formatea());

    Mensaje leido = Protocolo.analiza(m.formatea());
    assertEquals(m, leido);
    assertEquals(PREPARA, leido.tipo());
    assertEquals(2300, leido.extraEntero(0));
    assertEquals(1800, leido.extraEntero(1));
    assertTrue(leido.tieneMision());
  }

  @Test
  void mensajeSinMision() {
    Mensaje m = Protocolo.analiza("DEMANA_MISSIO;1;0;-;7");
    assertFalse(m.tieneMision());
    assertEquals(7, m.extraLargo(0));
  }

  @Test
  void ordenesYRespuestas() {
    assertTrue(ENCEN.orden);
    assertTrue(TANCA.orden);
    assertFalse(FIL_A_PUNT.orden);
    assertFalse(JOIN_COMPLET.orden);
  }

  @Test
  void lineasInvalidasSeRechazan() {
    assertThrows(IllegalArgumentException.class, () -> Protocolo.analiza(""));
    assertThrows(IllegalArgumentException.class, () -> Protocolo.analiza("HOLA;1;0;-"));
    assertThrows(IllegalArgumentException.class, () -> Protocolo.analiza("PREPARA;1;0;M-01;2300"));
    assertThrows(IllegalArgumentException.class, () -> Protocolo.analiza("PREPARADA;x;0;M-01"));
    assertThrows(IllegalArgumentException.class, () -> Protocolo.analiza("PREPARADA;1;-1;M-01"));
    assertThrows(IllegalArgumentException.class, () -> Protocolo.analiza("ENCEN;1;0;M-01;"));
    assertThrows(IllegalArgumentException.class, () -> Protocolo.analiza("PREPARADA;1;0;M 01"));
  }

  @Test
  void idsConSeparadorNoSePuedenEnviar() {
    assertFalse(Protocolo.idValido("M;01"));
    assertFalse(Protocolo.idValido("M 01"));
    assertTrue(Protocolo.idValido("M-01"));
    assertThrows(IllegalArgumentException.class, () -> Protocolo.crea(CANCELLA, 1, 0, "M;01"));
  }

  @Test
  void causaDeErrorSeLimpia() {
    String causa = Protocolo.limpiaTexto("fallo; línea 1\nlínea 2");
    Mensaje m = Protocolo.crea(ERROR, 1, 0, "M-01", causa);
    assertEquals(m, Protocolo.analiza(m.formatea()));
    assertFalse(m.formatea().contains("\n"));
  }
}
