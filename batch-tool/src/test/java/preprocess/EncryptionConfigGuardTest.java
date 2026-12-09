package preprocess;

import model.config.EncryptionConfig;
import model.config.EncryptionMode;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class EncryptionConfigGuardTest {

    @Test
    public void modeFromStringAcceptsUnderscoreAliases() {
        assertEquals(EncryptionMode.AES_CBC, EncryptionConfig.parse("aes_cbc", "k").getEncryptionMode());
        assertEquals(EncryptionMode.SM4_ECB, EncryptionConfig.parse(" SM4-ECB ", "k").getEncryptionMode());
        assertEquals(EncryptionMode.AES_CBC, EncryptionConfig.parse("AES", "k").getEncryptionMode());
        assertEquals(EncryptionMode.NONE, EncryptionConfig.parse("none", null).getEncryptionMode());
        assertEquals(EncryptionMode.NONE, EncryptionConfig.parse("DEFAULT", null).getEncryptionMode());
    }

    @Test
    public void modeFromStringRejectsUnknownWithHint() {
        try {
            EncryptionConfig.parse("ROT13", "k");
            fail("Should reject unknown mode");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("NONE | AES"));
        }
    }

    @Test
    public void toStringDoesNotLeakPlaintextKey() {
        EncryptionConfig config = new EncryptionConfig(EncryptionMode.AES_CBC, "top-secret-key");
        String desc = config.toString();
        assertFalse(desc, desc.contains("top-secret-key"));
        assertTrue(desc, desc.contains("keyHash="));
    }

    @Test
    public void keyHashDiffersForDifferentKeys() {
        String a = new EncryptionConfig(EncryptionMode.AES_CBC, "key-a").toString();
        String b = new EncryptionConfig(EncryptionMode.AES_CBC, "key-b").toString();
        assertNotEquals(a, b);
    }
}
